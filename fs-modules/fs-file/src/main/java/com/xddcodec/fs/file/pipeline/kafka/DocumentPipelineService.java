package com.xddcodec.fs.file.pipeline.kafka;

import com.mybatisflex.core.update.UpdateChain;
import com.xddcodec.fs.file.domain.FileDocumentMeta;
import com.xddcodec.fs.file.domain.FileInfo;
import com.xddcodec.fs.file.mapper.FileDocumentMetaMapper;
import com.xddcodec.fs.file.pipeline.ai.DocumentCatalogingService;
import com.xddcodec.fs.file.pipeline.ai.TextEmbeddingService;
import com.xddcodec.fs.file.pipeline.dedup.SimHash64Calculator;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway;
import com.xddcodec.fs.file.pipeline.outbox.DocumentEventTypes;
import com.xddcodec.fs.file.pipeline.outbox.DocumentParseStatus;
import com.xddcodec.fs.file.pipeline.outbox.OutboxEventService;
import com.xddcodec.fs.file.pipeline.parser.ChildChunk;
import com.xddcodec.fs.file.pipeline.parser.MultiFormatDocumentParser;
import com.xddcodec.fs.file.pipeline.parser.ParentChildChunker;
import com.xddcodec.fs.file.pipeline.parser.ParsedDocument;
import com.xddcodec.fs.file.rag.service.VersionAwareSemanticCacheService;
import com.xddcodec.fs.file.service.FileInfoService;
import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;
import com.xddcodec.fs.storage.facade.StorageServiceFacade;
import com.xddcodec.fs.storage.plugin.core.IStorageOperationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

import static com.xddcodec.fs.file.domain.table.FileInfoTableDef.FILE_INFO;

/**
 * M4 文档异步处理编排核心服务：
 * <p>
 * 负责驱动状态机（{@code UPLOADED -> PARSING -> INDEXED / SKIPPED / FAILED}）：
 * 下载存储对象 -> 多格式结构化解析 -> 父子分块 -> 批量 256 维向量化 -> 64 位 SimHash 与 4×16-bit 分桶
 * -> 双模 AI 静默编目 -> ES 双索引 Bulk 写入 -> 更新 {@code file_document_meta}
 * -> 收集箱文档自动写入 {@code COLLECTION_DEDUP_REQUESTED} Outbox 事件。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DocumentPipelineService {

    private static final int MAX_DOWNLOAD_BYTES = 20 * 1024 * 1024;

    private final FileInfoService fileInfoService;
    private final FileDocumentMetaMapper documentMetaMapper;
    private final StorageServiceFacade storageServiceFacade;
    private final MultiFormatDocumentParser documentParser;
    private final ParentChildChunker parentChildChunker;
    private final TextEmbeddingService embeddingService;
    private final DocumentCatalogingService catalogingService;
    private final ElasticsearchRestGateway esGateway;
    private final OutboxEventService outboxEventService;
    private final ObjectProvider<DocVaultDynamicConfigManager> dynamicConfigManagerProvider;
    private final ObjectProvider<VersionAwareSemanticCacheService> semanticCacheServiceProvider;
    private final ObjectMapper objectMapper;

    public void handleDocumentEvent(DocumentEventTypes.DocumentEventPayload payload) throws Exception {
        if (payload == null || payload.fileId() == null || payload.fileId().isBlank()) {
            return;
        }
        String eventType = payload.eventType();
        if (DocumentEventTypes.FILE_PERMANENTLY_DELETED.equals(eventType)) {
            esGateway.deleteByFileId(payload.fileId(), true);
            invalidateSemanticCache(payload.workspaceId(), payload.fileId());
            return;
        }
        if (DocumentEventTypes.FILE_DELETED.equals(eventType)) {
            esGateway.updateFileLifecycleMetadata(payload.fileId(), null, null, true);
            invalidateSemanticCache(payload.workspaceId(), payload.fileId());
            return;
        }
        if (DocumentEventTypes.FILE_RESTORED.equals(eventType)) {
            esGateway.updateFileLifecycleMetadata(payload.fileId(), null, null, false);
            invalidateSemanticCache(payload.workspaceId(), payload.fileId());
            return;
        }
        if (DocumentEventTypes.FILE_METADATA_UPDATED.equals(eventType)) {
            esGateway.updateFileLifecycleMetadata(payload.fileId(), payload.fileName(), payload.treePath(), payload.isDeleted());
            invalidateSemanticCache(payload.workspaceId(), payload.fileId());
            return;
        }

        // FILE_UPLOADED / COLLECTION_FILE_UPLOADED
        processAndIndexFile(payload);
    }

    public void processAndIndexFile(DocumentEventTypes.DocumentEventPayload payload) throws Exception {
        FileInfo file = fileInfoService.getById(payload.fileId());
        if (file == null || Boolean.TRUE.equals(file.getIsDir()) || Boolean.TRUE.equals(file.getIsDeleted())) {
            log.debug("[DocPipeline] Skip missing/dir/deleted fileId={}", payload.fileId());
            return;
        }

        // 短路不支持的二进制媒体/压缩文件，直接标记 SKIPPED
        if (!documentParser.isSupportedExtension(file.getSuffix())) {
            updateFileParseStatus(file.getId(), DocumentParseStatus.SKIPPED, null, LocalDateTime.now());
            return;
        }

        updateFileParseStatus(file.getId(), DocumentParseStatus.PARSING, null, null);

        byte[] rawBytes = downloadFileBytes(file);
        ParsedDocument parsed = documentParser.parse(file.getDisplayName(), file.getSuffix(), rawBytes);
        if (!parsed.supported()) {
            updateFileParseStatus(file.getId(), DocumentParseStatus.SKIPPED, null, LocalDateTime.now());
            return;
        }

        DocVaultGovernanceProperties.PipelineGovernance gov = resolveGovernance();
        ParentChildChunker.ChunkContext ctx = new ParentChildChunker.ChunkContext(
                file.getId(),
                file.getWorkspaceId(),
                file.getTreePath(),
                Boolean.TRUE.equals(file.getIsDeleted()),
                file.getDisplayName(),
                file.getSuffix(),
                file.getContentMd5(),
                payload.collectionId(),
                payload.submissionId()
        );
        ParentChildChunker.ChunkingResult chunking = parentChildChunker.chunk(
                parsed,
                ctx,
                gov.parentChunkMaxTokens(),
                gov.childChunkTargetTokens(),
                gov.childChunkOverlapTokens()
        );

        // 批量计算子块 256 维稠密向量
        List<ChildChunk> rawChildren = chunking.childChunks();
        List<ChildChunk> embeddedChildren = new ArrayList<>(rawChildren.size());
        if (!rawChildren.isEmpty()) {
            List<String> contents = rawChildren.stream().map(ChildChunk::content).toList();
            List<float[]> vectors = embeddingService.embedBatch(contents);
            for (int i = 0; i < rawChildren.size(); i++) {
                float[] vec = i < vectors.size() ? vectors.get(i) : embeddingService.embed(rawChildren.get(i).content());
                embeddedChildren.add(rawChildren.get(i).withEmbedding(vec));
            }
        }

        // 计算 64 位 SimHash 与 4×16-bit 鸽巢分桶
        long simhash = SimHash64Calculator.compute(parsed.fullText());
        int[] bands = SimHash64Calculator.extractBands(simhash);

        // 静默 AI 编目（摘要 / 标签 / 文档类型 / 建议规范文件名）
        DocumentCatalogingService.CatalogResult catalog = catalogingService.catalog(
                new DocumentCatalogingService.CatalogRequest(
                        file.getDisplayName(),
                        file.getSuffix(),
                        payload.submitterName(),
                        parsed.headings(),
                        parsed.fullText()
                )
        );

        // 写入 ES 双索引（先删旧再 Bulk，确保幂等与即刻可查）
        esGateway.indexDocumentChunks(file.getId(), chunking.parentChunks(), embeddedChildren, true);
        // 源文档新版本/重解析入库后立即失效语义缓存，防止继续返回旧版答案
        invalidateSemanticCache(file.getWorkspaceId(), file.getId());

        // 同事务落盘 file_document_meta + file_info.parse_status=INDEXED + (收集箱触发查重事件)
        persistIndexOutcome(file, payload, parsed, chunking.parentChunks().size(), embeddedChildren.size(), simhash, bands, catalog, gov);
    }

    @Transactional(rollbackFor = Exception.class)
    public void persistIndexOutcome(
            FileInfo file,
            DocumentEventTypes.DocumentEventPayload payload,
            ParsedDocument parsed,
            int parentCount,
            int childCount,
            long simhash,
            int[] bands,
            DocumentCatalogingService.CatalogResult catalog,
            DocVaultGovernanceProperties.PipelineGovernance gov
    ) {
        LocalDateTime now = LocalDateTime.now();
        FileDocumentMeta existing = documentMetaMapper.selectOneById(file.getId());
        String tagsJson = objectMapper.writeValueAsString(catalog.aiTags());

        if (existing == null) {
            FileDocumentMeta meta = new FileDocumentMeta();
            meta.setFileId(file.getId());
            meta.setWorkspaceId(file.getWorkspaceId() != null ? file.getWorkspaceId() : "default");
            meta.setContentMd5(file.getContentMd5());
            meta.setDlpRiskLevel("NONE");
            meta.setSummary(catalog.summary());
            meta.setAiTags(tagsJson);
            meta.setDocType(catalog.docType());
            meta.setSuggestedName(catalog.suggestedName());
            meta.setPageCount(parsed.pageCount());
            meta.setParentChunkCount(parentCount);
            meta.setChildChunkCount(childCount);
            meta.setSimhash(simhash);
            meta.setSimhashBand0(bands[0]);
            meta.setSimhashBand1(bands[1]);
            meta.setSimhashBand2(bands[2]);
            meta.setSimhashBand3(bands[3]);
            meta.setCreateTime(now);
            meta.setUpdateTime(now);
            documentMetaMapper.insertSelective(meta);
        } else {
            existing.setContentMd5(file.getContentMd5());
            existing.setSummary(catalog.summary());
            existing.setAiTags(tagsJson);
            existing.setDocType(catalog.docType());
            existing.setSuggestedName(catalog.suggestedName());
            existing.setPageCount(parsed.pageCount());
            existing.setParentChunkCount(parentCount);
            existing.setChildChunkCount(childCount);
            existing.setSimhash(simhash);
            existing.setSimhashBand0(bands[0]);
            existing.setSimhashBand1(bands[1]);
            existing.setSimhashBand2(bands[2]);
            existing.setSimhashBand3(bands[3]);
            existing.setUpdateTime(now);
            documentMetaMapper.update(existing);
        }

        // 若 Nacos 开启了收集箱自动应用 AI 建议规范名，则安全更新 displayName
        if (payload.collectionId() != null
                && gov.collectionAutoRenameEnabled()
                && catalog.suggestedName() != null
                && !catalog.suggestedName().isBlank()) {
            UpdateChain.of(FileInfo.class)
                    .set(FileInfo::getDisplayName, catalog.suggestedName())
                    .set(FileInfo::getParseStatus, DocumentParseStatus.INDEXED)
                    .set(FileInfo::getParseError, null)
                    .set(FileInfo::getParsedAt, now)
                    .set(FileInfo::getUpdateTime, now)
                    .where(FILE_INFO.ID.eq(file.getId()))
                    .update();
        } else {
            updateFileParseStatus(file.getId(), DocumentParseStatus.INDEXED, null, now);
        }

        if (payload.collectionId() != null && !payload.collectionId().isBlank()) {
            outboxEventService.enqueueCollectionDedup(
                    file.getWorkspaceId(),
                    payload.collectionId(),
                    payload.submissionId(),
                    file.getId(),
                    file.getDisplayName()
            );
        }
    }

    public void markParseFailed(String fileId, String errorMsg) {
        String safeErr = errorMsg == null ? "unknown parse error" :
                (errorMsg.length() > 480 ? errorMsg.substring(0, 480) : errorMsg);
        updateFileParseStatus(fileId, DocumentParseStatus.FAILED, safeErr, null);
    }

    private void updateFileParseStatus(String fileId, String status, String error, LocalDateTime parsedAt) {
        UpdateChain<FileInfo> chain = UpdateChain.of(FileInfo.class)
                .set(FileInfo::getParseStatus, status)
                .set(FileInfo::getParseError, error)
                .set(FileInfo::getUpdateTime, LocalDateTime.now());
        if (parsedAt != null) {
            chain.set(FileInfo::getParsedAt, parsedAt);
        }
        chain.where(FILE_INFO.ID.eq(fileId)).update();
    }

    private byte[] downloadFileBytes(FileInfo file) throws Exception {
        IStorageOperationService storageService = storageServiceFacade.getStorageService(file.getStoragePlatformSettingId());
        try (InputStream in = storageService.downloadFile(file.getObjectKey());
             ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            byte[] buf = new byte[8192];
            int total = 0;
            int n;
            while ((n = in.read(buf)) >= 0) {
                total += n;
                if (total > MAX_DOWNLOAD_BYTES) {
                    throw new IllegalStateException("File exceeds max parse size (20MB): " + file.getDisplayName());
                }
                out.write(buf, 0, n);
            }
            return out.toByteArray();
        }
    }

    private void invalidateSemanticCache(String workspaceId, String fileId) {
        VersionAwareSemanticCacheService cacheService = semanticCacheServiceProvider.getIfAvailable();
        if (cacheService != null && workspaceId != null && !workspaceId.isBlank() && fileId != null && !fileId.isBlank()) {
            cacheService.invalidateByFileId(workspaceId, fileId);
        }
    }

    private DocVaultGovernanceProperties.PipelineGovernance resolveGovernance() {
        DocVaultDynamicConfigManager mgr = dynamicConfigManagerProvider.getIfAvailable();
        if (mgr != null && mgr.getSnapshot() != null) {
            return mgr.getSnapshot().pipeline();
        }
        return DocVaultGovernanceProperties.PipelineGovernance.defaults();
    }
}
