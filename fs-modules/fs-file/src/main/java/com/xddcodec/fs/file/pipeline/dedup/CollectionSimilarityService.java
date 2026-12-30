package com.xddcodec.fs.file.pipeline.dedup;

import cn.hutool.core.util.IdUtil;
import com.mybatisflex.core.query.QueryWrapper;
import com.xddcodec.fs.file.domain.FileCollection;
import com.xddcodec.fs.file.domain.FileCollectionSubmission;
import com.xddcodec.fs.file.domain.FileDocumentMeta;
import com.xddcodec.fs.file.domain.FileInfo;
import com.xddcodec.fs.file.domain.FileTransferTask;
import com.xddcodec.fs.file.enums.TransferTaskStatus;
import com.xddcodec.fs.file.mapper.FileCollectionMapper;
import com.xddcodec.fs.file.mapper.FileCollectionSubmissionMapper;
import com.xddcodec.fs.file.mapper.FileDocumentMetaMapper;
import com.xddcodec.fs.file.mapper.FileTransferTaskMapper;
import com.xddcodec.fs.file.pipeline.ai.TextEmbeddingService;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway;
import com.xddcodec.fs.file.service.FileInfoService;
import com.xddcodec.fs.framework.common.context.WorkspaceContext;
import com.xddcodec.fs.framework.common.exception.BusinessException;
import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static com.xddcodec.fs.file.domain.table.FileCollectionSubmissionTableDef.FILE_COLLECTION_SUBMISSION;
import static com.xddcodec.fs.file.domain.table.FileDocumentMetaTableDef.FILE_DOCUMENT_META;
import static com.xddcodec.fs.file.domain.table.FileInfoTableDef.FILE_INFO;
import static com.xddcodec.fs.file.domain.table.FileTransferTaskTableDef.FILE_TRANSFER_TASK;

/**
 * 收集箱双层智能查重引擎：
 * <ul>
 *     <li><b>第一层（粗筛）</b>：64 位 SimHash + 4×16-bit 鸽巢分桶，在 {@code O(N)} 时间内过滤 95%+ 无关文档对；</li>
 *     <li><b>第二层（精判）</b>：仅针对粗筛召回的疑似文档对，从 ES（或回退缓存）拉取段落级稠密向量做余弦相似度矩阵精判，
 *     定位 Top-5 雷同段落及其精确页码与章节标题，幂等落盘至 {@code file_collection_similarity_report}。</li>
 * </ul>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class CollectionSimilarityService {

    private static final int MIN_SEGMENT_CHARS = 15;
    private static final int TOP_MATCHED_SEGMENTS = 5;

    private final FileCollectionMapper fileCollectionMapper;
    private final FileCollectionSubmissionMapper submissionMapper;
    private final FileTransferTaskMapper transferTaskMapper;
    private final FileInfoService fileInfoService;
    private final FileDocumentMetaMapper documentMetaMapper;
    private final FileCollectionSimilarityReportMapper reportMapper;
    private final ElasticsearchRestGateway esGateway;
    private final ObjectProvider<DocVaultDynamicConfigManager> dynamicConfigManagerProvider;
    private final ObjectMapper objectMapper;

    /**
     * 收集箱新增/重解析单个文档后，执行增量双层查重（仅比对目标文档与同收集箱其他已索引文档）。
     */
    public int evaluateDocumentInCollection(String collectionId, String targetFileId) {
        if (collectionId == null || collectionId.isBlank() || targetFileId == null || targetFileId.isBlank()) {
            return 0;
        }
        FileCollection collection = fileCollectionMapper.selectOneById(collectionId);
        if (collection == null) {
            return 0;
        }
        List<CollectionDocSnapshot> docs = loadCollectionDocuments(collection);
        if (docs.size() < 2) {
            return 0;
        }
        CollectionDocSnapshot target = docs.stream()
                .filter(d -> targetFileId.equals(d.fileId()))
                .findFirst()
                .orElse(null);
        if (target == null || target.simhash() == null) {
            return 0;
        }

        DocVaultGovernanceProperties.PipelineGovernance gov = resolveGovernance();
        int hammingThreshold = gov.simhashHammingThreshold();
        List<CollectionDocSnapshot> candidates = new ArrayList<>();
        for (CollectionDocSnapshot other : docs) {
            if (other.fileId().equals(target.fileId()) || other.simhash() == null) {
                continue;
            }
            if (SimHash64Calculator.hammingDistance(target.simhash(), other.simhash()) <= hammingThreshold) {
                candidates.add(other);
            }
        }
        if (candidates.isEmpty()) {
            return 0;
        }

        List<ParagraphVector> targetParas = loadParagraphVectors(target.fileId());
        if (targetParas.isEmpty()) {
            return 0;
        }
        int saved = 0;
        for (CollectionDocSnapshot other : candidates) {
            List<ParagraphVector> otherParas = loadParagraphVectors(other.fileId());
            if (otherParas.isEmpty()) {
                continue;
            }
            int hamming = SimHash64Calculator.hammingDistance(target.simhash(), other.simhash());
            PairEvaluation eval = evaluateParagraphPair(targetParas, otherParas, gov);
            if (!"NONE".equals(eval.riskLevel())) {
                upsertReport(collection, target, other, hamming, eval);
                saved++;
            }
        }
        return saved;
    }

    /**
     * 针对指定收集箱全量重建双层查重报告，并返回带精确漏斗指标的统计对象。
     */
    public RebuildSummaryVO rebuildCollectionReports(String collectionId, boolean forceHammingOverride, Integer customHammingThreshold) {
        long startNs = System.nanoTime();
        FileCollection collection = getAuthorizedCollection(collectionId);
        List<CollectionDocSnapshot> docs = loadCollectionDocuments(collection);
        reportMapper.deleteByCollectionId(collectionId);

        if (docs.size() < 2) {
            return new RebuildSummaryVO(
                    collectionId, docs.size(), 0L, 0L, 1.0d, 0L, 0, 0, 0,
                    Math.max(0L, (System.nanoTime() - startNs) / 1_000_000L)
            );
        }

        DocVaultGovernanceProperties.PipelineGovernance gov = resolveGovernance();
        int hammingThreshold = (forceHammingOverride && customHammingThreshold != null)
                ? customHammingThreshold
                : gov.simhashHammingThreshold();

        // 第一层：64 位 SimHash 4x16bit 鸽巢分桶粗筛
        List<CandidatePair> candidatePairs = screenCandidatesBySimHash(docs, hammingThreshold);
        long totalPairs = ((long) docs.size() * (docs.size() - 1)) / 2L;
        double filteredRatio = totalPairs == 0 ? 1.0d : (double) (totalPairs - candidatePairs.size()) / totalPairs;

        // 第二层：仅对粗筛命中的疑似文档对加载段落向量并精判
        Map<String, List<ParagraphVector>> vectorCache = new HashMap<>();
        long vectorComparisons = 0L;
        int highCount = 0;
        int mediumCount = 0;
        int lowCount = 0;

        for (CandidatePair pair : candidatePairs) {
            List<ParagraphVector> vecA = vectorCache.computeIfAbsent(pair.docA().fileId(), this::loadParagraphVectors);
            List<ParagraphVector> vecB = vectorCache.computeIfAbsent(pair.docB().fileId(), this::loadParagraphVectors);
            if (vecA.isEmpty() || vecB.isEmpty()) {
                continue;
            }
            vectorComparisons += (long) vecA.size() * vecB.size();
            PairEvaluation eval = evaluateParagraphPair(vecA, vecB, gov);
            if (!"NONE".equals(eval.riskLevel())) {
                upsertReport(collection, pair.docA(), pair.docB(), pair.hammingDistance(), eval);
                switch (eval.riskLevel()) {
                    case "HIGH" -> highCount++;
                    case "MEDIUM" -> mediumCount++;
                    default -> lowCount++;
                }
            }
        }

        long elapsedMs = Math.max(0L, (System.nanoTime() - startNs) / 1_000_000L);
        return new RebuildSummaryVO(
                collectionId,
                docs.size(),
                totalPairs,
                candidatePairs.size(),
                BigDecimal.valueOf(filteredRatio).setScale(4, RoundingMode.HALF_UP).doubleValue(),
                vectorComparisons,
                highCount,
                mediumCount,
                lowCount,
                elapsedMs
        );
    }

    public List<SimilarityReportVO> listReports(String collectionId, String riskLevel) {
        getAuthorizedCollection(collectionId);
        List<FileCollectionSimilarityReport> rows = reportMapper.listByCollection(collectionId, riskLevel);
        List<SimilarityReportVO> out = new ArrayList<>(rows.size());
        for (FileCollectionSimilarityReport row : rows) {
            List<MatchedSegment> segments = List.of();
            if (row.getMatchedSegmentsJson() != null && !row.getMatchedSegmentsJson().isBlank()) {
                try {
                    segments = objectMapper.readValue(row.getMatchedSegmentsJson(), new TypeReference<>() {});
                } catch (Exception ignored) {
                    segments = List.of();
                }
            }
            out.add(new SimilarityReportVO(
                    row.getId(),
                    row.getCollectionId(),
                    row.getFileAId(),
                    row.getFileBId(),
                    row.getSubmitterA(),
                    row.getSubmitterB(),
                    row.getFileAName(),
                    row.getFileBName(),
                    row.getHammingDistance(),
                    row.getMaxCosineSimilarity().doubleValue(),
                    row.getAvgTopCosineSimilarity().doubleValue(),
                    row.getRiskLevel(),
                    segments,
                    row.getUpdatedAt()
            ));
        }
        return out;
    }

    /**
     * 第一层粗筛纯算法内核（便于单测与离线压测直接验证）：
     * 当 {@code hammingThreshold <= 3} 时严格采用 4×16-bit 鸽巢分桶在 O(N) 召回候选对，
     * 避免 O(N^2) 全量扫描；当阈值热调至 >3 时退化为全量位运算扫描。
     */
    public static List<CandidatePair> screenCandidatesBySimHash(
            List<CollectionDocSnapshot> docs,
            int hammingThreshold
    ) {
        List<CollectionDocSnapshot> valid = docs.stream()
                .filter(d -> d.simhash() != null)
                .toList();
        if (valid.size() < 2) {
            return List.of();
        }
        List<CandidatePair> result = new ArrayList<>();

        if (hammingThreshold <= 3) {
            @SuppressWarnings("unchecked")
            Map<Integer, List<Integer>>[] bandBuckets = new Map[4];
            for (int b = 0; b < 4; b++) {
                bandBuckets[b] = new HashMap<>();
            }
            for (int i = 0; i < valid.size(); i++) {
                int[] bands = SimHash64Calculator.extractBands(valid.get(i).simhash());
                for (int b = 0; b < 4; b++) {
                    bandBuckets[b].computeIfAbsent(bands[b], k -> new ArrayList<>()).add(i);
                }
            }
            Set<Long> visitedPairs = new HashSet<>();
            for (int b = 0; b < 4; b++) {
                for (List<Integer> indices : bandBuckets[b].values()) {
                    if (indices.size() < 2) {
                        continue;
                    }
                    for (int x = 0; x < indices.size(); x++) {
                        int i = indices.get(x);
                        for (int y = x + 1; y < indices.size(); y++) {
                            int j = indices.get(y);
                            int minIdx = Math.min(i, j);
                            int maxIdx = Math.max(i, j);
                            long pairKey = (((long) minIdx) << 32) | (maxIdx & 0xFFFFFFFFL);
                            if (!visitedPairs.add(pairKey)) {
                                continue;
                            }
                            CollectionDocSnapshot a = valid.get(minIdx);
                            CollectionDocSnapshot bDoc = valid.get(maxIdx);
                            int dist = SimHash64Calculator.hammingDistance(a.simhash(), bDoc.simhash());
                            if (dist <= hammingThreshold) {
                                result.add(new CandidatePair(a, bDoc, dist));
                            }
                        }
                    }
                }
            }
        } else {
            for (int i = 0; i < valid.size(); i++) {
                for (int j = i + 1; j < valid.size(); j++) {
                    CollectionDocSnapshot a = valid.get(i);
                    CollectionDocSnapshot bDoc = valid.get(j);
                    int dist = SimHash64Calculator.hammingDistance(a.simhash(), bDoc.simhash());
                    if (dist <= hammingThreshold) {
                        result.add(new CandidatePair(a, bDoc, dist));
                    }
                }
            }
        }
        return result;
    }

    /**
     * 第二层段落级稠密向量余弦精判纯算法内核。
     */
    public static PairEvaluation evaluateParagraphPair(
            List<ParagraphVector> parasA,
            List<ParagraphVector> parasB,
            DocVaultGovernanceProperties.PipelineGovernance gov
    ) {
        double highTh = gov != null ? gov.vectorCosineHighThreshold() : 0.88d;
        double mediumTh = gov != null ? gov.vectorCosineMediumThreshold() : 0.78d;

        List<MatchedSegment> matches = new ArrayList<>();
        for (ParagraphVector pa : parasA) {
            if (pa.content() == null || pa.content().trim().length() < MIN_SEGMENT_CHARS) {
                continue;
            }
            ParagraphVector bestMatch = null;
            double bestCos = -1.0d;
            for (ParagraphVector pb : parasB) {
                if (pb.content() == null || pb.content().trim().length() < MIN_SEGMENT_CHARS) {
                    continue;
                }
                double cos = TextEmbeddingService.cosineSimilarity(pa.embedding(), pb.embedding());
                if (cos > bestCos) {
                    bestCos = cos;
                    bestMatch = pb;
                }
            }
            if (bestMatch != null && bestCos >= mediumTh * 0.85d) {
                matches.add(new MatchedSegment(
                        pa.pageNo(),
                        pa.sectionTitle(),
                        excerpt(pa.content(), 120),
                        bestMatch.pageNo(),
                        bestMatch.sectionTitle(),
                        excerpt(bestMatch.content(), 120),
                        round4(bestCos)
                ));
            }
        }

        if (matches.isEmpty()) {
            return new PairEvaluation(0.0d, 0.0d, "NONE", List.of());
        }
        matches.sort(Comparator.comparingDouble(MatchedSegment::cosineSimilarity).reversed());
        List<MatchedSegment> top = matches.size() > TOP_MATCHED_SEGMENTS
                ? matches.subList(0, TOP_MATCHED_SEGMENTS)
                : matches;
        double maxCos = top.getFirst().cosineSimilarity();
        int avgTopK = Math.min(3, top.size());
        double sumTop = 0.0d;
        for (int i = 0; i < avgTopK; i++) {
            sumTop += top.get(i).cosineSimilarity();
        }
        double avgTop = round4(sumTop / avgTopK);

        String riskLevel;
        if (maxCos >= highTh || (top.size() >= 2 && avgTop >= (highTh - 0.04d))) {
            riskLevel = "HIGH";
        } else if (maxCos >= mediumTh) {
            riskLevel = "MEDIUM";
        } else if (maxCos >= mediumTh - 0.10d) {
            riskLevel = "LOW";
        } else {
            riskLevel = "NONE";
        }
        return new PairEvaluation(round4(maxCos), avgTop, riskLevel, List.copyOf(top));
    }

    private List<CollectionDocSnapshot> loadCollectionDocuments(FileCollection collection) {
        String collectionId = collection.getId();
        List<FileCollectionSubmission> submissions = submissionMapper.selectListByQuery(
                new QueryWrapper().where(FILE_COLLECTION_SUBMISSION.COLLECTION_ID.eq(collectionId)));
        Map<String, FileCollectionSubmission> subMap = submissions.stream()
                .collect(Collectors.toMap(FileCollectionSubmission::getId, s -> s, (a, b) -> a));

        // 1. 通过已完成收集箱传输任务关联文件
        List<FileTransferTask> tasks = transferTaskMapper.selectListByQuery(
                new QueryWrapper()
                        .where(FILE_TRANSFER_TASK.COLLECTION_ID.eq(collectionId))
                        .and(FILE_TRANSFER_TASK.STATUS.eq(TransferTaskStatus.completed)));

        Map<String, String> fileToSubmission = new LinkedHashMap<>();
        for (FileTransferTask t : tasks) {
            if (t.getFileId() != null && !t.getFileId().isBlank()) {
                fileToSubmission.put(t.getFileId(), t.getCollectionSubmissionId());
            }
        }

        // 2. 兜底扫描各提交目录子树（兼容直接入库/测试构造的收集箱文件）
        for (FileCollectionSubmission sub : submissions) {
            if (sub.getFolderId() == null) {
                continue;
            }
            FileInfo folder = fileInfoService.getById(sub.getFolderId());
            if (folder == null || folder.getTreePath() == null) {
                continue;
            }
            List<FileInfo> children = fileInfoService.list(new QueryWrapper()
                    .where(FILE_INFO.WORKSPACE_ID.eq(collection.getWorkspaceId()))
                    .and(FILE_INFO.IS_DIR.eq(false))
                    .and(FILE_INFO.IS_DELETED.eq(false))
                    .and(FILE_INFO.TREE_PATH.likeRaw(folder.getTreePath() + "%")));
            for (FileInfo f : children) {
                fileToSubmission.putIfAbsent(f.getId(), sub.getId());
            }
        }

        if (fileToSubmission.isEmpty()) {
            return List.of();
        }
        Set<String> fileIds = fileToSubmission.keySet();
        List<FileInfo> files = fileInfoService.list(new QueryWrapper()
                .where(FILE_INFO.ID.in(fileIds))
                .and(FILE_INFO.IS_DELETED.eq(false)));
        Map<String, FileInfo> fileMap = files.stream()
                .collect(Collectors.toMap(FileInfo::getId, f -> f, (a, b) -> a));

        List<FileDocumentMeta> metas = documentMetaMapper.selectListByQuery(
                new QueryWrapper().where(FILE_DOCUMENT_META.FILE_ID.in(fileIds)));
        Map<String, FileDocumentMeta> metaMap = metas.stream()
                .collect(Collectors.toMap(FileDocumentMeta::getFileId, m -> m, (a, b) -> a));

        List<CollectionDocSnapshot> snapshots = new ArrayList<>();
        for (Map.Entry<String, String> entry : fileToSubmission.entrySet()) {
            FileInfo f = fileMap.get(entry.getKey());
            FileDocumentMeta m = metaMap.get(entry.getKey());
            if (f == null || m == null || m.getSimhash() == null) {
                continue;
            }
            FileCollectionSubmission sub = subMap.get(entry.getValue());
            snapshots.add(new CollectionDocSnapshot(
                    f.getId(),
                    f.getDisplayName(),
                    entry.getValue(),
                    sub != null ? sub.getSubmitterName() : "未知提交人",
                    m.getSimhash()
            ));
        }
        return snapshots;
    }

    private List<ParagraphVector> loadParagraphVectors(String fileId) {
        try {
            List<ElasticsearchRestGateway.IndexedChildVector> indexed = esGateway.fetchChildVectorsByFileId(fileId, 200);
            List<ParagraphVector> out = new ArrayList<>(indexed.size());
            for (ElasticsearchRestGateway.IndexedChildVector v : indexed) {
                out.add(new ParagraphVector(v.chunkId(), v.sectionTitle(), v.pageNo(), v.content(), v.embedding()));
            }
            return out;
        } catch (Exception ex) {
            log.warn("[CollectionDedup] Failed to load paragraph vectors from ES for fileId={}: {}", fileId, ex.getMessage());
            return List.of();
        }
    }

    private void upsertReport(
            FileCollection collection,
            CollectionDocSnapshot doc1,
            CollectionDocSnapshot doc2,
            int hamming,
            PairEvaluation eval
    ) {
        // 规范化顺序，严格保证 file_a_id < file_b_id，根治 (A,B)/(B,A) 重复记录
        CollectionDocSnapshot first = doc1.fileId().compareTo(doc2.fileId()) <= 0 ? doc1 : doc2;
        CollectionDocSnapshot second = first == doc1 ? doc2 : doc1;

        LocalDateTime now = LocalDateTime.now();
        FileCollectionSimilarityReport existing = reportMapper.selectByPair(
                collection.getId(), first.fileId(), second.fileId());
        String segJson = objectMapper.writeValueAsString(eval.matchedSegments());

        if (existing == null) {
            FileCollectionSimilarityReport row = new FileCollectionSimilarityReport();
            row.setId(IdUtil.fastSimpleUUID());
            row.setCollectionId(collection.getId());
            row.setWorkspaceId(collection.getWorkspaceId());
            row.setFileAId(first.fileId());
            row.setFileBId(second.fileId());
            row.setSubmissionAId(first.submissionId());
            row.setSubmissionBId(second.submissionId());
            row.setSubmitterA(first.submitterName());
            row.setSubmitterB(second.submitterName());
            row.setFileAName(first.fileName());
            row.setFileBName(second.fileName());
            row.setHammingDistance(hamming);
            row.setMaxCosineSimilarity(BigDecimal.valueOf(eval.maxCosine()).setScale(4, RoundingMode.HALF_UP));
            row.setAvgTopCosineSimilarity(BigDecimal.valueOf(eval.avgTopCosine()).setScale(4, RoundingMode.HALF_UP));
            row.setRiskLevel(eval.riskLevel());
            row.setMatchedSegmentsJson(segJson);
            row.setCreatedAt(now);
            row.setUpdatedAt(now);
            reportMapper.insertSelective(row);
        } else {
            existing.setFileAName(first.fileName());
            existing.setFileBName(second.fileName());
            existing.setHammingDistance(hamming);
            existing.setMaxCosineSimilarity(BigDecimal.valueOf(eval.maxCosine()).setScale(4, RoundingMode.HALF_UP));
            existing.setAvgTopCosineSimilarity(BigDecimal.valueOf(eval.avgTopCosine()).setScale(4, RoundingMode.HALF_UP));
            existing.setRiskLevel(eval.riskLevel());
            existing.setMatchedSegmentsJson(segJson);
            existing.setUpdatedAt(now);
            reportMapper.update(existing);
        }
    }

    private FileCollection getAuthorizedCollection(String collectionId) {
        String workspaceId = WorkspaceContext.getWorkspaceId();
        FileCollection collection = fileCollectionMapper.selectOneById(collectionId);
        if (collection == null || (workspaceId != null && !Objects.equals(workspaceId, collection.getWorkspaceId()))) {
            throw new BusinessException(404, "文件收集不存在");
        }
        return collection;
    }

    private DocVaultGovernanceProperties.PipelineGovernance resolveGovernance() {
        DocVaultDynamicConfigManager mgr = dynamicConfigManagerProvider.getIfAvailable();
        if (mgr != null && mgr.getSnapshot() != null) {
            return mgr.getSnapshot().pipeline();
        }
        return DocVaultGovernanceProperties.PipelineGovernance.defaults();
    }

    private static double round4(double v) {
        return BigDecimal.valueOf(v).setScale(4, RoundingMode.HALF_UP).doubleValue();
    }

    private static String excerpt(String s, int max) {
        if (s == null) {
            return "";
        }
        String compact = s.replaceAll("\\s+", " ").trim();
        return compact.length() <= max ? compact : compact.substring(0, max) + "...";
    }

    public record CollectionDocSnapshot(
            String fileId,
            String fileName,
            String submissionId,
            String submitterName,
            Long simhash
    ) {
    }

    public record CandidatePair(
            CollectionDocSnapshot docA,
            CollectionDocSnapshot docB,
            int hammingDistance
    ) {
    }

    public record ParagraphVector(
            String chunkId,
            String sectionTitle,
            int pageNo,
            String content,
            float[] embedding
    ) {
    }

    public record MatchedSegment(
            int pageNoA,
            String sectionA,
            String snippetA,
            int pageNoB,
            String sectionB,
            String snippetB,
            double cosineSimilarity
    ) {
    }

    public record PairEvaluation(
            double maxCosine,
            double avgTopCosine,
            String riskLevel,
            List<MatchedSegment> matchedSegments
    ) {
    }

    public record RebuildSummaryVO(
            String collectionId,
            int totalDocs,
            long totalPairs,
            long simhashCandidatePairs,
            double filteredRatio,
            long paragraphVectorComparisons,
            int highRiskPairs,
            int mediumRiskPairs,
            int lowRiskPairs,
            long elapsedMs
    ) {
    }

    public record SimilarityReportVO(
            String id,
            String collectionId,
            String fileAId,
            String fileBId,
            String submitterA,
            String submitterB,
            String fileAName,
            String fileBName,
            int hammingDistance,
            double maxCosineSimilarity,
            double avgTopCosineSimilarity,
            String riskLevel,
            List<MatchedSegment> matchedSegments,
            LocalDateTime updatedAt
    ) {
    }
}
