package com.xddcodec.fs.file.controller;

import cn.dev33.satoken.annotation.SaCheckPermission;
import com.mybatisflex.core.update.UpdateChain;
import com.xddcodec.fs.file.domain.FileDocumentMeta;
import com.xddcodec.fs.file.domain.FileInfo;
import com.xddcodec.fs.file.mapper.FileDocumentMetaMapper;
import com.xddcodec.fs.file.pipeline.dedup.SimHash64Calculator;
import com.xddcodec.fs.file.pipeline.outbox.DocumentParseStatus;
import com.xddcodec.fs.file.pipeline.outbox.OutboxEventService;
import com.xddcodec.fs.file.pipeline.outbox.SysOutboxEvent;
import com.xddcodec.fs.file.service.FileInfoService;
import com.xddcodec.fs.framework.common.domain.Result;
import com.xddcodec.fs.framework.common.exception.BusinessException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;
import java.util.List;

import static com.xddcodec.fs.file.domain.table.FileInfoTableDef.FILE_INFO;

/**
 * 文档解析状态、AI 自动编目元数据与手动重解析接口。
 */
@RestController
@RequiredArgsConstructor
@RequestMapping("/apis/files")
@Tag(name = "文档解析元数据", description = "文档解析状态、AI摘要标签、SimHash指纹与重解析触发")
public class FileDocumentMetaController {

    private final FileInfoService fileInfoService;
    private final FileDocumentMetaMapper documentMetaMapper;
    private final OutboxEventService outboxEventService;
    private final ObjectMapper objectMapper;

    @GetMapping("/{fileId}/document-meta")
    @Operation(summary = "查询文档解析状态与 AI 编目/SimHash/DLP 元数据")
    public Result<FileDocumentMetaVO> getDocumentMeta(@PathVariable String fileId) {
        FileInfo file = fileInfoService.getAuthorizedFile(fileId);
        FileDocumentMeta meta = documentMetaMapper.selectOneById(fileId);
        List<String> tags = List.of();
        if (meta != null && meta.getAiTags() != null && !meta.getAiTags().isBlank()) {
            try {
                tags = objectMapper.readValue(meta.getAiTags(), new TypeReference<>() {});
            } catch (Exception ignored) {
                tags = List.of();
            }
        }
        return Result.ok(new FileDocumentMetaVO(
                file.getId(),
                file.getDisplayName(),
                file.getSuffix(),
                file.getParseStatus(),
                file.getParseError(),
                file.getParsedAt(),
                meta != null ? meta.getSummary() : null,
                tags,
                meta != null ? meta.getDocType() : null,
                meta != null ? meta.getSuggestedName() : null,
                meta != null ? meta.getPageCount() : null,
                meta != null ? meta.getParentChunkCount() : null,
                meta != null ? meta.getChildChunkCount() : null,
                meta != null ? SimHash64Calculator.toHexString(meta.getSimhash()) : null,
                meta != null ? meta.getDlpRiskLevel() : "NONE"
        ));
    }

    @PostMapping("/{fileId}/reparse")
    @SaCheckPermission("file:write")
    @Transactional(rollbackFor = Exception.class)
    @Operation(summary = "手动触发文档重新解析与 ES 索引重建（经 Outbox 可靠投递）")
    public Result<String> reparseFile(@PathVariable String fileId) {
        FileInfo file = fileInfoService.getAuthorizedFile(fileId);
        if (Boolean.TRUE.equals(file.getIsDir())) {
            throw new BusinessException(400, "文件夹不支持文档解析");
        }
        UpdateChain.of(FileInfo.class)
                .set(FileInfo::getParseStatus, DocumentParseStatus.UPLOADED)
                .set(FileInfo::getParseError, null)
                .set(FileInfo::getUpdateTime, LocalDateTime.now())
                .where(FILE_INFO.ID.eq(fileId))
                .update();
        file.setParseStatus(DocumentParseStatus.UPLOADED);
        SysOutboxEvent event = outboxEventService.enqueueFileUploaded(file);
        return Result.ok(event != null ? event.getEventId() : null);
    }

    public record FileDocumentMetaVO(
            String fileId,
            String displayName,
            String suffix,
            String parseStatus,
            String parseError,
            LocalDateTime parsedAt,
            String summary,
            List<String> aiTags,
            String docType,
            String suggestedName,
            Integer pageCount,
            Integer parentChunkCount,
            Integer childChunkCount,
            String simhashHex,
            String dlpRiskLevel
    ) {
    }
}
