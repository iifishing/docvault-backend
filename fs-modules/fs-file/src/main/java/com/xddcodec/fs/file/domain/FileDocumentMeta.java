package com.xddcodec.fs.file.domain;

import com.mybatisflex.annotation.Id;
import com.mybatisflex.annotation.KeyType;
import com.mybatisflex.annotation.Table;
import lombok.Data;

import java.io.Serial;
import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 文档安全扫描（DLP）、预览转码缓存与 AI 元数据实体（M3 启用 DLP/预览字段，M4 复用摘要/SimHash 字段）
 */
@Data
@Table("file_document_meta")
public class FileDocumentMeta implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    @Id(keyType = KeyType.None)
    private String fileId;

    private String workspaceId;

    private String contentMd5;

    private String previewCacheKey;

    private String dlpRiskLevel;

    private String dlpFindingsJson;

    private LocalDateTime dlpScannedAt;

    private String summary;

    private String aiTags;

    private String docType;

    private String suggestedName;

    private Integer pageCount;

    private Integer parentChunkCount;

    private Integer childChunkCount;

    private Long simhash;

    private Integer simhashBand0;

    private Integer simhashBand1;

    private Integer simhashBand2;

    private Integer simhashBand3;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;
}
