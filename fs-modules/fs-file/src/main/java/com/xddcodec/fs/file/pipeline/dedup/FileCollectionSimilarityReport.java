package com.xddcodec.fs.file.pipeline.dedup;

import com.mybatisflex.annotation.Column;
import com.mybatisflex.annotation.Id;
import com.mybatisflex.annotation.KeyType;
import com.mybatisflex.annotation.Table;
import lombok.Data;

import java.io.Serial;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 文件收集箱双层查重报告实体（file_collection_similarity_report）。
 */
@Data
@Table("file_collection_similarity_report")
public class FileCollectionSimilarityReport implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    @Id(keyType = KeyType.None)
    private String id;

    private String collectionId;

    private String workspaceId;

    @Column("file_a_id")
    private String fileAId;

    @Column("file_b_id")
    private String fileBId;

    @Column("submission_a_id")
    private String submissionAId;

    @Column("submission_b_id")
    private String submissionBId;

    private String submitterA;

    private String submitterB;

    @Column("file_a_name")
    private String fileAName;

    @Column("file_b_name")
    private String fileBName;

    private Integer hammingDistance;

    private BigDecimal maxCosineSimilarity;

    private BigDecimal avgTopCosineSimilarity;

    private String riskLevel;

    private String matchedSegmentsJson;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
