package com.xddcodec.fs.file.pipeline.dedup;

import com.mybatisflex.core.BaseMapper;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

/**
 * 文件收集箱双层查重报告 Mapper。
 */
@Mapper
public interface FileCollectionSimilarityReportMapper extends BaseMapper<FileCollectionSimilarityReport> {

    @Select("""
            SELECT id, collection_id, workspace_id, file_a_id, file_b_id,
                   submission_a_id, submission_b_id, submitter_a, submitter_b,
                   file_a_name, file_b_name, hamming_distance,
                   max_cosine_similarity, avg_top_cosine_similarity, risk_level,
                   matched_segments_json, created_at, updated_at
            FROM file_collection_similarity_report
            WHERE collection_id = #{collectionId}
              AND file_a_id = #{fileAId}
              AND file_b_id = #{fileBId}
            LIMIT 1
            """)
    FileCollectionSimilarityReport selectByPair(@Param("collectionId") String collectionId,
                                                @Param("fileAId") String fileAId,
                                                @Param("fileBId") String fileBId);

    @Select("""
            SELECT id, collection_id, workspace_id, file_a_id, file_b_id,
                   submission_a_id, submission_b_id, submitter_a, submitter_b,
                   file_a_name, file_b_name, hamming_distance,
                   max_cosine_similarity, avg_top_cosine_similarity, risk_level,
                   matched_segments_json, created_at, updated_at
            FROM file_collection_similarity_report
            WHERE collection_id = #{collectionId}
              AND (#{riskLevel} IS NULL OR #{riskLevel} = '' OR risk_level = #{riskLevel})
            ORDER BY max_cosine_similarity DESC, hamming_distance ASC
            """)
    List<FileCollectionSimilarityReport> listByCollection(@Param("collectionId") String collectionId,
                                                          @Param("riskLevel") String riskLevel);

    @Delete("DELETE FROM file_collection_similarity_report WHERE collection_id = #{collectionId}")
    int deleteByCollectionId(@Param("collectionId") String collectionId);
}
