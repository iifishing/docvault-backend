package com.xddcodec.fs.file.mapper;

import com.mybatisflex.core.BaseMapper;
import com.xddcodec.fs.file.domain.FileInfo;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

/**
 * 文件资源 Mapper 接口（含 M1 物化路径子树聚合、前缀批量重写与悲观防环锁）
 */
@Mapper
public interface FileInfoMapper extends BaseMapper<FileInfo> {

    @Select("""
            SELECT * FROM file_info
            WHERE id = #{id}
              AND workspace_id = #{workspaceId}
            FOR UPDATE
            """)
    FileInfo selectByIdForUpdate(@Param("id") String id, @Param("workspaceId") String workspaceId);

    @Update("""
            UPDATE file_info
            SET tree_path = CONCAT(#{newPrefix}, SUBSTRING(tree_path, CHAR_LENGTH(#{oldPrefix}) + 1)),
                update_time = #{now}
            WHERE workspace_id = #{workspaceId}
              AND tree_path LIKE CONCAT(#{oldPrefix}, '%')
            """)
    int rewriteSubtreeTreePath(
            @Param("workspaceId") String workspaceId,
            @Param("oldPrefix") String oldPrefix,
            @Param("newPrefix") String newPrefix,
            @Param("now") LocalDateTime now
    );

    @Select("""
            <script>
            SELECT
                COALESCE(SUM(CASE WHEN is_dir = 0 THEN COALESCE(size, 0) ELSE 0 END), 0) AS totalSize,
                COALESCE(SUM(CASE WHEN is_dir = 0 THEN 1 ELSE 0 END), 0) AS fileCount,
                COALESCE(SUM(CASE WHEN is_dir = 1 THEN 1 ELSE 0 END), 0) AS folderCount
            FROM file_info
            WHERE workspace_id = #{workspaceId}
              AND is_deleted = 0
              AND tree_path LIKE CONCAT(#{treePathPrefix}, '%')
              AND id &lt;&gt; #{excludeSelfId}
              <choose>
                <when test="storageSettingId == null or storageSettingId == ''">
                  AND storage_platform_setting_id IS NULL
                </when>
                <otherwise>
                  AND storage_platform_setting_id = #{storageSettingId}
                </otherwise>
              </choose>
            </script>
            """)
    Map<String, Object> aggregateSubtreeStats(
            @Param("workspaceId") String workspaceId,
            @Param("storageSettingId") String storageSettingId,
            @Param("treePathPrefix") String treePathPrefix,
            @Param("excludeSelfId") String excludeSelfId
    );

    @Select("""
            <script>
            SELECT COALESCE(SUM(COALESCE(size, 0)), 0)
            FROM file_info
            WHERE workspace_id = #{workspaceId}
              AND is_deleted = 0
              AND is_dir = 0
              <choose>
                <when test="storageSettingId == null or storageSettingId == ''">
                  AND storage_platform_setting_id IS NULL
                </when>
                <otherwise>
                  AND storage_platform_setting_id = #{storageSettingId}
                </otherwise>
              </choose>
            </script>
            """)
    Long sumUsedStorageByWorkspaceAndPlatform(
            @Param("workspaceId") String workspaceId,
            @Param("storageSettingId") String storageSettingId
    );

    @Select("""
            <script>
            SELECT DATE_FORMAT(upload_time, '%Y-%m-%d') AS uploadDate,
                   COALESCE(SUM(COALESCE(size, 0)), 0) AS totalBytes
            FROM file_info
            WHERE workspace_id = #{workspaceId}
              AND is_deleted = 0
              AND is_dir = 0
              AND upload_time BETWEEN #{startTime} AND #{endTime}
              <choose>
                <when test="storageSettingId == null or storageSettingId == ''">
                  AND storage_platform_setting_id IS NULL
                </when>
                <otherwise>
                  AND storage_platform_setting_id = #{storageSettingId}
                </otherwise>
              </choose>
            GROUP BY DATE_FORMAT(upload_time, '%Y-%m-%d')
            </script>
            """)
    List<Map<String, Object>> sumDailyUsedBytesByWorkspaceAndPlatform(
            @Param("workspaceId") String workspaceId,
            @Param("storageSettingId") String storageSettingId,
            @Param("startTime") LocalDateTime startTime,
            @Param("endTime") LocalDateTime endTime
    );
}
