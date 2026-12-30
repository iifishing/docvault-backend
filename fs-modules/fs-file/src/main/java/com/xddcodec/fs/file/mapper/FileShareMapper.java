package com.xddcodec.fs.file.mapper;

import com.mybatisflex.core.BaseMapper;
import com.xddcodec.fs.file.domain.FileShare;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;

/**
 * 文件分享数据访问层接口
 *
 * @Author: xddcode
 * @Date: 2025/10/29 15:13
 */
public interface FileShareMapper extends BaseMapper<FileShare> {

    @Update("""
            UPDATE file_shares
            SET view_count = COALESCE(view_count, 0) + #{viewDelta},
                download_count = COALESCE(download_count, 0) + #{downloadDelta},
                updated_at = NOW()
            WHERE id = #{shareId}
            """)
    int incrementCounters(
            @Param("shareId") String shareId,
            @Param("viewDelta") int viewDelta,
            @Param("downloadDelta") int downloadDelta
    );
}
