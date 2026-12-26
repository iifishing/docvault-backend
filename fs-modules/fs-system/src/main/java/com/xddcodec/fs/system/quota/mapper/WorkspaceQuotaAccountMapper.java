package com.xddcodec.fs.system.quota.mapper;

import com.mybatisflex.core.BaseMapper;
import com.xddcodec.fs.system.quota.domain.WorkspaceQuotaAccount;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

/**
 * 双配额账户 Mapper（全部核心配额加减采用 InnoDB 主键行锁下的单条条件原子 SQL）
 */
@Mapper
public interface WorkspaceQuotaAccountMapper extends BaseMapper<WorkspaceQuotaAccount> {

    @Insert("""
            INSERT IGNORE INTO workspace_quota_account
                (workspace_id, storage_quota, storage_used, storage_reserved, token_quota, token_used, token_reserved, version)
            VALUES
                (#{workspaceId}, #{storageQuota}, #{initialStorageUsed}, 0, #{tokenQuota}, 0, 0, 0)
            """)
    int insertIfAbsent(
            @Param("workspaceId") String workspaceId,
            @Param("storageQuota") long storageQuota,
            @Param("tokenQuota") long tokenQuota,
            @Param("initialStorageUsed") long initialStorageUsed
    );

    @Update("""
            UPDATE workspace_quota_account
            SET storage_reserved = storage_reserved + #{amount},
                version = version + 1,
                update_time = NOW()
            WHERE workspace_id = #{workspaceId}
              AND (storage_used + storage_reserved + #{amount}) <= storage_quota
            """)
    int tryReserveStorage(@Param("workspaceId") String workspaceId, @Param("amount") long amount);

    @Update("""
            UPDATE workspace_quota_account
            SET storage_reserved = GREATEST(0, storage_reserved - #{reservedAmount}),
                storage_used = storage_used + #{actualAmount},
                version = version + 1,
                update_time = NOW()
            WHERE workspace_id = #{workspaceId}
            """)
    int confirmStorage(
            @Param("workspaceId") String workspaceId,
            @Param("reservedAmount") long reservedAmount,
            @Param("actualAmount") long actualAmount
    );

    @Update("""
            UPDATE workspace_quota_account
            SET storage_reserved = GREATEST(0, storage_reserved - #{reservedAmount}),
                version = version + 1,
                update_time = NOW()
            WHERE workspace_id = #{workspaceId}
            """)
    int cancelStorage(@Param("workspaceId") String workspaceId, @Param("reservedAmount") long reservedAmount);

    @Update("""
            UPDATE workspace_quota_account
            SET storage_used = GREATEST(0, storage_used - #{refundAmount}),
                version = version + 1,
                update_time = NOW()
            WHERE workspace_id = #{workspaceId}
            """)
    int refundStorage(@Param("workspaceId") String workspaceId, @Param("refundAmount") long refundAmount);

    @Update("""
            UPDATE workspace_quota_account
            SET token_reserved = token_reserved + #{amount},
                version = version + 1,
                update_time = NOW()
            WHERE workspace_id = #{workspaceId}
              AND (token_used + token_reserved + #{amount}) <= token_quota
            """)
    int tryReserveToken(@Param("workspaceId") String workspaceId, @Param("amount") long amount);

    @Update("""
            UPDATE workspace_quota_account
            SET token_reserved = GREATEST(0, token_reserved - #{reservedAmount}),
                token_used = token_used + #{actualAmount},
                version = version + 1,
                update_time = NOW()
            WHERE workspace_id = #{workspaceId}
            """)
    int confirmToken(
            @Param("workspaceId") String workspaceId,
            @Param("reservedAmount") long reservedAmount,
            @Param("actualAmount") long actualAmount
    );

    @Update("""
            UPDATE workspace_quota_account
            SET token_reserved = GREATEST(0, token_reserved - #{reservedAmount}),
                version = version + 1,
                update_time = NOW()
            WHERE workspace_id = #{workspaceId}
            """)
    int cancelToken(@Param("workspaceId") String workspaceId, @Param("reservedAmount") long reservedAmount);

    @Update("""
            UPDATE workspace_quota_account
            SET storage_quota = COALESCE(#{storageQuota}, storage_quota),
                token_quota = COALESCE(#{tokenQuota}, token_quota),
                version = version + 1,
                update_time = NOW()
            WHERE workspace_id = #{workspaceId}
            """)
    int updateLimits(
            @Param("workspaceId") String workspaceId,
            @Param("storageQuota") Long storageQuota,
            @Param("tokenQuota") Long tokenQuota
    );

    @Update("""
            UPDATE workspace_quota_account
            SET storage_used = #{actualUsed},
                version = version + 1,
                update_time = NOW()
            WHERE workspace_id = #{workspaceId}
            """)
    int reconcileStorageUsed(@Param("workspaceId") String workspaceId, @Param("actualUsed") long actualUsed);

    @Select("""
            SELECT COALESCE(SUM(COALESCE(size, 0)), 0)
            FROM file_info
            WHERE workspace_id = #{workspaceId}
              AND is_dir = 0
            """)
    Long sumActualStorageByWorkspace(@Param("workspaceId") String workspaceId);

    @Select("""
            SELECT * FROM workspace_quota_account
            WHERE workspace_id = #{workspaceId}
            FOR UPDATE
            """)
    WorkspaceQuotaAccount selectForUpdate(@Param("workspaceId") String workspaceId);

    @Select("SELECT id FROM sys_workspace")
    List<String> listAllWorkspaceIds();
}
