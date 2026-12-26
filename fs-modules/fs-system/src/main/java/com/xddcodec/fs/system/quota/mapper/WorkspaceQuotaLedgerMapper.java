package com.xddcodec.fs.system.quota.mapper;

import com.mybatisflex.core.BaseMapper;
import com.xddcodec.fs.system.quota.domain.WorkspaceQuotaLedger;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 双配额 TCC 幂等流水 Mapper（uk_biz_quota_stage + INSERT IGNORE 避免唯一键异常污染事务回滚标记）
 */
@Mapper
public interface WorkspaceQuotaLedgerMapper extends BaseMapper<WorkspaceQuotaLedger> {

    @Insert("""
            INSERT IGNORE INTO workspace_quota_ledger
                (workspace_id, biz_id, quota_type, stage, status, reserved_amount, actual_amount, expire_time, remark)
            VALUES
                (#{workspaceId}, #{bizId}, #{quotaType}, #{stage}, #{status}, #{reservedAmount}, #{actualAmount}, #{expireTime}, #{remark})
            """)
    int insertIgnoreLedger(
            @Param("workspaceId") String workspaceId,
            @Param("bizId") String bizId,
            @Param("quotaType") String quotaType,
            @Param("stage") String stage,
            @Param("status") String status,
            @Param("reservedAmount") long reservedAmount,
            @Param("actualAmount") long actualAmount,
            @Param("expireTime") LocalDateTime expireTime,
            @Param("remark") String remark
    );

    @Select("""
            SELECT * FROM workspace_quota_ledger
            WHERE biz_id = #{bizId}
              AND quota_type = #{quotaType}
              AND stage = 'TRY'
            LIMIT 1
            """)
    WorkspaceQuotaLedger selectTryLedger(@Param("bizId") String bizId, @Param("quotaType") String quotaType);

    @Update("""
            UPDATE workspace_quota_ledger
            SET status = #{toStatus},
                update_time = NOW()
            WHERE biz_id = #{bizId}
              AND quota_type = #{quotaType}
              AND stage = 'TRY'
              AND status = #{fromStatus}
            """)
    int transitionTryStatus(
            @Param("bizId") String bizId,
            @Param("quotaType") String quotaType,
            @Param("fromStatus") String fromStatus,
            @Param("toStatus") String toStatus
    );

    @Select("""
            SELECT * FROM workspace_quota_ledger
            WHERE stage = 'TRY'
              AND status = 'FROZEN'
              AND expire_time IS NOT NULL
              AND expire_time < NOW()
            ORDER BY expire_time ASC
            LIMIT #{limit}
            """)
    List<WorkspaceQuotaLedger> listExpiredFrozenTryLedgers(@Param("limit") int limit);
}
