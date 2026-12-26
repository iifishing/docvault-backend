package com.xddcodec.fs.system.quota.service;

import com.mybatisflex.core.paginate.Page;
import com.xddcodec.fs.system.quota.domain.WorkspaceQuotaLedger;
import com.xddcodec.fs.system.quota.dto.UpdateQuotaLimitsCmd;
import com.xddcodec.fs.system.quota.enums.QuotaType;
import com.xddcodec.fs.system.quota.vo.QuotaReconcileResultVO;
import com.xddcodec.fs.system.quota.vo.WorkspaceQuotaVO;

import java.time.LocalDateTime;

/**
 * 工作空间存储容量与流式 AI Token 双配额 TCC 账务服务接口
 */
public interface WorkspaceQuotaService {

    /**
     * 幂等初始化工作空间双配额账户（默认值来自 Nacos 动态配置快照）
     */
    void initAccountIfAbsent(String workspaceId);

    /**
     * TCC Try 阶段：条件原子预占冻结额度（防超扣、幂等重入、防悬挂）
     */
    void tryReserve(
            String workspaceId,
            String bizId,
            QuotaType quotaType,
            long amount,
            LocalDateTime expireTime,
            String remark
    );

    /**
     * TCC Confirm 阶段：原子将 FROZEN 转为 CONFIRMED，释放全量预占额并按实际消耗实扣（自动退还差额）
     */
    void confirm(
            String workspaceId,
            String bizId,
            QuotaType quotaType,
            long actualAmount,
            String remark
    );

    /**
     * TCC Cancel 阶段：原子将 FROZEN 转为 CANCELED 并释放冻结额（支持空回滚与防悬挂墓碑）
     */
    void cancel(
            String workspaceId,
            String bizId,
            QuotaType quotaType,
            String remark
    );

    /**
     * 彻底删除文件后幂等退还已实扣存储容量
     */
    void refundStorage(String workspaceId, String bizId, long refundBytes, String remark);

    /**
     * 便捷方法：按 Nacos transfer.orphanExpireHours 计算过期时间并预占存储容量
     */
    void tryReserveStorage(String workspaceId, String bizId, long bytes, String remark);

    void confirmStorage(String workspaceId, String bizId, long actualBytes, String remark);

    void cancelStorage(String workspaceId, String bizId, String remark);

    /**
     * 便捷方法：预占 AI Token（默认 10 分钟超时防崩溃悬挂）
     */
    void tryReserveToken(String workspaceId, String bizId, long estimatedTokens, String remark);

    void confirmToken(String workspaceId, String bizId, long actualTokens, String remark);

    void cancelToken(String workspaceId, String bizId, String remark);

    /**
     * 查询当前工作空间实时双配额视图
     */
    WorkspaceQuotaVO getWorkspaceQuota(String workspaceId);

    /**
     * 管理员调整当前工作空间配额上限
     */
    WorkspaceQuotaVO updateLimits(String workspaceId, UpdateQuotaLimitsCmd cmd);

    /**
     * 分页查询 TCC 流水审计记录
     */
    Page<WorkspaceQuotaLedger> pageLedgers(String workspaceId, String quotaType, String stage, int pageNum, int pageSize);

    /**
     * 执行超时冻结单回收与账实核对平账
     */
    QuotaReconcileResultVO reconcileExpiredAndDrift();
}
