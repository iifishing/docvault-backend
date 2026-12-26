package com.xddcodec.fs.system.quota.service;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 流式 AI 推理（SSE / WebFlux Flux）通用 Token TCC 账务护栏。
 * <p>
 * 保证在正常结束、客户端中途强断 TCP、超时或模型报错等任意路径下，
 * 均精确结算一次（有产出按实际 Token 实扣并退差额；零产出全额释放冻结）。
 */
@Slf4j
public class StreamingTokenQuotaGuard {

    private final WorkspaceQuotaService quotaService;
    @Getter
    private final String workspaceId;
    @Getter
    private final String bizId;
    @Getter
    private final long estimatedTokens;

    private final AtomicLong consumedTokens = new AtomicLong(0L);
    private final AtomicBoolean settled = new AtomicBoolean(false);

    private StreamingTokenQuotaGuard(
            WorkspaceQuotaService quotaService,
            String workspaceId,
            String bizId,
            long estimatedTokens
    ) {
        this.quotaService = quotaService;
        this.workspaceId = workspaceId;
        this.bizId = bizId;
        this.estimatedTokens = estimatedTokens;
    }

    /**
     * 预占冻结 Token 并返回流式护栏实例；若配额不足直接抛出 403 BusinessException
     */
    public static StreamingTokenQuotaGuard open(
            WorkspaceQuotaService quotaService,
            String workspaceId,
            String bizId,
            long estimatedTokens,
            String remark
    ) {
        quotaService.tryReserveToken(workspaceId, bizId, estimatedTokens, remark);
        return new StreamingTokenQuotaGuard(quotaService, workspaceId, bizId, estimatedTokens);
    }

    /**
     * 累加流式输出的真实消耗 Token 数
     */
    public long addConsumedTokens(long delta) {
        if (delta <= 0L) {
            return consumedTokens.get();
        }
        return consumedTokens.addAndGet(delta);
    }

    public long getConsumedTokens() {
        return consumedTokens.get();
    }

    public boolean isSettled() {
        return settled.get();
    }

    /**
     * 流正常完成时按实际消耗 Token 实扣并即时退还差额
     */
    public void settleOnComplete(String remark) {
        settleOnce("complete:" + remark);
    }

    /**
     * 客户端中途断连/取消流时按已发出 Token 实扣并退还剩余冻结额；若 0 产出则全额撤单
     */
    public void settleOnAbort(String reason) {
        settleOnce("abort:" + reason);
    }

    /**
     * 上游模型异常时按已消耗实扣或全额撤单
     */
    public void settleOnError(Throwable err) {
        String cause = err != null ? err.getMessage() : "unknown";
        settleOnce("error:" + cause);
    }

    private void settleOnce(String remark) {
        if (!settled.compareAndSet(false, true)) {
            return;
        }
        long actual = consumedTokens.get();
        try {
            if (actual > 0L) {
                quotaService.confirmToken(workspaceId, bizId, actual, remark);
                log.debug("[TokenQuotaGuard] Settled confirm: ws={}, bizId={}, est={}, actual={}, refunded={}",
                        workspaceId, bizId, estimatedTokens, actual, Math.max(0L, estimatedTokens - actual));
            } else {
                quotaService.cancelToken(workspaceId, bizId, remark);
                log.debug("[TokenQuotaGuard] Settled full cancel (0 tokens consumed): ws={}, bizId={}", workspaceId, bizId);
            }
        } catch (Exception ex) {
            log.error("[TokenQuotaGuard] Settlement error (will be recovered by QuotaReconcileScheduler): ws={}, bizId={}",
                    workspaceId, bizId, ex);
        }
    }
}
