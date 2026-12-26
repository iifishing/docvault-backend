package com.xddcodec.fs.system.quota.schedule;

import com.xddcodec.fs.system.quota.service.WorkspaceQuotaService;
import com.xddcodec.fs.system.quota.vo.QuotaReconcileResultVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 双配额超时冻结单回收与账实平账定时任务（默认每 5 分钟执行一次）
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class QuotaReconcileScheduler {

    private final WorkspaceQuotaService workspaceQuotaService;

    @Scheduled(fixedDelay = 300_000L, initialDelay = 60_000L)
    public void scheduledReconcile() {
        try {
            QuotaReconcileResultVO result = workspaceQuotaService.reconcileExpiredAndDrift();
            if (result.getExpiredFreezesCanceled() > 0 || result.getAccountsCorrected() > 0) {
                log.info("[QuotaReconcile] Scheduled reconciliation completed: expiredCanceled={}, correctedAccounts={}, driftBytes={}",
                        result.getExpiredFreezesCanceled(), result.getAccountsCorrected(), result.getTotalStorageDriftBytes());
            }
        } catch (Exception ex) {
            log.warn("[QuotaReconcile] Scheduled reconciliation failed: {}", ex.getMessage());
        }
    }
}
