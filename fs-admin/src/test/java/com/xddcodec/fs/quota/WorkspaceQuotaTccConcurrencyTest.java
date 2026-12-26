package com.xddcodec.fs.quota;

import com.mybatisflex.core.query.QueryWrapper;
import com.xddcodec.fs.framework.common.exception.BusinessException;
import com.xddcodec.fs.system.quota.enums.QuotaType;
import com.xddcodec.fs.system.quota.mapper.WorkspaceQuotaAccountMapper;
import com.xddcodec.fs.system.quota.mapper.WorkspaceQuotaLedgerMapper;
import com.xddcodec.fs.system.quota.service.WorkspaceQuotaService;
import com.xddcodec.fs.system.quota.vo.QuotaReconcileResultVO;
import com.xddcodec.fs.system.quota.vo.WorkspaceQuotaVO;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * M2 双配额 TCC 账务中心高并发与边界故障真实 InnoDB 集成测试
 */
@SpringBootTest
class WorkspaceQuotaTccConcurrencyTest {

    @Autowired
    private WorkspaceQuotaService quotaService;

    @Autowired
    private WorkspaceQuotaAccountMapper accountMapper;

    @Autowired
    private WorkspaceQuotaLedgerMapper ledgerMapper;

    @Test
    void fiftyConcurrentThreadsCompetingForLast100MbStorageShouldNeverOversell() throws Exception {
        String wsId = "junit-m2-storage-" + UUID.randomUUID().toString().substring(0, 8);
        long mb = 1024L * 1024L;
        long budget = 100L * mb;
        long perReq = 15L * mb;
        accountMapper.insertIfAbsent(wsId, budget, 10_000L, 0L);

        ExecutorService pool = Executors.newFixedThreadPool(50);
        try {
            CountDownLatch startGate = new CountDownLatch(1);
            List<String> succeededBizIds = Collections.synchronizedList(new ArrayList<>());
            AtomicInteger rejected = new AtomicInteger(0);
            List<Future<?>> futures = new ArrayList<>(50);

            for (int i = 0; i < 50; i++) {
                final String bizId = wsId + "-up-" + i;
                futures.add(pool.submit(() -> {
                    try {
                        startGate.await();
                        quotaService.tryReserveStorage(wsId, bizId, perReq, "concurrent-storage-race");
                        succeededBizIds.add(bizId);
                    } catch (BusinessException be) {
                        rejected.incrementAndGet();
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }
            startGate.countDown();
            for (Future<?> f : futures) {
                f.get(20, TimeUnit.SECONDS);
            }

            // 100 MB / 15 MB = 6 个合法成功，44 个精准拒绝，零超扣
            assertEquals(6, succeededBizIds.size(), "Exactly 6 threads should reserve 90 MB out of 100 MB");
            assertEquals(44, rejected.get(), "44 threads must be rejected with quota exceeded");

            WorkspaceQuotaVO afterRace = quotaService.getWorkspaceQuota(wsId);
            assertEquals(6L * perReq, afterRace.getStorageReserved());
            assertEquals(0L, afterRace.getStorageUsed());
            assertTrue(afterRace.getStorageUsed() + afterRace.getStorageReserved() <= budget);

            // Confirm 4 (with duplicate idempotency) + Cancel 2 (with duplicate idempotency)
            for (int i = 0; i < 4; i++) {
                quotaService.confirmStorage(wsId, succeededBizIds.get(i), perReq, "confirm");
                quotaService.confirmStorage(wsId, succeededBizIds.get(i), perReq, "dup-confirm");
            }
            for (int i = 4; i < 6; i++) {
                quotaService.cancelStorage(wsId, succeededBizIds.get(i), "cancel");
                quotaService.cancelStorage(wsId, succeededBizIds.get(i), "dup-cancel");
            }

            // Refund 1 (with duplicate idempotency)
            String refundBiz = wsId + "-refund-1";
            quotaService.refundStorage(wsId, refundBiz, perReq, "perm-del");
            quotaService.refundStorage(wsId, refundBiz, perReq, "dup-perm-del");

            WorkspaceQuotaVO afterSettle = quotaService.getWorkspaceQuota(wsId);
            assertEquals(0L, afterSettle.getStorageReserved());
            assertEquals(3L * perReq, afterSettle.getStorageUsed());
        } finally {
            pool.shutdownNow();
            cleanupWorkspace(wsId);
        }
    }

    @Test
    void fiftyConcurrentThreadsCompetingForLast10kTokensShouldNeverOversell() throws Exception {
        String wsId = "junit-m2-token-" + UUID.randomUUID().toString().substring(0, 8);
        long tokenBudget = 10_000L;
        long perReq = 1_500L;
        accountMapper.insertIfAbsent(wsId, 1024L * 1024L, tokenBudget, 0L);

        ExecutorService pool = Executors.newFixedThreadPool(50);
        try {
            CountDownLatch startGate = new CountDownLatch(1);
            List<String> succeededBizIds = Collections.synchronizedList(new ArrayList<>());
            AtomicInteger rejected = new AtomicInteger(0);
            List<Future<?>> futures = new ArrayList<>(50);

            for (int i = 0; i < 50; i++) {
                final String bizId = wsId + "-tok-" + i;
                futures.add(pool.submit(() -> {
                    try {
                        startGate.await();
                        quotaService.tryReserveToken(wsId, bizId, perReq, "concurrent-token-race");
                        succeededBizIds.add(bizId);
                    } catch (BusinessException be) {
                        rejected.incrementAndGet();
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }
            startGate.countDown();
            for (Future<?> f : futures) {
                f.get(20, TimeUnit.SECONDS);
            }

            assertEquals(6, succeededBizIds.size(), "Exactly 6 threads should reserve 9,000 out of 10,000 tokens");
            assertEquals(44, rejected.get());

            // 2 笔按实际 1,000 Token 实扣（各退 500 差额），4 笔取消
            for (int i = 0; i < 2; i++) {
                quotaService.confirmToken(wsId, succeededBizIds.get(i), 1_000L, "actual-settle");
            }
            for (int i = 2; i < 6; i++) {
                quotaService.cancelToken(wsId, succeededBizIds.get(i), "cancel-rest");
            }

            WorkspaceQuotaVO after = quotaService.getWorkspaceQuota(wsId);
            assertEquals(0L, after.getTokenReserved());
            assertEquals(2_000L, after.getTokenUsed());
        } finally {
            pool.shutdownNow();
            cleanupWorkspace(wsId);
        }
    }

    @Test
    void emptyCancelAntiHangingAndConfirmVsCancelRaceAndExpiredReconcileShouldWork() throws Exception {
        String wsId = "junit-m2-edge-" + UUID.randomUUID().toString().substring(0, 8);
        accountMapper.insertIfAbsent(wsId, 50L * 1024 * 1024, 20_000L, 0L);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            // 1. 空回滚 + 防悬挂：Cancel 先于 Try 到达，写入墓碑；迟到的 Try 必须被 409 拦截
            String hangingBiz = wsId + "-hang";
            quotaService.cancelStorage(wsId, hangingBiz, "early-cancel");
            assertThrows(BusinessException.class,
                    () -> quotaService.tryReserveStorage(wsId, hangingBiz, 4096L, "late-try"));
            WorkspaceQuotaVO afterHang = quotaService.getWorkspaceQuota(wsId);
            assertEquals(0L, afterHang.getStorageReserved());
            assertEquals(0L, afterHang.getStorageUsed());

            // 2. Confirm vs Cancel 并发竞态互斥：有且仅有一方生效，绝不出现负余额或双倍结算
            String raceBiz = wsId + "-race";
            long amount = 10L * 1024 * 1024;
            quotaService.tryReserveStorage(wsId, raceBiz, amount, "race-try");
            CountDownLatch gate = new CountDownLatch(1);
            Future<?> fConfirm = pool.submit(() -> {
                try {
                    gate.await();
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                quotaService.confirmStorage(wsId, raceBiz, amount, "race-confirm");
            });
            Future<?> fCancel = pool.submit(() -> {
                try {
                    gate.await();
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                quotaService.cancelStorage(wsId, raceBiz, "race-cancel");
            });
            gate.countDown();
            fConfirm.get(10, TimeUnit.SECONDS);
            fCancel.get(10, TimeUnit.SECONDS);

            WorkspaceQuotaVO afterRace = quotaService.getWorkspaceQuota(wsId);
            assertEquals(0L, afterRace.getStorageReserved(), "Reserved must be cleanly released");
            assertTrue(afterRace.getStorageUsed() == 0L || afterRace.getStorageUsed() == amount,
                    "Storage used must be either 0 (cancel won) or exact amount (confirm won), got " + afterRace.getStorageUsed());

            // 3. 模拟 JVM 崩溃遗留的已过期 Token 冻结单 -> 定时/手工对账自动回收
            String crashBiz = wsId + "-crash";
            quotaService.tryReserve(wsId, crashBiz, QuotaType.TOKEN, 800L,
                    LocalDateTime.now().minusMinutes(5), "simulated-crash-freeze");
            assertEquals(800L, quotaService.getWorkspaceQuota(wsId).getTokenReserved());

            QuotaReconcileResultVO rec = quotaService.reconcileExpiredAndDrift();
            assertTrue(rec.getExpiredFreezesCanceled() >= 1);
            assertEquals(0L, quotaService.getWorkspaceQuota(wsId).getTokenReserved());
        } finally {
            pool.shutdownNow();
            cleanupWorkspace(wsId);
        }
    }

    private void cleanupWorkspace(String wsId) {
        ledgerMapper.deleteByQuery(QueryWrapper.create().where("workspace_id = ?", wsId));
        accountMapper.deleteById(wsId);
    }
}
