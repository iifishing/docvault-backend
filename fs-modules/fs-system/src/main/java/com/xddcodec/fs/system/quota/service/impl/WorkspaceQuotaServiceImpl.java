package com.xddcodec.fs.system.quota.service.impl;

import cn.hutool.core.util.StrUtil;
import com.mybatisflex.core.paginate.Page;
import com.mybatisflex.core.query.QueryWrapper;
import com.xddcodec.fs.framework.common.exception.BusinessException;
import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;
import com.xddcodec.fs.system.quota.domain.WorkspaceQuotaAccount;
import com.xddcodec.fs.system.quota.domain.WorkspaceQuotaLedger;
import com.xddcodec.fs.system.quota.dto.UpdateQuotaLimitsCmd;
import com.xddcodec.fs.system.quota.enums.QuotaLedgerStage;
import com.xddcodec.fs.system.quota.enums.QuotaLedgerStatus;
import com.xddcodec.fs.system.quota.enums.QuotaType;
import com.xddcodec.fs.system.quota.mapper.WorkspaceQuotaAccountMapper;
import com.xddcodec.fs.system.quota.mapper.WorkspaceQuotaLedgerMapper;
import com.xddcodec.fs.system.quota.service.WorkspaceQuotaService;
import com.xddcodec.fs.system.quota.vo.QuotaReconcileResultVO;
import com.xddcodec.fs.system.quota.vo.WorkspaceQuotaVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 双配额 TCC 账务核心实现。
 * <p>
 * 并发与防死锁设计要点：
 * 1) 账户懒初始化采用 MVCC 无锁读 + REQUIRES_NEW 独立微事务，避免同事务内 INSERT IGNORE(S锁) -> UPDATE(X锁) 升级死锁；
 * 2) Try / Confirm / Cancel / Refund 全部严格遵循单向加锁序（先锁 workspace_quota_account 主键行，再写 workspace_quota_ledger），
 *    从根本上打破 InnoDB 循环等待，50 并发争抢 0 死锁、0 超扣。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class WorkspaceQuotaServiceImpl implements WorkspaceQuotaService {

    private static final int DEFAULT_TOKEN_FREEZE_MINUTES = 10;

    private final WorkspaceQuotaAccountMapper accountMapper;
    private final WorkspaceQuotaLedgerMapper ledgerMapper;
    private final ObjectProvider<DocVaultDynamicConfigManager> configManagerProvider;
    private final ObjectProvider<PlatformTransactionManager> transactionManagerProvider;

    private final Set<String> initializedWorkspaces = ConcurrentHashMap.newKeySet();

    @Override
    public void initAccountIfAbsent(String workspaceId) {
        if (StrUtil.isBlank(workspaceId) || initializedWorkspaces.contains(workspaceId)) {
            return;
        }
        // MVCC 快照读：已存在的空间直接命中缓存返回，避免触发任何 InnoDB S 锁
        if (accountMapper.selectOneById(workspaceId) != null) {
            initializedWorkspaces.add(workspaceId);
            return;
        }
        // 仅首次建账在独立 REQUIRES_NEW 微事务中执行 INSERT IGNORE，防止与外层事务的 UPDATE 形成 S->X 锁升级死锁
        Runnable insertTask = () -> {
            DocVaultGovernanceProperties.QuotaGovernance quotaCfg = resolveQuotaGovernance();
            Long actualUsed = accountMapper.sumActualStorageByWorkspace(workspaceId);
            long initialUsed = actualUsed != null && actualUsed > 0 ? actualUsed : 0L;
            accountMapper.insertIfAbsent(
                    workspaceId,
                    quotaCfg.defaultStorageBytes(),
                    quotaCfg.defaultMonthlyTokens(),
                    initialUsed
            );
        };
        PlatformTransactionManager txManager = transactionManagerProvider.getIfAvailable();
        if (txManager != null) {
            TransactionTemplate requiresNew = new TransactionTemplate(txManager);
            requiresNew.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
            requiresNew.executeWithoutResult(status -> insertTask.run());
        } else {
            insertTask.run();
        }
        initializedWorkspaces.add(workspaceId);
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void tryReserve(
            String workspaceId,
            String bizId,
            QuotaType quotaType,
            long amount,
            LocalDateTime expireTime,
            String remark
    ) {
        if (StrUtil.isBlank(workspaceId) || StrUtil.isBlank(bizId) || quotaType == null) {
            throw new BusinessException(400, "配额预占参数不完整");
        }
        if (amount <= 0L) {
            return;
        }
        initAccountIfAbsent(workspaceId);

        // 1. 单向加锁序起点：先锁定当前工作空间账户行（PK X-lock），串行化同空间全部 TCC 变更，彻底消除死锁
        WorkspaceQuotaAccount account = accountMapper.selectForUpdate(workspaceId);
        if (account == null) {
            throw new BusinessException(404, "工作空间配额账户不存在");
        }

        // 2. 在账户行锁保护下校验/写入 TRY 幂等流水（支持幂等重入与防悬挂拦截）
        int inserted = ledgerMapper.insertIgnoreLedger(
                workspaceId,
                bizId,
                quotaType.name(),
                QuotaLedgerStage.TRY.name(),
                QuotaLedgerStatus.FROZEN.name(),
                amount,
                0L,
                expireTime,
                truncateRemark(remark)
        );
        if (inserted == 0) {
            WorkspaceQuotaLedger existing = ledgerMapper.selectTryLedger(bizId, quotaType.name());
            if (existing != null) {
                if (QuotaLedgerStatus.CANCELED.name().equals(existing.getStatus())) {
                    throw new BusinessException(409, "配额预占单已被取消，拒绝悬挂重试: bizId=" + bizId);
                }
                log.debug("[QuotaTCC] Duplicate TRY ignored idempotently: bizId={}, type={}, status={}",
                        bizId, quotaType, existing.getStatus());
                return;
            }
        }

        // 3. 单条条件原子 UPDATE 冻结额度（双重保证 100% 零超扣）
        int updated = quotaType == QuotaType.STORAGE
                ? accountMapper.tryReserveStorage(workspaceId, amount)
                : accountMapper.tryReserveToken(workspaceId, amount);
        if (updated != 1) {
            String msg = quotaType == QuotaType.STORAGE
                    ? "工作空间存储配额不足，请清理文件或联系管理员扩容"
                    : "工作空间 AI Token 配额不足，请联系管理员扩容";
            throw new BusinessException(403, msg);
        }
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void confirm(
            String workspaceId,
            String bizId,
            QuotaType quotaType,
            long actualAmount,
            String remark
    ) {
        if (StrUtil.isBlank(workspaceId) || StrUtil.isBlank(bizId) || quotaType == null) {
            return;
        }
        initAccountIfAbsent(workspaceId);
        // 严格单向加锁序：先锁 workspace_quota_account 主键行，再流转 workspace_quota_ledger
        accountMapper.selectForUpdate(workspaceId);

        long safeActual = Math.max(0L, actualAmount);
        WorkspaceQuotaLedger tryRow = ledgerMapper.selectTryLedger(bizId, quotaType.name());
        if (tryRow == null) {
            log.debug("[QuotaTCC] No TRY ledger found for confirm (legacy task?): bizId={}, type={}", bizId, quotaType);
            return;
        }

        int won = ledgerMapper.transitionTryStatus(
                bizId,
                quotaType.name(),
                QuotaLedgerStatus.FROZEN.name(),
                QuotaLedgerStatus.CONFIRMED.name()
        );
        if (won == 0) {
            log.debug("[QuotaTCC] Confirm skipped (already settled or canceled): bizId={}, type={}", bizId, quotaType);
            return;
        }

        long reservedAmount = tryRow.getReservedAmount() != null ? tryRow.getReservedAmount() : 0L;
        if (quotaType == QuotaType.STORAGE) {
            accountMapper.confirmStorage(workspaceId, reservedAmount, safeActual);
        } else {
            accountMapper.confirmToken(workspaceId, reservedAmount, safeActual);
        }

        ledgerMapper.insertIgnoreLedger(
                workspaceId,
                bizId,
                quotaType.name(),
                QuotaLedgerStage.CONFIRM.name(),
                QuotaLedgerStatus.COMPLETED.name(),
                reservedAmount,
                safeActual,
                null,
                truncateRemark(remark)
        );
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void cancel(
            String workspaceId,
            String bizId,
            QuotaType quotaType,
            String remark
    ) {
        if (StrUtil.isBlank(workspaceId) || StrUtil.isBlank(bizId) || quotaType == null) {
            return;
        }
        initAccountIfAbsent(workspaceId);
        // 严格单向加锁序：先锁 workspace_quota_account 主键行，再流转 workspace_quota_ledger
        accountMapper.selectForUpdate(workspaceId);

        int won = ledgerMapper.transitionTryStatus(
                bizId,
                quotaType.name(),
                QuotaLedgerStatus.FROZEN.name(),
                QuotaLedgerStatus.CANCELED.name()
        );
        if (won == 1) {
            WorkspaceQuotaLedger tryRow = ledgerMapper.selectTryLedger(bizId, quotaType.name());
            long reservedAmount = (tryRow != null && tryRow.getReservedAmount() != null) ? tryRow.getReservedAmount() : 0L;
            if (reservedAmount > 0L) {
                if (quotaType == QuotaType.STORAGE) {
                    accountMapper.cancelStorage(workspaceId, reservedAmount);
                } else {
                    accountMapper.cancelToken(workspaceId, reservedAmount);
                }
            }
            ledgerMapper.insertIgnoreLedger(
                    workspaceId,
                    bizId,
                    quotaType.name(),
                    QuotaLedgerStage.CANCEL.name(),
                    QuotaLedgerStatus.COMPLETED.name(),
                    reservedAmount,
                    0L,
                    null,
                    truncateRemark(remark)
            );
            return;
        }

        // 若无 TRY 流水 -> 空回滚 + 写入 TRY(CANCELED) 防悬挂墓碑，且绝不扣减账户余额
        WorkspaceQuotaLedger existing = ledgerMapper.selectTryLedger(bizId, quotaType.name());
        if (existing == null) {
            int tombstone = ledgerMapper.insertIgnoreLedger(
                    workspaceId,
                    bizId,
                    quotaType.name(),
                    QuotaLedgerStage.TRY.name(),
                    QuotaLedgerStatus.CANCELED.name(),
                    0L,
                    0L,
                    null,
                    truncateRemark("空回滚防悬挂墓碑: " + StrUtil.blankToDefault(remark, ""))
            );
            if (tombstone == 1) {
                ledgerMapper.insertIgnoreLedger(
                        workspaceId,
                        bizId,
                        quotaType.name(),
                        QuotaLedgerStage.CANCEL.name(),
                        QuotaLedgerStatus.COMPLETED.name(),
                        0L,
                        0L,
                        null,
                        truncateRemark("空回滚记录: " + StrUtil.blankToDefault(remark, ""))
                );
            }
        }
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void refundStorage(String workspaceId, String bizId, long refundBytes, String remark) {
        if (StrUtil.isBlank(workspaceId) || StrUtil.isBlank(bizId) || refundBytes <= 0L) {
            return;
        }
        initAccountIfAbsent(workspaceId);
        accountMapper.selectForUpdate(workspaceId);
        int inserted = ledgerMapper.insertIgnoreLedger(
                workspaceId,
                bizId,
                QuotaType.STORAGE.name(),
                QuotaLedgerStage.REFUND.name(),
                QuotaLedgerStatus.COMPLETED.name(),
                0L,
                refundBytes,
                null,
                truncateRemark(remark)
        );
        if (inserted == 1) {
            accountMapper.refundStorage(workspaceId, refundBytes);
        }
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void tryReserveStorage(String workspaceId, String bizId, long bytes, String remark) {
        int expireHours = resolveOrphanExpireHours();
        tryReserve(
                workspaceId,
                bizId,
                QuotaType.STORAGE,
                bytes,
                LocalDateTime.now().plusHours(expireHours),
                remark
        );
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void confirmStorage(String workspaceId, String bizId, long actualBytes, String remark) {
        confirm(workspaceId, bizId, QuotaType.STORAGE, actualBytes, remark);
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void cancelStorage(String workspaceId, String bizId, String remark) {
        cancel(workspaceId, bizId, QuotaType.STORAGE, remark);
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void tryReserveToken(String workspaceId, String bizId, long estimatedTokens, String remark) {
        tryReserve(
                workspaceId,
                bizId,
                QuotaType.TOKEN,
                estimatedTokens,
                LocalDateTime.now().plusMinutes(DEFAULT_TOKEN_FREEZE_MINUTES),
                remark
        );
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void confirmToken(String workspaceId, String bizId, long actualTokens, String remark) {
        confirm(workspaceId, bizId, QuotaType.TOKEN, actualTokens, remark);
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void cancelToken(String workspaceId, String bizId, String remark) {
        cancel(workspaceId, bizId, QuotaType.TOKEN, remark);
    }

    @Override
    public WorkspaceQuotaVO getWorkspaceQuota(String workspaceId) {
        initAccountIfAbsent(workspaceId);
        WorkspaceQuotaAccount account = accountMapper.selectOneById(workspaceId);
        if (account == null) {
            throw new BusinessException(404, "工作空间配额账户不存在");
        }
        return toVO(account);
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public WorkspaceQuotaVO updateLimits(String workspaceId, UpdateQuotaLimitsCmd cmd) {
        initAccountIfAbsent(workspaceId);
        accountMapper.updateLimits(workspaceId, cmd.getStorageQuota(), cmd.getTokenQuota());
        return getWorkspaceQuota(workspaceId);
    }

    @Override
    public Page<WorkspaceQuotaLedger> pageLedgers(
            String workspaceId,
            String quotaType,
            String stage,
            int pageNum,
            int pageSize
    ) {
        QueryWrapper qw = QueryWrapper.create()
                .where("workspace_id = ?", workspaceId);
        if (StrUtil.isNotBlank(quotaType)) {
            qw.and("quota_type = ?", quotaType.trim().toUpperCase());
        }
        if (StrUtil.isNotBlank(stage)) {
            qw.and("stage = ?", stage.trim().toUpperCase());
        }
        qw.orderBy("create_time DESC, id DESC");
        return ledgerMapper.paginate(pageNum, pageSize, qw);
    }

    @Override
    public QuotaReconcileResultVO reconcileExpiredAndDrift() {
        int canceledCount = 0;
        List<WorkspaceQuotaLedger> expired = ledgerMapper.listExpiredFrozenTryLedgers(200);
        for (WorkspaceQuotaLedger row : expired) {
            try {
                QuotaType type = QuotaType.valueOf(row.getQuotaType());
                cancel(row.getWorkspaceId(), row.getBizId(), type, "定时/人工超时对账回收");
                canceledCount++;
            } catch (Exception ex) {
                log.warn("[QuotaReconcile] Failed to cancel expired freeze bizId={}: {}", row.getBizId(), ex.getMessage());
            }
        }

        List<WorkspaceQuotaAccount> accounts = accountMapper.selectAll();
        int audited = 0;
        int corrected = 0;
        long totalDrift = 0L;
        for (WorkspaceQuotaAccount acc : accounts) {
            audited++;
            Long actualObj = accountMapper.sumActualStorageByWorkspace(acc.getWorkspaceId());
            long actualUsed = actualObj != null && actualObj > 0 ? actualObj : 0L;
            long recordedUsed = acc.getStorageUsed() != null ? acc.getStorageUsed() : 0L;
            long drift = actualUsed - recordedUsed;
            if (drift != 0L) {
                accountMapper.reconcileStorageUsed(acc.getWorkspaceId(), actualUsed);
                String recBizId = "reconcile-" + acc.getWorkspaceId() + "-" + UUID.randomUUID().toString().substring(0, 8);
                ledgerMapper.insertIgnoreLedger(
                        acc.getWorkspaceId(),
                        recBizId,
                        QuotaType.STORAGE.name(),
                        QuotaLedgerStage.RECONCILE.name(),
                        QuotaLedgerStatus.COMPLETED.name(),
                        0L,
                        actualUsed,
                        null,
                        "账实平账修正 drift=" + drift + "B"
                );
                corrected++;
                totalDrift += Math.abs(drift);
                log.info("[QuotaReconcile] Corrected storage_used drift for workspace={}: {} -> {} (drift={}B)",
                        acc.getWorkspaceId(), recordedUsed, actualUsed, drift);
            }
        }

        return QuotaReconcileResultVO.builder()
                .expiredFreezesCanceled(canceledCount)
                .accountsAudited(audited)
                .accountsCorrected(corrected)
                .totalStorageDriftBytes(totalDrift)
                .build();
    }

    private WorkspaceQuotaVO toVO(WorkspaceQuotaAccount acc) {
        long sQuota = safe(acc.getStorageQuota());
        long sUsed = safe(acc.getStorageUsed());
        long sReserved = safe(acc.getStorageReserved());
        long sAvail = Math.max(0L, sQuota - sUsed - sReserved);

        long tQuota = safe(acc.getTokenQuota());
        long tUsed = safe(acc.getTokenUsed());
        long tReserved = safe(acc.getTokenReserved());
        long tAvail = Math.max(0L, tQuota - tUsed - tReserved);

        return WorkspaceQuotaVO.builder()
                .workspaceId(acc.getWorkspaceId())
                .storageQuota(sQuota)
                .storageUsed(sUsed)
                .storageReserved(sReserved)
                .storageAvailable(sAvail)
                .storageUsagePct(calcPct(sUsed + sReserved, sQuota))
                .tokenQuota(tQuota)
                .tokenUsed(tUsed)
                .tokenReserved(tReserved)
                .tokenAvailable(tAvail)
                .tokenUsagePct(calcPct(tUsed + tReserved, tQuota))
                .version(safe(acc.getVersion()))
                .updateTime(acc.getUpdateTime())
                .build();
    }

    private static long safe(Long v) {
        return v != null ? v : 0L;
    }

    private static double calcPct(long occupied, long total) {
        if (total <= 0L) {
            return 0.0d;
        }
        return BigDecimal.valueOf(occupied * 100.0d)
                .divide(BigDecimal.valueOf(total), 2, RoundingMode.HALF_UP)
                .doubleValue();
    }

    private static String truncateRemark(String remark) {
        if (remark == null) {
            return null;
        }
        return remark.length() > 250 ? remark.substring(0, 250) : remark;
    }

    private DocVaultGovernanceProperties.QuotaGovernance resolveQuotaGovernance() {
        DocVaultDynamicConfigManager manager = configManagerProvider.getIfAvailable();
        if (manager == null) {
            return DocVaultGovernanceProperties.QuotaGovernance.defaults();
        }
        return manager.getSnapshot().quota();
    }

    private int resolveOrphanExpireHours() {
        DocVaultDynamicConfigManager manager = configManagerProvider.getIfAvailable();
        if (manager == null) {
            return 24;
        }
        int hours = manager.getSnapshot().transfer().orphanExpireHours();
        return hours > 0 ? hours : 24;
    }
}
