package com.xddcodec.fs.file.pipeline.outbox;

import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

/**
 * Transactional Outbox 定时中继调度器。
 * <p>
 * 通过 {@code FOR UPDATE SKIP LOCKED} 批量抢占到期 {@code PENDING} 事件，
 * 同步确认投递至 Kafka 后更新为 {@code SENT}；若 Broker 不可达或超时，按指数退避（{@code 2^retry * 5s}）
 * 延后重试，超过最大重试次数则标记为 {@code DEAD} 隔离等待人工排查或重放。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxRelayScheduler {

    private final SysOutboxEventMapper outboxEventMapper;
    private final OutboxMessageDispatcher messageDispatcher;
    private final DocVaultOutboxProperties outboxProperties;
    private final ObjectProvider<DocVaultDynamicConfigManager> dynamicConfigManagerProvider;
    private final ObjectProvider<PlatformTransactionManager> transactionManagerProvider;

    @Scheduled(fixedDelayString = "${docvault.outbox.poll-interval-ms:1000}")
    public void scheduledRelay() {
        if (!outboxProperties.isEnabled()) {
            return;
        }
        try {
            relayDueEventsOnce();
        } catch (Exception ex) {
            log.warn("[OutboxRelay] Scheduled relay iteration failed: {}", ex.getMessage());
        }
    }

    /**
     * 执行单轮抢占与投递，返回本轮处理统计（便于压测与单测断言）。
     */
    public RelayBatchResult relayDueEventsOnce() {
        PlatformTransactionManager txManager = transactionManagerProvider.getIfAvailable();
        if (txManager != null) {
            TransactionTemplate txTemplate = new TransactionTemplate(txManager);
            txTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
            RelayBatchResult res = txTemplate.execute(status -> doRelayBatch());
            return res != null ? res : RelayBatchResult.empty();
        }
        return doRelayBatch();
    }

    private RelayBatchResult doRelayBatch() {
        int batchSize = resolveBatchSize();
        LocalDateTime now = LocalDateTime.now();
        List<SysOutboxEvent> dueEvents = outboxEventMapper.lockDuePendingEvents(now, batchSize);
        if (dueEvents == null || dueEvents.isEmpty()) {
            return RelayBatchResult.empty();
        }

        int sent = 0;
        int retried = 0;
        int dead = 0;

        for (SysOutboxEvent event : dueEvents) {
            try {
                Map<String, String> headers = Map.of(
                        "eventId", event.getEventId(),
                        "eventType", event.getEventType(),
                        "aggregateType", event.getAggregateType(),
                        "aggregateId", event.getAggregateId()
                );
                messageDispatcher.dispatch(event.getTopic(), event.getAggregateId(), event.getPayload(), headers);

                LocalDateTime finishedAt = LocalDateTime.now();
                event.setStatus(DocumentEventTypes.STATUS_SENT);
                event.setLastError(null);
                event.setUpdatedAt(finishedAt);
                outboxEventMapper.update(event);
                sent++;
            } catch (Exception ex) {
                int nextRetryCount = (event.getRetryCount() == null ? 0 : event.getRetryCount()) + 1;
                int maxRetries = event.getMaxRetries() != null && event.getMaxRetries() > 0
                        ? event.getMaxRetries() : resolveMaxRetries();
                LocalDateTime failedAt = LocalDateTime.now();
                event.setRetryCount(nextRetryCount);
                event.setLastError(truncate(ex.getMessage(), 500));
                event.setUpdatedAt(failedAt);
                if (nextRetryCount >= maxRetries) {
                    event.setStatus(DocumentEventTypes.STATUS_DEAD);
                    dead++;
                    log.error("[OutboxRelay] Event {} exceeded maxRetries ({}), marked DEAD. err={}",
                            event.getEventId(), maxRetries, ex.getMessage());
                } else {
                    long backoffSeconds = Math.min(300L, (1L << Math.min(nextRetryCount, 8)) * 5L);
                    event.setNextRetryTime(failedAt.plusSeconds(backoffSeconds));
                    retried++;
                    log.warn("[OutboxRelay] Event {} dispatch failed ({}/{}), next retry in {}s. err={}",
                            event.getEventId(), nextRetryCount, maxRetries, backoffSeconds, ex.getMessage());
                }
                outboxEventMapper.update(event);
            }
        }

        if (sent > 0 || dead > 0) {
            log.debug("[OutboxRelay] Batch finished: fetched={}, sent={}, retried={}, dead={}",
                    dueEvents.size(), sent, retried, dead);
        }
        return new RelayBatchResult(dueEvents.size(), sent, retried, dead);
    }

    private int resolveBatchSize() {
        DocVaultDynamicConfigManager mgr = dynamicConfigManagerProvider.getIfAvailable();
        if (mgr != null && mgr.getSnapshot() != null) {
            DocVaultGovernanceProperties.PipelineGovernance gov = mgr.getSnapshot().pipeline();
            if (gov != null && gov.outboxBatchSize() > 0) {
                return gov.outboxBatchSize();
            }
        }
        return outboxProperties.getBatchSize();
    }

    private int resolveMaxRetries() {
        DocVaultDynamicConfigManager mgr = dynamicConfigManagerProvider.getIfAvailable();
        if (mgr != null && mgr.getSnapshot() != null) {
            DocVaultGovernanceProperties.PipelineGovernance gov = mgr.getSnapshot().pipeline();
            if (gov != null && gov.outboxMaxRetries() > 0) {
                return gov.outboxMaxRetries();
            }
        }
        return outboxProperties.getMaxRetries();
    }

    private static String truncate(String text, int maxLen) {
        if (text == null) {
            return "unknown error";
        }
        return text.length() <= maxLen ? text : text.substring(0, maxLen);
    }

    public record RelayBatchResult(int fetched, int sent, int retried, int dead) {
        public static RelayBatchResult empty() {
            return new RelayBatchResult(0, 0, 0, 0);
        }
    }
}
