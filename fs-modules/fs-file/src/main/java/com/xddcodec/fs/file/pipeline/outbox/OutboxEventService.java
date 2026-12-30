package com.xddcodec.fs.file.pipeline.outbox;

import cn.hutool.core.util.IdUtil;
import com.xddcodec.fs.file.domain.FileInfo;
import com.xddcodec.fs.file.pipeline.kafka.DocVaultKafkaProperties;
import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * 本地事务发件箱（Transactional Outbox）写入与管理服务。
 * <p>
 * 必须在业务写 {@code file_info} 的同一本地事务内调用，保证 DB 状态与事件落盘原子一致；
 * 事务提交后通过 {@link TransactionSynchronization#afterCommit()} 异步唤醒中继器实现毫秒级投递，
 * 若唤醒丢失则由 {@link OutboxRelayScheduler} 定时扫描兜底。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OutboxEventService {

    private final SysOutboxEventMapper outboxEventMapper;
    private final DocVaultKafkaProperties kafkaProperties;
    private final DocVaultOutboxProperties outboxProperties;
    private final ObjectProvider<DocVaultDynamicConfigManager> dynamicConfigManagerProvider;
    private final ObjectProvider<OutboxRelayScheduler> relaySchedulerProvider;
    private final ObjectMapper objectMapper;

    public SysOutboxEvent enqueueFileUploaded(FileInfo fileInfo) {
        return enqueueFileEvent(fileInfo, DocumentEventTypes.FILE_UPLOADED, null, null, null);
    }

    public SysOutboxEvent enqueueCollectionFileUploaded(
            FileInfo fileInfo,
            String collectionId,
            String submissionId,
            String submitterName
    ) {
        return enqueueFileEvent(
                fileInfo,
                DocumentEventTypes.COLLECTION_FILE_UPLOADED,
                collectionId,
                submissionId,
                submitterName
        );
    }

    public SysOutboxEvent enqueueFileLifecycleEvent(FileInfo fileInfo, String eventType) {
        if (fileInfo == null || Boolean.TRUE.equals(fileInfo.getIsDir())) {
            return null;
        }
        return enqueueFileEvent(fileInfo, eventType, null, null, null);
    }

    public SysOutboxEvent enqueueCollectionDedup(
            String workspaceId,
            String collectionId,
            String submissionId,
            String fileId,
            String fileName
    ) {
        String eventId = IdUtil.fastSimpleUUID();
        DocumentEventTypes.DocumentEventPayload payload = new DocumentEventTypes.DocumentEventPayload(
                eventId,
                DocumentEventTypes.COLLECTION_DEDUP_REQUESTED,
                workspaceId,
                fileId,
                fileName,
                null,
                null,
                null,
                false,
                collectionId,
                submissionId,
                null,
                System.currentTimeMillis()
        );
        return persistOutboxEvent(
                eventId,
                DocumentEventTypes.AGGREGATE_COLLECTION,
                collectionId,
                DocumentEventTypes.COLLECTION_DEDUP_REQUESTED,
                kafkaProperties.getCollectionDedupTopic(),
                payload
        );
    }

    public SysOutboxEvent enqueueFileEvent(
            FileInfo fileInfo,
            String eventType,
            String collectionId,
            String submissionId,
            String submitterName
    ) {
        if (fileInfo == null || fileInfo.getId() == null || Boolean.TRUE.equals(fileInfo.getIsDir())) {
            return null;
        }
        String eventId = IdUtil.fastSimpleUUID();
        DocumentEventTypes.DocumentEventPayload payload = new DocumentEventTypes.DocumentEventPayload(
                eventId,
                eventType,
                fileInfo.getWorkspaceId(),
                fileInfo.getId(),
                fileInfo.getDisplayName(),
                fileInfo.getSuffix(),
                fileInfo.getContentMd5(),
                fileInfo.getTreePath(),
                fileInfo.getIsDeleted(),
                collectionId,
                submissionId,
                submitterName,
                System.currentTimeMillis()
        );
        return persistOutboxEvent(
                eventId,
                DocumentEventTypes.AGGREGATE_FILE,
                fileInfo.getId(),
                eventType,
                kafkaProperties.getDocumentEventsTopic(),
                payload
        );
    }

    private SysOutboxEvent persistOutboxEvent(
            String eventId,
            String aggregateType,
            String aggregateId,
            String eventType,
            String topic,
            DocumentEventTypes.DocumentEventPayload payload
    ) {
        LocalDateTime now = LocalDateTime.now();
        SysOutboxEvent event = new SysOutboxEvent();
        event.setEventId(eventId);
        event.setAggregateType(aggregateType);
        event.setAggregateId(aggregateId);
        event.setEventType(eventType);
        event.setTopic(topic);
        event.setPayload(objectMapper.writeValueAsString(payload));
        event.setStatus(DocumentEventTypes.STATUS_PENDING);
        event.setRetryCount(0);
        event.setMaxRetries(resolveMaxRetries());
        event.setNextRetryTime(now);
        event.setCreatedAt(now);
        event.setUpdatedAt(now);
        outboxEventMapper.insertSelective(event);

        triggerRelayAfterCommit();
        return event;
    }

    public OutboxSummaryVO getSummary() {
        long pending = outboxEventMapper.countByStatus(DocumentEventTypes.STATUS_PENDING);
        long sent = outboxEventMapper.countByStatus(DocumentEventTypes.STATUS_SENT);
        long dead = outboxEventMapper.countByStatus(DocumentEventTypes.STATUS_DEAD);
        List<SysOutboxEvent> recentDead = outboxEventMapper.selectRecentDeadEvents(20);
        return new OutboxSummaryVO(pending, sent, dead, recentDead, resolvePipelineGovernance());
    }

    @Transactional(rollbackFor = Exception.class)
    public boolean retryDeadEvent(String eventId) {
        SysOutboxEvent event = outboxEventMapper.selectByEventId(eventId);
        if (event == null) {
            return false;
        }
        LocalDateTime now = LocalDateTime.now();
        event.setStatus(DocumentEventTypes.STATUS_PENDING);
        event.setRetryCount(0);
        event.setNextRetryTime(now);
        event.setLastError(null);
        event.setUpdatedAt(now);
        outboxEventMapper.update(event);
        triggerRelayAfterCommit();
        return true;
    }

    private void triggerRelayAfterCommit() {
        if (!outboxProperties.isEnabled()) {
            return;
        }
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    dispatchRelayAsync();
                }
            });
        } else {
            dispatchRelayAsync();
        }
    }

    private void dispatchRelayAsync() {
        OutboxRelayScheduler relay = relaySchedulerProvider.getIfAvailable();
        if (relay != null) {
            ClassLoader appClassLoader = OutboxEventService.class.getClassLoader();
            Thread.ofVirtual().name("outbox-fast-relay").start(() -> {
                ClassLoader prev = Thread.currentThread().getContextClassLoader();
                Thread.currentThread().setContextClassLoader(appClassLoader);
                try {
                    relay.relayDueEventsOnce();
                } catch (Exception ex) {
                    log.debug("[Outbox] Fast afterCommit relay skipped: {}", ex.getMessage());
                } finally {
                    Thread.currentThread().setContextClassLoader(prev);
                }
            });
        }
    }

    private int resolveMaxRetries() {
        DocVaultGovernanceProperties.PipelineGovernance gov = resolvePipelineGovernance();
        return gov != null ? gov.outboxMaxRetries() : outboxProperties.getMaxRetries();
    }

    private DocVaultGovernanceProperties.PipelineGovernance resolvePipelineGovernance() {
        DocVaultDynamicConfigManager mgr = dynamicConfigManagerProvider.getIfAvailable();
        if (mgr != null && mgr.getSnapshot() != null) {
            return mgr.getSnapshot().pipeline();
        }
        return DocVaultGovernanceProperties.PipelineGovernance.defaults();
    }

    public record OutboxSummaryVO(
            long pendingCount,
            long sentCount,
            long deadCount,
            List<SysOutboxEvent> recentDeadEvents,
            DocVaultGovernanceProperties.PipelineGovernance governance
    ) {
    }
}
