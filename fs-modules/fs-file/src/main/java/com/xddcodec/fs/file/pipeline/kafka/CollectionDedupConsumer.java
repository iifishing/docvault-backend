package com.xddcodec.fs.file.pipeline.kafka;

import com.xddcodec.fs.file.pipeline.dedup.CollectionSimilarityService;
import com.xddcodec.fs.file.pipeline.outbox.DocumentEventTypes;
import com.xddcodec.fs.file.pipeline.outbox.SysEventConsumeLog;
import com.xddcodec.fs.file.pipeline.outbox.SysEventConsumeLogMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;

/**
 * 收集箱增量双层查重 Kafka 消费者（按 collectionId 分区保序，避免同一收集箱并发写冲突）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "docvault.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
public class CollectionDedupConsumer {

    public static final String CONSUMER_GROUP = "docvault-collection-dedup-cg";

    private final SysEventConsumeLogMapper consumeLogMapper;
    private final CollectionSimilarityService similarityService;
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = "${docvault.kafka.collection-dedup-topic:docvault.collection.dedup}",
            groupId = CONSUMER_GROUP,
            autoStartup = "${docvault.kafka.enabled:true}"
    )
    public void onCollectionDedup(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            DocumentEventTypes.DocumentEventPayload payload = objectMapper.readValue(
                    record.value(), DocumentEventTypes.DocumentEventPayload.class);
            String eventId = payload.eventId() != null ? payload.eventId() : ("dedup-" + record.partition() + "-" + record.offset());
            int acquired = consumeLogMapper.tryAcquire(eventId, CONSUMER_GROUP, LocalDateTime.now());
            if (acquired == 0) {
                SysEventConsumeLog existing = consumeLogMapper.selectByKey(eventId, CONSUMER_GROUP);
                if (existing != null && "SUCCEEDED".equals(existing.getStatus())) {
                    if (ack != null) {
                        ack.acknowledge();
                    }
                    return;
                }
            }

            int pairs = similarityService.evaluateDocumentInCollection(payload.collectionId(), payload.fileId());
            consumeLogMapper.markSucceeded(eventId, CONSUMER_GROUP, LocalDateTime.now());
            log.debug("[CollectionDedupConsumer] Evaluated collectionId={}, fileId={}, flaggedPairs={}",
                    payload.collectionId(), payload.fileId(), pairs);
        } catch (Exception ex) {
            log.error("[CollectionDedupConsumer] Failed to evaluate collection dedup record: {}", ex.getMessage(), ex);
        } finally {
            if (ack != null) {
                ack.acknowledge();
            }
        }
    }
}
