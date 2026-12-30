package com.xddcodec.fs.file.pipeline.kafka;

import com.xddcodec.fs.file.pipeline.outbox.DocumentEventTypes;
import com.xddcodec.fs.file.pipeline.outbox.SysEventConsumeLog;
import com.xddcodec.fs.file.pipeline.outbox.SysEventConsumeLogMapper;
import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.concurrent.TimeUnit;

/**
 * 文档异步解析与 ES 索引同步 Kafka 消费者。
 * <p>
 * 保障三重可靠性：
 * <ol>
 *     <li>基于 {@code sys_event_consume_log(event_id, consumer_group)} 唯一主键实现严格消费幂等；</li>
 *     <li>手动 {@code MANUAL_IMMEDIATE} 位移提交，确保处理成功后才提交 offset；</li>
 *     <li>消费失败按最大重试次数控制，超限自动投递至死信主题 {@code docvault.document.events.dlt} 并标记 {@code FAILED/DEAD}，防止毒丸阻塞分区。</li>
 * </ol>
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "docvault.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
public class DocumentPipelineConsumer {

    public static final String CONSUMER_GROUP = "docvault-doc-pipeline-cg";

    private final SysEventConsumeLogMapper consumeLogMapper;
    private final DocumentPipelineService pipelineService;
    private final DocVaultKafkaProperties kafkaProperties;
    private final ObjectProvider<KafkaTemplate<String, String>> kafkaTemplateProvider;
    private final ObjectProvider<DocVaultDynamicConfigManager> dynamicConfigManagerProvider;
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = "${docvault.kafka.document-events-topic:docvault.document.events}",
            groupId = CONSUMER_GROUP,
            autoStartup = "${docvault.kafka.enabled:true}"
    )
    public void onDocumentEvent(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String rawPayload = record.value();
        DocumentEventTypes.DocumentEventPayload payload;
        try {
            payload = objectMapper.readValue(rawPayload, DocumentEventTypes.DocumentEventPayload.class);
        } catch (Exception parseEx) {
            log.error("[DocConsumer] Malformed JSON payload, routing directly to DLT: {}", parseEx.getMessage());
            routeToDlt(record.key(), rawPayload, "unknown", "Malformed JSON: " + parseEx.getMessage());
            acknowledgeQuietly(ack);
            return;
        }

        String eventId = payload.eventId() != null ? payload.eventId() : ("offset-" + record.partition() + "-" + record.offset());
        LocalDateTime now = LocalDateTime.now();
        int acquired = consumeLogMapper.tryAcquire(eventId, CONSUMER_GROUP, now);
        if (acquired == 0) {
            SysEventConsumeLog existing = consumeLogMapper.selectByKey(eventId, CONSUMER_GROUP);
            if (existing != null && ("SUCCEEDED".equals(existing.getStatus()) || "DEAD".equals(existing.getStatus()))) {
                log.debug("[DocConsumer] Duplicate eventId={} already {}, skipping idempotently.", eventId, existing.getStatus());
                acknowledgeQuietly(ack);
                return;
            }
        }

        int maxRetries = resolveMaxRetries();
        int attempt = 0;
        Exception lastException = null;
        while (attempt < maxRetries) {
            attempt++;
            try {
                pipelineService.handleDocumentEvent(payload);
                consumeLogMapper.markSucceeded(eventId, CONSUMER_GROUP, LocalDateTime.now());
                acknowledgeQuietly(ack);
                return;
            } catch (Exception ex) {
                lastException = ex;
                log.warn("[DocConsumer] Processing eventId={} (fileId={}) failed attempt {}/{}: {}",
                        eventId, payload.fileId(), attempt, maxRetries, ex.getMessage());
                consumeLogMapper.updateFailure(
                        eventId,
                        CONSUMER_GROUP,
                        attempt >= maxRetries ? "DEAD" : "RETRYING",
                        attempt,
                        truncate(ex.getMessage(), 500),
                        LocalDateTime.now()
                );
                if (attempt < maxRetries) {
                    try {
                        Thread.sleep(Math.min(2000L, 200L * attempt));
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }

        String errSummary = lastException != null ? lastException.getMessage() : "exhausted retries";
        if (payload.fileId() != null) {
            try {
                pipelineService.markParseFailed(payload.fileId(), errSummary);
            } catch (Exception ignored) {
                // best-effort status update
            }
        }
        routeToDlt(record.key() != null ? record.key() : payload.fileId(), rawPayload, eventId, errSummary);
        acknowledgeQuietly(ack);
    }

    private void routeToDlt(String key, String rawPayload, String eventId, String errorMsg) {
        KafkaTemplate<String, String> template = kafkaTemplateProvider.getIfAvailable();
        if (template == null) {
            return;
        }
        try {
            ProducerRecord<String, String> dltRecord = new ProducerRecord<>(
                    kafkaProperties.getDocumentDltTopic(),
                    key,
                    rawPayload
            );
            dltRecord.headers().add(new RecordHeader("originalEventId", eventId.getBytes(StandardCharsets.UTF_8)));
            dltRecord.headers().add(new RecordHeader("dltError", truncate(errorMsg, 300).getBytes(StandardCharsets.UTF_8)));
            template.send(dltRecord).get(3, TimeUnit.SECONDS);
            log.error("[DocConsumer] Routed poisoned eventId={} to DLT topic {}", eventId, kafkaProperties.getDocumentDltTopic());
        } catch (Exception dltEx) {
            log.error("[DocConsumer] Failed to route eventId={} to DLT: {}", eventId, dltEx.getMessage());
        }
    }

    private int resolveMaxRetries() {
        DocVaultDynamicConfigManager mgr = dynamicConfigManagerProvider.getIfAvailable();
        if (mgr != null && mgr.getSnapshot() != null && mgr.getSnapshot().pipeline() != null) {
            return Math.max(1, Math.min(mgr.getSnapshot().pipeline().outboxMaxRetries(), 5));
        }
        return 3;
    }

    private static void acknowledgeQuietly(Acknowledgment ack) {
        if (ack != null) {
            ack.acknowledge();
        }
    }

    private static String truncate(String s, int max) {
        if (s == null) {
            return "";
        }
        return s.length() <= max ? s : s.substring(0, max);
    }
}
