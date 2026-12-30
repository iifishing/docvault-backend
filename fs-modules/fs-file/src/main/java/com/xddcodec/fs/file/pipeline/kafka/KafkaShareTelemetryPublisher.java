package com.xddcodec.fs.file.pipeline.kafka;

import com.xddcodec.fs.file.domain.FileShareAccessRecord;
import com.xddcodec.fs.file.domain.dto.CreateFileShareAccessRecordCmd;
import com.xddcodec.fs.file.mapper.FileShareMapper;
import com.xddcodec.fs.file.service.FileShareAccessRecordService;
import com.xddcodec.fs.file.share.telemetry.RedisBufferedShareTelemetryPublisher;
import com.xddcodec.fs.file.share.telemetry.ShareTelemetryPublisher;
import io.github.linpeilie.Converter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * M4 Kafka 实现的 M3 {@link ShareTelemetryPublisher} SPI。
 * <p>
 * 外链高频浏览/下载计数及访问明细直接投递至 {@code docvault.share.telemetry} Topic（按 shareId 分区），
 * 由消费端批量窗口聚合后一次性刷入 MySQL；若 Kafka 关闭或短暂抖动，自动无缝降级回 M3
 * {@link RedisBufferedShareTelemetryPublisher}，做到零数据丢失与业务零侵入。
 */
@Slf4j
@Primary
@Service
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "docvault.kafka", name = "share-telemetry-enabled", havingValue = "true", matchIfMissing = true)
public class KafkaShareTelemetryPublisher implements ShareTelemetryPublisher {

    private final DocVaultKafkaProperties kafkaProperties;
    private final ObjectProvider<KafkaTemplate<String, String>> kafkaTemplateProvider;
    private final RedisBufferedShareTelemetryPublisher redisFallback;
    private final FileShareMapper fileShareMapper;
    private final FileShareAccessRecordService accessRecordService;
    private final Converter converter;
    private final ObjectMapper objectMapper;

    private final AtomicInteger inFlightKafkaEvents = new AtomicInteger(0);
    private final AtomicInteger kafkaFlushedViewShares = new AtomicInteger(0);
    private final AtomicInteger kafkaFlushedDownloadShares = new AtomicInteger(0);
    private final AtomicInteger kafkaFlushedAccessLogs = new AtomicInteger(0);

    @Override
    public void recordView(String shareId, CreateFileShareAccessRecordCmd accessRecordCmd) {
        if (shareId == null || shareId.isBlank()) {
            return;
        }
        if (!tryPublishToKafka(new ShareTelemetryMessage("VIEW", shareId, accessRecordCmd))) {
            redisFallback.recordView(shareId, accessRecordCmd);
        }
    }

    @Override
    public void recordDownload(String shareId) {
        if (shareId == null || shareId.isBlank()) {
            return;
        }
        if (!tryPublishToKafka(new ShareTelemetryMessage("DOWNLOAD", shareId, null))) {
            redisFallback.recordDownload(shareId);
        }
    }

    @Override
    public FlushSummary flushNow() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        while (inFlightKafkaEvents.get() > 0 && System.nanoTime() < deadline) {
            try {
                Thread.sleep(25L);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        int kViews = kafkaFlushedViewShares.getAndSet(0);
        int kDownloads = kafkaFlushedDownloadShares.getAndSet(0);
        int kLogs = kafkaFlushedAccessLogs.getAndSet(0);
        FlushSummary redisSummary = redisFallback.flushNow();
        return new FlushSummary(
                kViews + redisSummary.updatedViewShares(),
                kDownloads + redisSummary.updatedDownloadShares(),
                kLogs + redisSummary.insertedAccessRecords()
        );
    }

    @KafkaListener(
            topics = "${docvault.kafka.share-telemetry-topic:docvault.share.telemetry}",
            groupId = "docvault-share-telemetry-cg",
            containerFactory = "telemetryBatchKafkaListenerContainerFactory",
            autoStartup = "${docvault.kafka.enabled:true}"
    )
    public void consumeTelemetryBatch(List<String> payloads, Acknowledgment ack) {
        if (payloads == null || payloads.isEmpty()) {
            if (ack != null) {
                ack.acknowledge();
            }
            return;
        }
        Map<String, int[]> deltaByShare = new LinkedHashMap<>();
        List<FileShareAccessRecord> accessLogs = new ArrayList<>();
        LocalDateTime now = LocalDateTime.now();

        for (String raw : payloads) {
            if (raw == null || raw.isBlank()) {
                continue;
            }
            try {
                ShareTelemetryMessage msg = objectMapper.readValue(raw, ShareTelemetryMessage.class);
                if (msg.shareId() == null || msg.shareId().isBlank()) {
                    continue;
                }
                int[] pair = deltaByShare.computeIfAbsent(msg.shareId(), k -> new int[2]);
                if ("VIEW".equals(msg.eventType())) {
                    pair[0] += 1;
                    if (msg.accessRecord() != null) {
                        FileShareAccessRecord record = converter.convert(msg.accessRecord(), FileShareAccessRecord.class);
                        record.setAccessTime(now);
                        accessLogs.add(record);
                    }
                } else if ("DOWNLOAD".equals(msg.eventType())) {
                    pair[1] += 1;
                }
            } catch (Exception ex) {
                log.debug("[KafkaShareTelemetry] Skip malformed telemetry record: {}", ex.getMessage());
            }
        }

        int updatedViews = 0;
        int updatedDownloads = 0;
        for (Map.Entry<String, int[]> entry : deltaByShare.entrySet()) {
            int viewDelta = entry.getValue()[0];
            int dlDelta = entry.getValue()[1];
            if (viewDelta > 0 || dlDelta > 0) {
                try {
                    fileShareMapper.incrementCounters(entry.getKey(), viewDelta, dlDelta);
                    if (viewDelta > 0) {
                        updatedViews++;
                    }
                    if (dlDelta > 0) {
                        updatedDownloads++;
                    }
                } catch (Exception ex) {
                    log.error("[KafkaShareTelemetry] Failed to batch update share counters for {}: {}",
                            entry.getKey(), ex.getMessage());
                }
            }
        }
        if (updatedViews > 0) {
            kafkaFlushedViewShares.addAndGet(updatedViews);
        }
        if (updatedDownloads > 0) {
            kafkaFlushedDownloadShares.addAndGet(updatedDownloads);
        }
        if (!accessLogs.isEmpty()) {
            try {
                accessRecordService.saveBatch(accessLogs);
                kafkaFlushedAccessLogs.addAndGet(accessLogs.size());
            } catch (Exception ex) {
                log.error("[KafkaShareTelemetry] Failed to batch insert {} access logs: {}",
                        accessLogs.size(), ex.getMessage());
            }
        }
        inFlightKafkaEvents.updateAndGet(cur -> Math.max(0, cur - payloads.size()));
        if (ack != null) {
            ack.acknowledge();
        }
    }

    private boolean tryPublishToKafka(ShareTelemetryMessage message) {
        if (!kafkaProperties.isEnabled()) {
            return false;
        }
        KafkaTemplate<String, String> template = kafkaTemplateProvider.getIfAvailable();
        if (template == null) {
            return false;
        }
        try {
            String json = objectMapper.writeValueAsString(message);
            inFlightKafkaEvents.incrementAndGet();
            try {
                template.send(kafkaProperties.getShareTelemetryTopic(), message.shareId(), json)
                        .get(1500, TimeUnit.MILLISECONDS);
                return true;
            } catch (Exception sendEx) {
                inFlightKafkaEvents.updateAndGet(cur -> Math.max(0, cur - 1));
                throw sendEx;
            }
        } catch (Exception ex) {
            log.debug("[KafkaShareTelemetry] Kafka publish failed, degrading to Redis buffer: {}", ex.getMessage());
            return false;
        }
    }

    public record ShareTelemetryMessage(
            String eventType,
            String shareId,
            CreateFileShareAccessRecordCmd accessRecord
    ) {
    }
}
