package com.xddcodec.fs.file.pipeline.kafka;

import com.xddcodec.fs.file.pipeline.outbox.OutboxMessageDispatcher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 基于 Spring Kafka 同步确认的 Outbox 消息投递器（配合 acks=all + idempotence=true 保证不丢不乱序）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaOutboxMessageDispatcher implements OutboxMessageDispatcher {

    private final DocVaultKafkaProperties kafkaProperties;
    private final ObjectProvider<KafkaTemplate<String, String>> kafkaTemplateProvider;

    @Override
    public void dispatch(String topic, String partitionKey, String payload, Map<String, String> headers) throws Exception {
        if (!kafkaProperties.isEnabled()) {
            throw new IllegalStateException("DocVault Kafka is disabled (docvault.kafka.enabled=false)");
        }
        KafkaTemplate<String, String> kafkaTemplate = kafkaTemplateProvider.getIfAvailable();
        if (kafkaTemplate == null) {
            throw new IllegalStateException("KafkaTemplate bean is not available");
        }
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, partitionKey, payload);
        if (headers != null) {
            headers.forEach((k, v) -> {
                if (k != null && v != null) {
                    record.headers().add(new RecordHeader(k, v.getBytes(StandardCharsets.UTF_8)));
                }
            });
        }
        ClassLoader prev = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(KafkaOutboxMessageDispatcher.class.getClassLoader());
        try {
            kafkaTemplate.send(record).get(5, TimeUnit.SECONDS);
        } finally {
            Thread.currentThread().setContextClassLoader(prev);
        }
    }
}
