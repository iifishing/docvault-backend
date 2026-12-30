package com.xddcodec.fs.file.pipeline.kafka;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * DocVault M4 Kafka 主题与功能开关配置。
 */
@Data
@Component
@ConfigurationProperties(prefix = "docvault.kafka")
public class DocVaultKafkaProperties {

    private boolean enabled = true;

    private String documentEventsTopic = "docvault.document.events";

    private String documentDltTopic = "docvault.document.events.dlt";

    private String collectionDedupTopic = "docvault.collection.dedup";

    private String shareTelemetryTopic = "docvault.share.telemetry";

    private boolean shareTelemetryEnabled = true;
}
