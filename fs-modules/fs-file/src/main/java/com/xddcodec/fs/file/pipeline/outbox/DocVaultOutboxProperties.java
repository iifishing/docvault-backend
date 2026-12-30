package com.xddcodec.fs.file.pipeline.outbox;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * 本地事务发件箱（Transactional Outbox）轮询与重试配置。
 */
@Data
@Component
@ConfigurationProperties(prefix = "docvault.outbox")
public class DocVaultOutboxProperties {

    private boolean enabled = true;

    private long pollIntervalMs = 1000L;

    private int batchSize = 50;

    private int maxRetries = 5;
}
