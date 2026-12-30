package com.xddcodec.fs.file.preview;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * Configuration properties for preview PDF conversion caching in MinIO ({@code docvault-preview})
 * with automatic local disk fallback.
 */
@Data
@Component
@ConfigurationProperties(prefix = "docvault.preview.cache")
public class PreviewCacheProperties {

    private boolean enabled = true;

    private String minioEndpoint = "http://127.0.0.1:19000";

    private String minioAccessKey = "minioadmin";

    private String minioSecretKey = "docvault123";

    private String minioBucket = "docvault-preview";

    private String localFallbackDir = System.getProperty("java.io.tmpdir") + "/docvault-preview-cache";
}
