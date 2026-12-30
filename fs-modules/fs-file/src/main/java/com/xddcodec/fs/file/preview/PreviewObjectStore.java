package com.xddcodec.fs.file.preview;

import io.minio.BucketExistsArgs;
import io.minio.GetObjectArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import io.minio.PutObjectArgs;
import io.minio.StatObjectArgs;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

/**
 * Content-addressed object store for converted preview PDFs backed by MinIO ({@code docvault-preview} bucket)
 * with graceful fallback to local disk cache when MinIO is unreachable.
 */
@Slf4j
@Component
public class PreviewObjectStore {

    private final PreviewCacheProperties properties;
    private volatile MinioClient minioClient;
    private volatile boolean bucketEnsured;

    public PreviewObjectStore(PreviewCacheProperties properties) {
        this.properties = properties;
    }

    public Optional<byte[]> get(String objectKey) {
        if (!properties.isEnabled() || objectKey == null || objectKey.isBlank()) {
            return Optional.empty();
        }
        // 1. Try MinIO docvault-preview bucket
        try {
            MinioClient client = getOrCreateClient();
            if (client != null) {
                client.statObject(StatObjectArgs.builder()
                        .bucket(properties.getMinioBucket())
                        .object(objectKey)
                        .build());
                try (InputStream in = client.getObject(GetObjectArgs.builder()
                        .bucket(properties.getMinioBucket())
                        .object(objectKey)
                        .build())) {
                    return Optional.of(in.readAllBytes());
                }
            }
        } catch (Exception ex) {
            // Miss or transient MinIO error -> fall through to local disk fallback
            log.debug("[PreviewStore] MinIO miss/skip for key={}: {}", objectKey, ex.getMessage());
        }

        // 2. Local fallback cache
        try {
            Path localPath = resolveLocalPath(objectKey);
            if (Files.isRegularFile(localPath)) {
                return Optional.of(Files.readAllBytes(localPath));
            }
        } catch (Exception ex) {
            log.debug("[PreviewStore] Local fallback read failed for key={}: {}", objectKey, ex.getMessage());
        }
        return Optional.empty();
    }

    public boolean put(String objectKey, byte[] pdfBytes, String contentType) {
        if (!properties.isEnabled() || objectKey == null || objectKey.isBlank() || pdfBytes == null || pdfBytes.length == 0) {
            return false;
        }
        boolean storedInMinio = false;
        try {
            MinioClient client = getOrCreateClient();
            if (client != null) {
                ensureBucket(client);
                try (ByteArrayInputStream bais = new ByteArrayInputStream(pdfBytes)) {
                    client.putObject(PutObjectArgs.builder()
                            .bucket(properties.getMinioBucket())
                            .object(objectKey)
                            .stream(bais, pdfBytes.length, -1)
                            .contentType(contentType != null ? contentType : "application/pdf")
                            .build());
                }
                storedInMinio = true;
                log.info("[PreviewStore] Cached converted preview in MinIO bucket={} key={} size={}B",
                        properties.getMinioBucket(), objectKey, pdfBytes.length);
            }
        } catch (Exception ex) {
            log.warn("[PreviewStore] MinIO put failed for key={}, falling back to local disk: {}", objectKey, ex.getMessage());
        }

        if (!storedInMinio) {
            try {
                Path localPath = resolveLocalPath(objectKey);
                Files.createDirectories(localPath.getParent());
                Files.write(localPath, pdfBytes);
                return true;
            } catch (Exception ex) {
                log.warn("[PreviewStore] Local fallback write failed for key={}: {}", objectKey, ex.getMessage());
                return false;
            }
        }
        return true;
    }

    private MinioClient getOrCreateClient() {
        if (minioClient != null) {
            return minioClient;
        }
        if (properties.getMinioEndpoint() == null || properties.getMinioEndpoint().isBlank()) {
            return null;
        }
        synchronized (this) {
            if (minioClient == null) {
                minioClient = MinioClient.builder()
                        .endpoint(properties.getMinioEndpoint())
                        .credentials(properties.getMinioAccessKey(), properties.getMinioSecretKey())
                        .build();
            }
            return minioClient;
        }
    }

    private void ensureBucket(MinioClient client) throws Exception {
        if (bucketEnsured) {
            return;
        }
        synchronized (this) {
            if (!bucketEnsured) {
                boolean exists = client.bucketExists(BucketExistsArgs.builder()
                        .bucket(properties.getMinioBucket())
                        .build());
                if (!exists) {
                    client.makeBucket(MakeBucketArgs.builder()
                            .bucket(properties.getMinioBucket())
                            .build());
                }
                bucketEnsured = true;
            }
        }
    }

    private Path resolveLocalPath(String objectKey) {
        String safeName = objectKey.replace("/", "_").replace("\\", "_").replace("..", "_");
        return Path.of(properties.getLocalFallbackDir()).resolve(safeName);
    }
}
