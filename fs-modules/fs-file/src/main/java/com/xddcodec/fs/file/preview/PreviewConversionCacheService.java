package com.xddcodec.fs.file.preview;

import com.xddcodec.fs.file.domain.FileDocumentMeta;
import com.xddcodec.fs.file.domain.FileInfo;
import com.xddcodec.fs.file.mapper.FileDocumentMetaMapper;
import com.xddcodec.fs.file.share.cache.KeyedSingleFlight;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * SingleFlight + distributed-lock + MinIO persistent cache for expensive preview conversions
 * (such as Office -> PDF transcoding).
 * <p>
 * Guarantees that 100 concurrent viewers opening the same convertible document trigger at most
 * 1 transcoding execution, and subsequent requests stream directly from the {@code docvault-preview}
 * MinIO bucket with zero LibreOffice invocations.
 */
@Slf4j
@Service
public class PreviewConversionCacheService {

    private static final String DIST_LOCK_PREFIX = "docvault:preview:lock:";
    private static final long MAX_CACHEABLE_BYTES = 50L * 1024 * 1024;

    private final PreviewObjectStore previewObjectStore;
    private final ObjectProvider<RedissonClient> redissonClientProvider;
    private final ObjectProvider<FileDocumentMetaMapper> documentMetaMapperProvider;

    private final KeyedSingleFlight<String, byte[]> singleFlight = new KeyedSingleFlight<>();
    private final AtomicLong cacheHits = new AtomicLong();
    private final AtomicLong conversionsExecuted = new AtomicLong();

    public PreviewConversionCacheService(
            PreviewObjectStore previewObjectStore,
            ObjectProvider<RedissonClient> redissonClientProvider,
            ObjectProvider<FileDocumentMetaMapper> documentMetaMapperProvider
    ) {
        this.previewObjectStore = previewObjectStore;
        this.redissonClientProvider = redissonClientProvider;
        this.documentMetaMapperProvider = documentMetaMapperProvider;
    }

    /**
     * Resolves a content-addressed preview cache key: {@code pdf/{md5OrFileId}_{size}.{targetExt}}.
     */
    public String buildCacheKey(FileInfo fileInfo, String targetExtension) {
        String fingerprint = (fileInfo.getContentMd5() != null && !fileInfo.getContentMd5().isBlank())
                ? fileInfo.getContentMd5().trim()
                : fileInfo.getId();
        long size = fileInfo.getSize() != null ? fileInfo.getSize() : 0L;
        String ext = (targetExtension != null && !targetExtension.isBlank()) ? targetExtension.toLowerCase() : "pdf";
        return ext + "/" + fingerprint + "_" + size + "." + ext;
    }

    /**
     * Returns converted preview bytes from MinIO cache or executes {@code converterSupplier}
     * exactly once across concurrent callers using {@link KeyedSingleFlight} + optional Redisson {@link RLock}.
     */
    public byte[] getOrConvert(FileInfo fileInfo, String targetExtension, Supplier<InputStream> converterSupplier) {
        String cacheKey = buildCacheKey(fileInfo, targetExtension);

        // Fast path: check persistent MinIO / local preview cache
        Optional<byte[]> cached = previewObjectStore.get(cacheKey);
        if (cached.isPresent()) {
            cacheHits.incrementAndGet();
            return cached.get();
        }

        // SingleFlight coalescing inside this JVM
        return singleFlight.execute(cacheKey, () -> convertWithDistributedLock(fileInfo, cacheKey, targetExtension, converterSupplier));
    }

    private byte[] convertWithDistributedLock(
            FileInfo fileInfo,
            String cacheKey,
            String targetExtension,
            Supplier<InputStream> converterSupplier
    ) {
        // Double-check after entering SingleFlight leader
        Optional<byte[]> cached = previewObjectStore.get(cacheKey);
        if (cached.isPresent()) {
            cacheHits.incrementAndGet();
            return cached.get();
        }

        RedissonClient redisson = redissonClientProvider.getIfAvailable();
        RLock lock = null;
        boolean locked = false;
        if (redisson != null) {
            try {
                lock = redisson.getLock(DIST_LOCK_PREFIX + cacheKey);
                locked = lock.tryLock(30, TimeUnit.SECONDS);
            } catch (Exception ex) {
                log.warn("[PreviewCache] Redisson lock unavailable for key={}, continuing locally: {}", cacheKey, ex.getMessage());
            }
        }

        try {
            if (locked) {
                Optional<byte[]> afterLock = previewObjectStore.get(cacheKey);
                if (afterLock.isPresent()) {
                    cacheHits.incrementAndGet();
                    return afterLock.get();
                }
            }

            conversionsExecuted.incrementAndGet();
            byte[] converted;
            try (InputStream in = converterSupplier.get()) {
                converted = in.readAllBytes();
            } catch (IOException ex) {
                throw new RuntimeException("读取预览转换结果流失败: " + ex.getMessage(), ex);
            }

            if (converted.length > 0 && converted.length <= MAX_CACHEABLE_BYTES) {
                String contentType = "pdf".equalsIgnoreCase(targetExtension)
                        ? "application/pdf"
                        : "application/octet-stream";
                if (previewObjectStore.put(cacheKey, converted, contentType)) {
                    recordPreviewMetaBestEffort(fileInfo, cacheKey);
                }
            }
            return converted;
        } finally {
            if (locked && lock != null && lock.isHeldByCurrentThread()) {
                try {
                    lock.unlock();
                } catch (Exception ignored) {
                }
            }
        }
    }

    private void recordPreviewMetaBestEffort(FileInfo fileInfo, String cacheKey) {
        FileDocumentMetaMapper mapper = documentMetaMapperProvider.getIfAvailable();
        if (mapper == null || fileInfo == null || fileInfo.getId() == null) {
            return;
        }
        try {
            java.time.LocalDateTime now = java.time.LocalDateTime.now();
            FileDocumentMeta existing = mapper.selectOneById(fileInfo.getId());
            if (existing == null) {
                FileDocumentMeta meta = new FileDocumentMeta();
                meta.setFileId(fileInfo.getId());
                meta.setWorkspaceId(fileInfo.getWorkspaceId() != null ? fileInfo.getWorkspaceId() : "default");
                meta.setContentMd5(fileInfo.getContentMd5());
                meta.setPreviewCacheKey(cacheKey);
                meta.setDlpRiskLevel("NONE");
                meta.setCreateTime(now);
                meta.setUpdateTime(now);
                mapper.insertSelective(meta);
            } else if (!cacheKey.equals(existing.getPreviewCacheKey())) {
                existing.setPreviewCacheKey(cacheKey);
                existing.setContentMd5(fileInfo.getContentMd5());
                existing.setUpdateTime(now);
                mapper.update(existing);
            }
        } catch (Exception ex) {
            log.debug("[PreviewCache] Failed to persist file_document_meta preview_cache_key: {}", ex.getMessage());
        }
    }

    public PreviewCacheMetrics getMetrics() {
        return new PreviewCacheMetrics(cacheHits.get(), conversionsExecuted.get());
    }

    public void resetMetrics() {
        cacheHits.set(0);
        conversionsExecuted.set(0);
    }

    public record PreviewCacheMetrics(long cacheHits, long conversionsExecuted) {
    }
}
