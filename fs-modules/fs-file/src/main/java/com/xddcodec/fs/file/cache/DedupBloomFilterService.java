package com.xddcodec.fs.file.cache;

import cn.hutool.core.util.StrUtil;
import com.mybatisflex.core.query.QueryWrapper;
import com.xddcodec.fs.file.domain.FileInfo;
import com.xddcodec.fs.file.mapper.FileInfoMapper;
import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.xddcodec.fs.file.domain.table.FileInfoTableDef.FILE_INFO;

/**
 * Redisson RBloomFilter pre-filter for fast-upload (dedup) checks.
 * <p>
 * Eliminates Redis lock acquisition and MySQL queries for ~99.9% of brand-new file uploads.
 * Governed dynamically by Nacos {@code transfer.bloomFilterEnabled} and degrades safely
 * to database lookup if Redis/Redisson is temporarily unavailable.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DedupBloomFilterService {

    public static final String BLOOM_FILTER_KEY = "docvault:dedup:bloom";
    private static final long EXPECTED_INSERTIONS = 1_000_000L;
    private static final double FALSE_PROBABILITY = 0.001d;

    private final ObjectProvider<RedissonClient> redissonClientProvider;
    private final FileInfoMapper fileInfoMapper;
    private final ObjectProvider<DocVaultDynamicConfigManager> configManagerProvider;

    private final AtomicBoolean initialized = new AtomicBoolean(false);

    @EventListener(ApplicationReadyEvent.class)
    public void warmUpOnStartup() {
        RedissonClient redisson = redissonClientProvider.getIfAvailable();
        if (redisson == null) {
            log.warn("[DedupBloom] RedissonClient not available; fast-upload check will fall back to MySQL.");
            return;
        }
        try {
            RBloomFilter<String> bloom = redisson.getBloomFilter(BLOOM_FILTER_KEY);
            bloom.tryInit(EXPECTED_INSERTIONS, FALSE_PROBABILITY);

            QueryWrapper query = QueryWrapper.create()
                    .select(FILE_INFO.STORAGE_PLATFORM_SETTING_ID, FILE_INFO.CONTENT_MD5, FILE_INFO.SIZE)
                    .from(FILE_INFO)
                    .where(FILE_INFO.IS_DIR.eq(false))
                    .and(FILE_INFO.CONTENT_MD5.isNotNull())
                    .and(FILE_INFO.SIZE.isNotNull());
            List<FileInfo> existingFiles = fileInfoMapper.selectListByQuery(query);

            int loaded = 0;
            for (FileInfo file : existingFiles) {
                if (StrUtil.isNotBlank(file.getContentMd5()) && file.getSize() != null) {
                    bloom.add(buildFingerprint(file.getStoragePlatformSettingId(), file.getContentMd5(), file.getSize()));
                    loaded++;
                }
            }
            initialized.set(true);
            log.info("[DedupBloom] Initialized RBloomFilter '{}' (warmed={} fingerprints, expected={}, fpp={})",
                    BLOOM_FILTER_KEY, loaded, EXPECTED_INSERTIONS, FALSE_PROBABILITY);
        } catch (Exception ex) {
            initialized.set(false);
            log.warn("[DedupBloom] Failed to warm up RBloomFilter on startup; falling back to MySQL lookup. Cause: {}",
                    ex.getMessage());
        }
    }

    /**
     * Checks whether a physical object fingerprint might exist in the repository.
     *
     * @return {@code false} when guaranteed absent (skip DB query!);
     *         {@code true} when candidate match, Bloom disabled by Nacos, or degraded (proceed to DB verification).
     */
    public boolean mightContain(String storageSettingId, String contentMd5, Long size) {
        if (StrUtil.isBlank(contentMd5) || size == null || size <= 0) {
            return true;
        }
        if (!isBloomGovernanceEnabled()) {
            return true;
        }
        if (!initialized.get()) {
            return true;
        }
        RedissonClient redisson = redissonClientProvider.getIfAvailable();
        if (redisson == null) {
            return true;
        }
        try {
            RBloomFilter<String> bloom = redisson.getBloomFilter(BLOOM_FILTER_KEY);
            return bloom.contains(buildFingerprint(storageSettingId, contentMd5, size));
        } catch (Exception ex) {
            log.warn("[DedupBloom] Redis error during Bloom check; falling back to MySQL. Cause: {}", ex.getMessage());
            return true;
        }
    }

    /**
     * Registers a newly persisted physical file fingerprint into the Bloom filter.
     */
    public void put(String storageSettingId, String contentMd5, Long size) {
        if (StrUtil.isBlank(contentMd5) || size == null || size <= 0) {
            return;
        }
        RedissonClient redisson = redissonClientProvider.getIfAvailable();
        if (redisson == null) {
            return;
        }
        try {
            RBloomFilter<String> bloom = redisson.getBloomFilter(BLOOM_FILTER_KEY);
            if (!initialized.get()) {
                bloom.tryInit(EXPECTED_INSERTIONS, FALSE_PROBABILITY);
                initialized.set(true);
            }
            bloom.add(buildFingerprint(storageSettingId, contentMd5, size));
        } catch (Exception ex) {
            log.warn("[DedupBloom] Failed to add fingerprint to RBloomFilter: {}", ex.getMessage());
        }
    }

    public boolean isInitialized() {
        return initialized.get();
    }

    public static String buildFingerprint(String storageSettingId, String contentMd5, Long size) {
        String storageKey = StrUtil.isBlank(storageSettingId) ? "local" : storageSettingId.trim();
        String normalizedMd5 = contentMd5.trim().toLowerCase(Locale.ROOT);
        return storageKey + ":" + normalizedMd5 + ":" + size;
    }

    private boolean isBloomGovernanceEnabled() {
        DocVaultDynamicConfigManager manager = configManagerProvider.getIfAvailable();
        if (manager == null) {
            return true;
        }
        return manager.getSnapshot().transfer().bloomFilterEnabled();
    }
}
