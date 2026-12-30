package com.xddcodec.fs.file.share.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * Multi-level (L1 Caffeine + L2 Redis) cache manager for hot share metadata.
 * <p>
 * Guarantees:
 * <ul>
 *     <li>In-process {@link KeyedSingleFlight} coalescing on L1/L2 cache miss (anti-breakdown).</li>
 *     <li>Negative caching for nonexistent share IDs (anti-penetration).</li>
 *     <li>TTL jitter on L2 writes (anti-avalanche).</li>
 *     <li>Monotonic version Lua CAS guard preventing stale DB reads from overwriting newer cancels.</li>
 *     <li>Redis Pub/Sub invalidation broadcast via Redisson {@link RTopic} for multi-node L1 coherence.</li>
 * </ul>
 */
@Slf4j
@Service
public class ShareMetadataCacheService {

    public static final String META_KEY_PREFIX = "docvault:share:meta:";
    public static final String VERSION_KEY_PREFIX = "docvault:share:ver:";
    public static final String INVALIDATE_TOPIC = "docvault:share:invalidate";
    public static final String DOWNLOAD_CNT_KEY_PREFIX = "docvault:share:dl:cnt:";
    public static final String VIEW_CNT_KEY_PREFIX = "docvault:share:vw:cnt:";

    private static final long L2_BASE_TTL_SECONDS = 300L;
    private static final long L2_JITTER_SECONDS = 60L;
    private static final long NEGATIVE_TTL_SECONDS = 30L;
    private static final long VERSION_TTL_SECONDS = 7L * 24 * 60 * 60;
    private static final long REDIS_FALLBACK_L1_TTL_MS = 15_000L;

    private final StringRedisTemplate stringRedisTemplate;
    private final ObjectProvider<RedissonClient> redissonClientProvider;
    private final ObjectProvider<DocVaultDynamicConfigManager> dynamicConfigManagerProvider;
    private final ObjectMapper objectMapper;

    private final Cache<String, ShareCacheSnapshot> localCache;
    private final KeyedSingleFlight<String, ShareCacheSnapshot> singleFlight = new KeyedSingleFlight<>();
    private final DefaultRedisScript<Long> casPutScript;

    private final AtomicLong l1Hits = new AtomicLong();
    private final AtomicLong l2Hits = new AtomicLong();
    private final AtomicLong dbLoads = new AtomicLong();
    private final AtomicLong casRejections = new AtomicLong();
    private final AtomicLong pubSubEvictions = new AtomicLong();

    private volatile Integer topicListenerId;

    public ShareMetadataCacheService(
            StringRedisTemplate stringRedisTemplate,
            ObjectProvider<RedissonClient> redissonClientProvider,
            ObjectProvider<DocVaultDynamicConfigManager> dynamicConfigManagerProvider,
            ObjectMapper objectMapper
    ) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.redissonClientProvider = redissonClientProvider;
        this.dynamicConfigManagerProvider = dynamicConfigManagerProvider;
        this.objectMapper = objectMapper;

        this.localCache = Caffeine.newBuilder()
                .maximumSize(10_000)
                .expireAfterWrite(Duration.ofMinutes(5))
                .build();

        this.casPutScript = new DefaultRedisScript<>();
        this.casPutScript.setScriptSource(new ResourceScriptSource(new ClassPathResource("lua/share_cache_cas_put.lua")));
        this.casPutScript.setResultType(Long.class);
    }

    @PostConstruct
    public void subscribeInvalidationTopic() {
        RedissonClient redisson = redissonClientProvider.getIfAvailable();
        if (redisson == null) {
            log.info("[ShareCache] RedissonClient unavailable; L1 Pub/Sub invalidation listener skipped.");
            return;
        }
        try {
            RTopic topic = redisson.getTopic(INVALIDATE_TOPIC);
            this.topicListenerId = topic.addListener(String.class, (channel, message) -> handleInvalidationMessage(message));
            log.info("[ShareCache] Subscribed to Redis Pub/Sub invalidation channel: {}", INVALIDATE_TOPIC);
        } catch (Exception ex) {
            log.warn("[ShareCache] Failed to subscribe to Pub/Sub topic {}: {}", INVALIDATE_TOPIC, ex.getMessage());
        }
    }

    @PreDestroy
    public void unsubscribeInvalidationTopic() {
        Integer listenerId = this.topicListenerId;
        RedissonClient redisson = redissonClientProvider.getIfAvailable();
        if (listenerId != null && redisson != null) {
            try {
                redisson.getTopic(INVALIDATE_TOPIC).removeListener(listenerId);
            } catch (Exception ex) {
                log.debug("[ShareCache] Error removing Pub/Sub listener: {}", ex.getMessage());
            }
        }
    }

    /**
     * Reads share metadata through L1 Caffeine -> SingleFlight -> L2 Redis -> DB loader.
     *
     * @param shareId  target share ID
     * @param dbLoader loader receiving the pre-read monotonic version; returns {@link ShareCacheSnapshot}
     *                 (either valid or {@link ShareCacheSnapshot#notFound}).
     */
    public ShareCacheSnapshot getOrLoad(String shareId, Function<Long, ShareCacheSnapshot> dbLoader) {
        long now = System.currentTimeMillis();
        ShareCacheSnapshot l1 = localCache.getIfPresent(shareId);
        if (l1 != null && !l1.isLocalExpired(now)) {
            l1Hits.incrementAndGet();
            return l1;
        }

        return singleFlight.execute(shareId, () -> loadFromL2OrDb(shareId, dbLoader));
    }

    private ShareCacheSnapshot loadFromL2OrDb(String shareId, Function<Long, ShareCacheSnapshot> dbLoader) {
        long now = System.currentTimeMillis();
        ShareCacheSnapshot l1DoubleCheck = localCache.getIfPresent(shareId);
        if (l1DoubleCheck != null && !l1DoubleCheck.isLocalExpired(now)) {
            l1Hits.incrementAndGet();
            return l1DoubleCheck;
        }

        long localTtlMs = resolveLocalTtlMillis();
        boolean redisHealthy = true;

        // 1. Try L2 Redis
        try {
            String raw = stringRedisTemplate.opsForValue().get(metaKey(shareId));
            if (raw != null && !raw.isBlank()) {
                ShareCacheSnapshot parsed = objectMapper.readValue(raw, ShareCacheSnapshot.class);
                long effectiveTtl = parsed.exists() ? localTtlMs : Math.min(localTtlMs, NEGATIVE_TTL_SECONDS * 1_000L);
                ShareCacheSnapshot hydrated = parsed.withLocalExpireAt(System.currentTimeMillis() + effectiveTtl);
                localCache.put(shareId, hydrated);
                l2Hits.incrementAndGet();
                return hydrated;
            }
        } catch (Exception ex) {
            redisHealthy = false;
            log.warn("[ShareCache] Redis L2 read failed for shareId={}, falling back to DB: {}", shareId, ex.getMessage());
        }

        // 2. Capture monotonic version BEFORE hitting DB (stale-write guard)
        long readVersion = 0L;
        if (redisHealthy) {
            try {
                readVersion = readCurrentVersion(shareId);
            } catch (Exception ex) {
                redisHealthy = false;
                log.warn("[ShareCache] Failed to read version for shareId={}: {}", shareId, ex.getMessage());
            }
        }

        // 3. Load from MySQL via SingleFlight leader
        dbLoads.incrementAndGet();
        ShareCacheSnapshot loaded = dbLoader.apply(readVersion);
        if (loaded == null) {
            loaded = ShareCacheSnapshot.notFound(shareId, readVersion, NEGATIVE_TTL_SECONDS * 1_000L);
        }

        // 4. Write back to L2 using Lua CAS(ver == readVersion) before populating L1
        if (redisHealthy) {
            try {
                long l2TtlSeconds = loaded.exists()
                        ? L2_BASE_TTL_SECONDS + ThreadLocalRandom.current().nextLong(0, L2_JITTER_SECONDS + 1)
                        : NEGATIVE_TTL_SECONDS;
                String json = objectMapper.writeValueAsString(loaded);
                Long written = stringRedisTemplate.execute(
                        casPutScript,
                        List.of(versionKey(shareId), metaKey(shareId)),
                        String.valueOf(readVersion),
                        json,
                        String.valueOf(l2TtlSeconds)
                );
                if (written != null && written == 1L) {
                    long effectiveL1Ttl = loaded.exists() ? localTtlMs : Math.min(localTtlMs, NEGATIVE_TTL_SECONDS * 1_000L);
                    localCache.put(shareId, loaded.withLocalExpireAt(System.currentTimeMillis() + effectiveL1Ttl));
                } else {
                    // Version advanced while DB read was in flight (e.g. concurrent cancelShares) -> discard stale backfill
                    casRejections.incrementAndGet();
                    localCache.invalidate(shareId);
                    log.info("[ShareCache] Discarded stale backfill for shareId={} (readVersion={})", shareId, readVersion);
                }
            } catch (Exception ex) {
                log.warn("[ShareCache] Redis L2 CAS write failed for shareId={}: {}", shareId, ex.getMessage());
                localCache.put(shareId, loaded.withLocalExpireAt(System.currentTimeMillis() + REDIS_FALLBACK_L1_TTL_MS));
            }
        } else {
            localCache.put(shareId, loaded.withLocalExpireAt(System.currentTimeMillis() + REDIS_FALLBACK_L1_TTL_MS));
        }

        return loaded;
    }

    /**
     * Invalidates a share across L1 + L2 + all cluster nodes by bumping its monotonic version,
     * deleting L2/quota keys, evicting local L1, and publishing a Pub/Sub invalidation event.
     */
    public long invalidate(String shareId, String reason) {
        if (shareId == null || shareId.isBlank()) {
            return 0L;
        }
        localCache.invalidate(shareId);
        long newVersion = 0L;
        try {
            Long bumped = stringRedisTemplate.opsForValue().increment(versionKey(shareId));
            newVersion = bumped != null ? bumped : 1L;
            stringRedisTemplate.expire(versionKey(shareId), Duration.ofSeconds(VERSION_TTL_SECONDS));
            stringRedisTemplate.delete(List.of(
                    metaKey(shareId),
                    DOWNLOAD_CNT_KEY_PREFIX + shareId,
                    VIEW_CNT_KEY_PREFIX + shareId
            ));
        } catch (Exception ex) {
            log.warn("[ShareCache] Redis invalidation error for shareId={}: {}", shareId, ex.getMessage());
        }

        publishInvalidation(shareId, newVersion, reason);
        return newVersion;
    }

    public void evictLocalOnly(String shareId) {
        if (shareId != null) {
            localCache.invalidate(shareId);
        }
    }

    public void clearLocalCache() {
        localCache.invalidateAll();
    }

    public long readCurrentVersion(String shareId) {
        String raw = stringRedisTemplate.opsForValue().get(versionKey(shareId));
        if (raw == null || raw.isBlank()) {
            return 0L;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException ex) {
            return 0L;
        }
    }

    public long resolveLocalTtlMillis() {
        DocVaultDynamicConfigManager manager = dynamicConfigManagerProvider.getIfAvailable();
        int seconds = manager != null
                ? manager.getSnapshot().share().shareCacheLocalTtlSeconds()
                : 60;
        return Math.max(5, seconds) * 1_000L;
    }

    public CacheMetricsSnapshot getMetricsSnapshot() {
        return new CacheMetricsSnapshot(
                l1Hits.get(),
                l2Hits.get(),
                dbLoads.get(),
                casRejections.get(),
                pubSubEvictions.get(),
                localCache.estimatedSize()
        );
    }

    public void resetMetrics() {
        l1Hits.set(0);
        l2Hits.set(0);
        dbLoads.set(0);
        casRejections.set(0);
        pubSubEvictions.set(0);
    }

    public record CacheMetricsSnapshot(
            long l1Hits,
            long l2Hits,
            long dbLoads,
            long casRejections,
            long pubSubEvictions,
            long localEstimatedSize
    ) {
    }

    private void publishInvalidation(String shareId, long version, String reason) {
        RedissonClient redisson = redissonClientProvider.getIfAvailable();
        if (redisson == null) {
            return;
        }
        try {
            String payload = shareId + "|" + version + "|" + (reason != null ? reason : "INVALIDATE");
            redisson.getTopic(INVALIDATE_TOPIC).publish(payload);
        } catch (Exception ex) {
            log.warn("[ShareCache] Pub/Sub publish failed for shareId={}: {}", shareId, ex.getMessage());
        }
    }

    private void handleInvalidationMessage(String message) {
        if (message == null || message.isBlank()) {
            return;
        }
        String[] parts = message.split("\\|", 3);
        String shareId = parts[0];
        long incomingVer = 0L;
        if (parts.length >= 2) {
            try {
                incomingVer = Long.parseLong(parts[1]);
            } catch (NumberFormatException ignored) {
            }
        }
        ShareCacheSnapshot current = localCache.getIfPresent(shareId);
        if (current == null || incomingVer == 0L || current.version() < incomingVer) {
            localCache.invalidate(shareId);
            pubSubEvictions.incrementAndGet();
            log.debug("[ShareCache] Pub/Sub evicted L1 shareId={} (incomingVer={})", shareId, incomingVer);
        }
    }

    public static String metaKey(String shareId) {
        return META_KEY_PREFIX + shareId;
    }

    public static String versionKey(String shareId) {
        return VERSION_KEY_PREFIX + shareId;
    }
}
