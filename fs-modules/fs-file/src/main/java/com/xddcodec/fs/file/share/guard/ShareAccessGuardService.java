package com.xddcodec.fs.file.share.guard;

import com.xddcodec.fs.file.share.cache.ShareCacheSnapshot;
import com.xddcodec.fs.file.share.cache.ShareMetadataCacheService;
import com.xddcodec.fs.framework.common.exception.BusinessException;
import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

/**
 * Atomic Redis Lua guard for public share endpoints:
 * <ol>
 *     <li>Sliding-window brute-force rate limiter for extraction code verification (dynamic threshold from Nacos).</li>
 *     <li>Zero-oversell atomic quota enforcement for {@code maxDownloadCount} and {@code maxViewCount}.</li>
 *     <li>Scope permission validation ({@code preview} / {@code download}).</li>
 * </ol>
 */
@Slf4j
@Service
public class ShareAccessGuardService {

    public static final String VERIFY_RL_KEY_PREFIX = "docvault:share:verify:rl:";
    private static final long SLIDING_WINDOW_MILLIS = 60_000L;
    private static final long DEFAULT_COUNTER_TTL_SECONDS = 7L * 24 * 60 * 60;

    private final StringRedisTemplate stringRedisTemplate;
    private final ObjectProvider<DocVaultDynamicConfigManager> dynamicConfigManagerProvider;

    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> verifyRateLimitScript;
    private final DefaultRedisScript<Long> quotaTryConsumeScript;

    public ShareAccessGuardService(
            StringRedisTemplate stringRedisTemplate,
            ObjectProvider<DocVaultDynamicConfigManager> dynamicConfigManagerProvider
    ) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.dynamicConfigManagerProvider = dynamicConfigManagerProvider;

        this.verifyRateLimitScript = new DefaultRedisScript<>();
        this.verifyRateLimitScript.setScriptSource(new ResourceScriptSource(new ClassPathResource("lua/share_verify_rate_limit.lua")));
        this.verifyRateLimitScript.setResultType(List.class);

        this.quotaTryConsumeScript = new DefaultRedisScript<>();
        this.quotaTryConsumeScript.setScriptSource(new ResourceScriptSource(new ClassPathResource("lua/share_quota_try_consume.lua")));
        this.quotaTryConsumeScript.setResultType(Long.class);
    }

    /**
     * Enforces per-(shareId, clientIp) sliding window rate limit before verifying extraction code.
     * Throws {@link BusinessException} with code {@code 429} when exceeded.
     */
    public void checkVerifyRateLimit(String shareId, String clientIp) {
        int maxAttempts = resolveMaxVerifyAttemptsPerMin();
        String safeIp = (clientIp == null || clientIp.isBlank()) ? "unknown" : clientIp.trim();
        String key = VERIFY_RL_KEY_PREFIX + shareId + ":" + safeIp;
        try {
            @SuppressWarnings("unchecked")
            List<Object> result = stringRedisTemplate.execute(
                    verifyRateLimitScript,
                    List.of(key),
                    String.valueOf(System.currentTimeMillis()),
                    String.valueOf(SLIDING_WINDOW_MILLIS),
                    String.valueOf(maxAttempts),
                    UUID.randomUUID().toString()
            );
            if (result != null && !result.isEmpty()) {
                long allowed = toLong(result.getFirst());
                if (allowed == 0L) {
                    throw new BusinessException(429, "提取码尝试过于频繁，请 1 分钟后再试");
                }
            }
        } catch (BusinessException ex) {
            throw ex;
        } catch (Exception ex) {
            // Fail-open when Redis is temporarily unreachable so legitimate users aren't blocked
            log.warn("[ShareGuard] Sliding window rate-limit degraded (Redis error) for shareId={}: {}", shareId, ex.getMessage());
        }
    }

    /**
     * Clears sliding-window rate-limit counter after a successful extraction code verification.
     */
    public void clearVerifyRateLimit(String shareId, String clientIp) {
        String safeIp = (clientIp == null || clientIp.isBlank()) ? "unknown" : clientIp.trim();
        try {
            stringRedisTemplate.delete(VERIFY_RL_KEY_PREFIX + shareId + ":" + safeIp);
        } catch (Exception ex) {
            log.debug("[ShareGuard] Failed to clear verify rate-limit key: {}", ex.getMessage());
        }
    }

    /**
     * Constant-time share code comparison to avoid timing side-channels and NPEs.
     */
    public boolean constantTimeMatches(String expectedCode, String submittedCode) {
        if (expectedCode == null || expectedCode.isBlank()) {
            return true;
        }
        if (submittedCode == null) {
            return false;
        }
        return MessageDigest.isEqual(
                expectedCode.getBytes(StandardCharsets.UTF_8),
                submittedCode.getBytes(StandardCharsets.UTF_8)
        );
    }

    /**
     * Validates that the share grants the requested scope (e.g. "download" or "preview").
     * Empty/null scope is treated as permitting all actions for backward compatibility.
     */
    public void assertScopePermitted(ShareCacheSnapshot snapshot, String requiredScope) {
        String scope = snapshot.scope();
        if (scope == null || scope.isBlank()) {
            return;
        }
        String[] parts = scope.split(",");
        for (String part : parts) {
            if (requiredScope.equalsIgnoreCase(part.trim())) {
                return;
            }
        }
        throw new BusinessException(403, "当前分享未开放 " + requiredScope + " 权限");
    }

    /**
     * Atomically checks and consumes 1 download quota slot if {@code maxDownloadCount > 0}.
     *
     * @return {@code true} if a Redis counter slot was consumed (so caller can roll back on stream open failure).
     */
    public boolean tryConsumeDownloadQuota(ShareCacheSnapshot snapshot) {
        Integer maxLimit = snapshot.maxDownloadCount();
        if (maxLimit == null || maxLimit <= 0) {
            return false;
        }
        String key = ShareMetadataCacheService.DOWNLOAD_CNT_KEY_PREFIX + snapshot.id();
        long baseline = snapshot.downloadCount() != null ? snapshot.downloadCount() : 0L;
        long ttlSeconds = computeCounterTtlSeconds(snapshot.expireTime());
        Long res = stringRedisTemplate.execute(
                quotaTryConsumeScript,
                List.of(key),
                String.valueOf(baseline),
                String.valueOf(maxLimit),
                String.valueOf(ttlSeconds)
        );
        if (res != null && res < 0L) {
            throw new BusinessException(403, "分享下载次数已达上限（" + maxLimit + " 次）");
        }
        return true;
    }

    /**
     * Compensating decrement if download stream opening fails after quota was reserved.
     */
    public void rollbackDownloadQuota(String shareId) {
        try {
            stringRedisTemplate.opsForValue().decrement(ShareMetadataCacheService.DOWNLOAD_CNT_KEY_PREFIX + shareId);
        } catch (Exception ex) {
            log.warn("[ShareGuard] Failed to rollback download quota for shareId={}: {}", shareId, ex.getMessage());
        }
    }

    /**
     * Atomically checks and consumes 1 view quota slot if {@code maxViewCount > 0}.
     */
    public boolean tryConsumeViewQuota(ShareCacheSnapshot snapshot) {
        Integer maxLimit = snapshot.maxViewCount();
        if (maxLimit == null || maxLimit <= 0) {
            return false;
        }
        String key = ShareMetadataCacheService.VIEW_CNT_KEY_PREFIX + snapshot.id();
        long baseline = snapshot.viewCount() != null ? snapshot.viewCount() : 0L;
        long ttlSeconds = computeCounterTtlSeconds(snapshot.expireTime());
        Long res = stringRedisTemplate.execute(
                quotaTryConsumeScript,
                List.of(key),
                String.valueOf(baseline),
                String.valueOf(maxLimit),
                String.valueOf(ttlSeconds)
        );
        if (res != null && res < 0L) {
            throw new BusinessException(403, "分享查看次数已达上限（" + maxLimit + " 次）");
        }
        return true;
    }

    public int resolveMaxVerifyAttemptsPerMin() {
        DocVaultDynamicConfigManager manager = dynamicConfigManagerProvider.getIfAvailable();
        return manager != null ? manager.getSnapshot().share().verifyCodeMaxAttemptsPerMin() : 5;
    }

    private long computeCounterTtlSeconds(LocalDateTime expireTime) {
        if (expireTime == null) {
            return DEFAULT_COUNTER_TTL_SECONDS;
        }
        long diff = Duration.between(LocalDateTime.now(), expireTime).getSeconds();
        return Math.max(300L, diff + 3600L);
    }

    private static long toLong(Object val) {
        if (val instanceof Number n) {
            return n.longValue();
        }
        return Long.parseLong(String.valueOf(val));
    }
}
