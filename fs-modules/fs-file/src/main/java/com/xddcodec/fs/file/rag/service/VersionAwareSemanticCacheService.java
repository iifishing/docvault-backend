package com.xddcodec.fs.file.rag.service;

import com.xddcodec.fs.file.rag.domain.RagDtos.RagCitationVO;
import com.xddcodec.fs.file.rag.domain.RagDtos.SemanticCacheEntry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * M5 版本感知语义缓存（Version-Aware Semantic Cache）：
 * <ol>
 *     <li>按 {@code workspaceId + sorted(treePathPrefixes) + sorted(suffixes)} 生成权限隔离 {@code scopeHash}，严禁跨空间/跨目录复用；</li>
 *     <li>高阈值余弦相似度命中（默认 {@code >= 0.92}），命中时跳过 ES 检索与 LLM 推理，TTFT 压降至毫秒级且零 Token 扣费；</li>
 *     <li>维护 {@code file_id -> (scopeHash|entryId)} 反向索引与 {@code file_ver} 逻辑版本号：
 *     源文档更新、重解析、重命名、移动目录、移入回收站或彻底删除时，单次 Redis Lua 原子失效全部关联脏缓存并递增版本号，
 *     命中读取前二次校验版本一致，彻底杜绝过期幻觉与竞态脏读。</li>
 * </ol>
 */
@Slf4j
@Service
public class VersionAwareSemanticCacheService {

    private static final String ENTRY_PREFIX = "docvault:rag:scache:entry:";
    private static final String IDX_PREFIX = "docvault:rag:scache:idx:";
    private static final String FILE_REV_PREFIX = "docvault:rag:scache:file_rev:";
    private static final String FILE_VER_PREFIX = "docvault:rag:file_ver:";
    private static final int MAX_ENTRIES_PER_SCOPE = 200;

    private final StringRedisTemplate stringRedisTemplate;
    private final ObjectMapper objectMapper;

    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> invalidateByFileScript;

    private final ConcurrentHashMap<String, WorkspaceCacheMetrics> metricsMap = new ConcurrentHashMap<>();

    public VersionAwareSemanticCacheService(
            StringRedisTemplate stringRedisTemplate,
            ObjectMapper objectMapper
    ) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.objectMapper = objectMapper;
        this.invalidateByFileScript = new DefaultRedisScript<>();
        this.invalidateByFileScript.setScriptSource(
                new ResourceScriptSource(new ClassPathResource("lua/semantic_cache_invalidate_by_file.lua"))
        );
        this.invalidateByFileScript.setResultType(List.class);
    }

    public record LookupResult(
            boolean hit,
            double similarity,
            SemanticCacheEntry entry
    ) {
        public static LookupResult miss() {
            return new LookupResult(false, 0.0d, null);
        }
    }

    public record MetricsSnapshot(long hits, long misses, long invalidations) {
    }

    /**
     * 计算权限作用域指纹，确保不同工作空间、目录前缀或后缀筛选严格隔离。
     */
    public String computeScopeHash(
            String workspaceId,
            List<String> allowedTreePathPrefixes,
            List<String> suffixes
    ) {
        List<String> sortedPaths = allowedTreePathPrefixes == null ? List.of() :
                allowedTreePathPrefixes.stream()
                        .filter(s -> s != null && !s.isBlank())
                        .map(s -> s.endsWith("/") ? s : s + "/")
                        .distinct()
                        .sorted()
                        .toList();
        List<String> sortedSuffixes = suffixes == null ? List.of() :
                suffixes.stream()
                        .filter(s -> s != null && !s.isBlank())
                        .map(s -> s.trim().toLowerCase())
                        .distinct()
                        .sorted()
                        .toList();
        String raw = workspaceId + "|dirs:" + String.join(",", sortedPaths)
                + "|ext:" + String.join(",", sortedSuffixes);
        return sha256Hex16(raw);
    }

    public LookupResult lookup(
            String workspaceId,
            String scopeHash,
            float[] queryEmbedding,
            double threshold
    ) {
        if (isBlank(workspaceId) || isBlank(scopeHash) || queryEmbedding == null || queryEmbedding.length == 0) {
            return LookupResult.miss();
        }
        WorkspaceCacheMetrics metrics = metricsFor(workspaceId);
        try {
            String idxKey = idxKey(workspaceId, scopeHash);
            List<String> entryIds = stringRedisTemplate.opsForList().range(idxKey, 0, MAX_ENTRIES_PER_SCOPE - 1);
            if (entryIds == null || entryIds.isEmpty()) {
                metrics.misses.incrementAndGet();
                return LookupResult.miss();
            }

            List<String> entryKeys = new ArrayList<>(entryIds.size());
            for (String entryId : entryIds) {
                entryKeys.add(entryKey(workspaceId, scopeHash, entryId));
            }
            List<String> rawValues = stringRedisTemplate.opsForValue().multiGet(entryKeys);
            if (rawValues == null || rawValues.isEmpty()) {
                metrics.misses.incrementAndGet();
                return LookupResult.miss();
            }

            SemanticCacheEntry bestEntry = null;
            double bestSim = -1.0d;
            List<String> staleIds = new ArrayList<>();

            for (int i = 0; i < rawValues.size(); i++) {
                String raw = rawValues.get(i);
                String entryId = entryIds.get(i);
                if (raw == null || raw.isBlank()) {
                    staleIds.add(entryId);
                    continue;
                }
                SemanticCacheEntry candidate;
                try {
                    candidate = objectMapper.readValue(raw, SemanticCacheEntry.class);
                } catch (Exception ex) {
                    staleIds.add(entryId);
                    continue;
                }
                if (candidate.embedding() == null || candidate.embedding().length != queryEmbedding.length) {
                    continue;
                }
                double sim = cosineSimilarity(queryEmbedding, candidate.embedding());
                if (sim >= threshold && sim > bestSim) {
                    if (isVersionFresh(workspaceId, candidate.fileVersions())) {
                        bestSim = sim;
                        bestEntry = candidate;
                    } else {
                        staleIds.add(entryId);
                        stringRedisTemplate.delete(entryKey(workspaceId, scopeHash, entryId));
                    }
                }
            }

            if (!staleIds.isEmpty()) {
                for (String staleId : staleIds) {
                    stringRedisTemplate.opsForList().remove(idxKey, 0, staleId);
                }
            }

            if (bestEntry != null) {
                metrics.hits.incrementAndGet();
                return new LookupResult(true, bestSim, bestEntry);
            }
            metrics.misses.incrementAndGet();
            return LookupResult.miss();
        } catch (Exception ex) {
            log.warn("[SemanticCache] Lookup degraded (Redis error): ws={}, err={}", workspaceId, ex.getMessage());
            metrics.misses.incrementAndGet();
            return LookupResult.miss();
        }
    }

    public void put(
            String workspaceId,
            String scopeHash,
            String query,
            float[] queryEmbedding,
            String answer,
            List<RagCitationVO> citations,
            int ttlSeconds
    ) {
        if (isBlank(workspaceId) || isBlank(scopeHash) || queryEmbedding == null
                || answer == null || answer.isBlank() || citations == null || citations.isEmpty()) {
            return;
        }
        try {
            Set<String> citedFileIds = new LinkedHashSet<>();
            for (RagCitationVO c : citations) {
                if (c != null && !isBlank(c.fileId())) {
                    citedFileIds.add(c.fileId());
                }
            }
            if (citedFileIds.isEmpty()) {
                return;
            }

            Map<String, Long> fileVersions = snapshotFileVersions(workspaceId, citedFileIds);
            String entryId = UUID.randomUUID().toString().replace("-", "");
            SemanticCacheEntry entry = new SemanticCacheEntry(
                    entryId,
                    workspaceId,
                    scopeHash,
                    query,
                    queryEmbedding,
                    answer,
                    List.copyOf(citations),
                    fileVersions,
                    System.currentTimeMillis()
            );

            Duration ttl = Duration.ofSeconds(Math.max(30, ttlSeconds));
            Duration revTtl = Duration.ofSeconds(Math.max(ttlSeconds * 2L, 3600L));

            String eKey = entryKey(workspaceId, scopeHash, entryId);
            String idxKey = idxKey(workspaceId, scopeHash);
            stringRedisTemplate.opsForValue().set(eKey, objectMapper.writeValueAsString(entry), ttl);
            stringRedisTemplate.opsForList().leftPush(idxKey, entryId);
            stringRedisTemplate.opsForList().trim(idxKey, 0, MAX_ENTRIES_PER_SCOPE - 1);
            stringRedisTemplate.expire(idxKey, ttl);

            String revMember = scopeHash + "|" + entryId;
            for (String fileId : citedFileIds) {
                String revKey = fileRevKey(workspaceId, fileId);
                stringRedisTemplate.opsForSet().add(revKey, revMember);
                stringRedisTemplate.expire(revKey, revTtl);
            }
        } catch (Exception ex) {
            log.warn("[SemanticCache] Put skipped due to Redis error: ws={}, err={}", workspaceId, ex.getMessage());
        }
    }

    /**
     * 文件版本变更/重命名/移动/软删/还原/彻底删除时调用：单次 Redis Lua 原子清除所有关联缓存并递增文件逻辑版本号。
     */
    public long invalidateByFileId(String workspaceId, String fileId) {
        if (isBlank(workspaceId) || isBlank(fileId)) {
            return 0L;
        }
        try {
            @SuppressWarnings("unchecked")
            List<Object> res = stringRedisTemplate.execute(
                    invalidateByFileScript,
                    List.of(fileRevKey(workspaceId, fileId), fileVerKey(workspaceId, fileId)),
                    ENTRY_PREFIX + workspaceId + ":",
                    IDX_PREFIX + workspaceId + ":"
            );
            long deleted = (res != null && !res.isEmpty()) ? toLong(res.getFirst()) : 0L;
            if (deleted > 0L) {
                metricsFor(workspaceId).invalidations.addAndGet(deleted);
            }
            log.debug("[SemanticCache] Invalidated fileId={} in ws={}, evictedEntries={}", fileId, workspaceId, deleted);
            return deleted;
        } catch (Exception ex) {
            log.warn("[SemanticCache] Invalidate failed (Redis error): ws={}, fileId={}, err={}",
                    workspaceId, fileId, ex.getMessage());
            return 0L;
        }
    }

    public long currentFileVersion(String workspaceId, String fileId) {
        if (isBlank(workspaceId) || isBlank(fileId)) {
            return 0L;
        }
        try {
            String v = stringRedisTemplate.opsForValue().get(fileVerKey(workspaceId, fileId));
            return v == null ? 0L : Long.parseLong(v.trim());
        } catch (Exception ex) {
            return 0L;
        }
    }

    public MetricsSnapshot getMetrics(String workspaceId) {
        if (isBlank(workspaceId)) {
            return new MetricsSnapshot(0L, 0L, 0L);
        }
        WorkspaceCacheMetrics m = metricsMap.get(workspaceId);
        if (m == null) {
            return new MetricsSnapshot(0L, 0L, 0L);
        }
        return new MetricsSnapshot(m.hits.get(), m.misses.get(), m.invalidations.get());
    }

    private Map<String, Long> snapshotFileVersions(String workspaceId, Set<String> fileIds) {
        List<String> ids = new ArrayList<>(fileIds);
        List<String> verKeys = ids.stream().map(id -> fileVerKey(workspaceId, id)).toList();
        List<String> rawVals = stringRedisTemplate.opsForValue().multiGet(verKeys);
        Map<String, Long> versions = new LinkedHashMap<>(ids.size());
        for (int i = 0; i < ids.size(); i++) {
            String raw = (rawVals != null && i < rawVals.size()) ? rawVals.get(i) : null;
            long ver = 0L;
            if (raw != null && !raw.isBlank()) {
                try {
                    ver = Long.parseLong(raw.trim());
                } catch (NumberFormatException ignored) {
                }
            }
            versions.put(ids.get(i), ver);
        }
        return versions;
    }

    private boolean isVersionFresh(String workspaceId, Map<String, Long> recordedVersions) {
        if (recordedVersions == null || recordedVersions.isEmpty()) {
            return true;
        }
        List<String> fileIds = new ArrayList<>(recordedVersions.keySet());
        List<String> verKeys = fileIds.stream().map(id -> fileVerKey(workspaceId, id)).toList();
        List<String> liveVals = stringRedisTemplate.opsForValue().multiGet(verKeys);
        for (int i = 0; i < fileIds.size(); i++) {
            long expected = recordedVersions.getOrDefault(fileIds.get(i), 0L);
            String raw = (liveVals != null && i < liveVals.size()) ? liveVals.get(i) : null;
            long live = 0L;
            if (raw != null && !raw.isBlank()) {
                try {
                    live = Long.parseLong(raw.trim());
                } catch (NumberFormatException ignored) {
                }
            }
            if (live != expected) {
                return false;
            }
        }
        return true;
    }

    private WorkspaceCacheMetrics metricsFor(String workspaceId) {
        return metricsMap.computeIfAbsent(workspaceId, k -> new WorkspaceCacheMetrics());
    }

    private static String entryKey(String workspaceId, String scopeHash, String entryId) {
        return ENTRY_PREFIX + workspaceId + ":" + scopeHash + ":" + entryId;
    }

    private static String idxKey(String workspaceId, String scopeHash) {
        return IDX_PREFIX + workspaceId + ":" + scopeHash;
    }

    private static String fileRevKey(String workspaceId, String fileId) {
        return FILE_REV_PREFIX + workspaceId + ":" + fileId;
    }

    private static String fileVerKey(String workspaceId, String fileId) {
        return FILE_VER_PREFIX + workspaceId + ":" + fileId;
    }

    public static double cosineSimilarity(float[] a, float[] b) {
        if (a == null || b == null || a.length != b.length || a.length == 0) {
            return 0.0d;
        }
        double dot = 0.0d;
        double normA = 0.0d;
        double normB = 0.0d;
        for (int i = 0; i < a.length; i++) {
            dot += (double) a[i] * b[i];
            normA += (double) a[i] * a[i];
            normB += (double) b[i] * b[i];
        }
        if (normA <= 1e-12 || normB <= 1e-12) {
            return 0.0d;
        }
        return dot / (Math.sqrt(normA) * Math.sqrt(normB));
    }

    private static String sha256Hex16(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(16);
            for (int i = 0; i < 8; i++) {
                sb.append(String.format("%02x", digest[i]));
            }
            return sb.toString();
        } catch (Exception ex) {
            return Integer.toHexString(input.hashCode());
        }
    }

    private static long toLong(Object val) {
        if (val instanceof Number n) {
            return n.longValue();
        }
        try {
            return Long.parseLong(String.valueOf(val));
        } catch (Exception ex) {
            return 0L;
        }
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    private static final class WorkspaceCacheMetrics {
        final AtomicLong hits = new AtomicLong(0L);
        final AtomicLong misses = new AtomicLong(0L);
        final AtomicLong invalidations = new AtomicLong(0L);
    }
}
