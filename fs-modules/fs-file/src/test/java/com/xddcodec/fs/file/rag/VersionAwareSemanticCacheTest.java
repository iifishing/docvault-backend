package com.xddcodec.fs.file.rag;

import com.xddcodec.fs.file.pipeline.ai.DocVaultAiProperties;
import com.xddcodec.fs.file.pipeline.ai.DualModeTextEmbeddingService;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagCitationVO;
import com.xddcodec.fs.file.rag.service.VersionAwareSemanticCacheService;
import com.xddcodec.fs.file.rag.service.VersionAwareSemanticCacheService.LookupResult;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 真实 Redis 7 集成测试：验证版本感知语义缓存的权限隔离、高阈值同义命中与 Lua 反向索引精准失效。
 */
class VersionAwareSemanticCacheTest {

    @Test
    void semanticCacheShouldIsolateScopesAndInvalidateAtomicallyByFileId() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration("127.0.0.1", 16379);
        config.setPassword(System.getenv().getOrDefault("DOCVAULT_REDIS_PASSWORD", "docvault123"));
        LettuceConnectionFactory factory = new LettuceConnectionFactory(config);
        factory.afterPropertiesSet();

        StringRedisTemplate redis = new StringRedisTemplate(factory);
        try {
            String pong = factory.getConnection().ping();
            Assumptions.assumeTrue("PONG".equalsIgnoreCase(pong), "Local docvault-redis is not reachable");
        } catch (Exception ex) {
            factory.destroy();
            Assumptions.assumeTrue(false, "Skipping live Redis semantic cache test: " + ex.getMessage());
            return;
        }

        ObjectMapper objectMapper = new ObjectMapper();
        VersionAwareSemanticCacheService cacheService = new VersionAwareSemanticCacheService(redis, objectMapper);
        DualModeTextEmbeddingService embedder = new DualModeTextEmbeddingService(new DocVaultAiProperties(), objectMapper);

        String runId = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        String wsA = "ws-scache-a-" + runId;
        String wsB = "ws-scache-b-" + runId;
        String file1 = "file-v1-" + runId;
        String file2 = "file-v2-" + runId;

        String scopeAllA = cacheService.computeScopeHash(wsA, List.of(), List.of());
        String scopeDirA = cacheService.computeScopeHash(wsA, List.of("/dir-x/"), List.of());
        String scopeAllB = cacheService.computeScopeHash(wsB, List.of(), List.of());

        try {
            String q1 = "分片上传的默认分片大小和孤儿分片清理周期是多少？";
            String q1Paraphrase = "分片上传的默认分片大小以及孤儿分片清理周期分别是多少";
            float[] vec1 = embedder.embed(q1);
            float[] vec1Para = embedder.embed(q1Paraphrase);

            RagCitationVO c1 = new RagCitationVO(1, file1, "M1上传设计.pdf", "pdf", 3, 3, 4,
                    "分片参数", "默认分片 5MB，24 小时清理孤儿分片", 0.95d, true, "[M1上传设计.pdf P.3]");

            // 1. 写入 file1 的缓存，以及同空间引用 file2 的另一条无关缓存
            cacheService.put(wsA, scopeAllA, q1, vec1, "默认分片大小为 5MB，孤儿分片 24 小时清理 [M1上传设计.pdf P.3]。", List.of(c1), 120);

            String q2 = "SimHash 64 位海明距离默认阈值是多少？";
            float[] vec2 = embedder.embed(q2);
            RagCitationVO c2 = new RagCitationVO(1, file2, "M4查重设计.pdf", "pdf", 6, 6, 6,
                    "查重参数", "默认海明距离阈值 6", 0.96d, true, "[M4查重设计.pdf P.6]");
            cacheService.put(wsA, scopeAllA, q2, vec2, "SimHash 海明距离默认阈值为 6 [M4查重设计.pdf P.6]。", List.of(c2), 120);

            // 2. 同空间同目录作用域：高阈值命中（含近义改写）
            LookupResult exactHit = cacheService.lookup(wsA, scopeAllA, vec1, 0.92d);
            assertTrue(exactHit.hit());
            assertTrue(exactHit.similarity() >= 0.99d);
            assertTrue(exactHit.entry().answer().contains("5MB"));

            LookupResult paraHit = cacheService.lookup(wsA, scopeAllA, vec1Para, 0.80d);
            assertTrue(paraHit.hit(), "Paraphrased query should hit semantic cache");

            // 3. 跨空间与不同目录作用域绝对隔离，严禁复用缓存
            assertFalse(cacheService.lookup(wsB, scopeAllB, vec1, 0.80d).hit(), "Cross-workspace cache must miss");
            assertFalse(cacheService.lookup(wsA, scopeDirA, vec1, 0.80d).hit(), "Different dir ACL scope must miss");

            // 4. 模拟源文档 file1 更新/移入回收站 -> Lua 原子反向索引失效
            long verBefore = cacheService.currentFileVersion(wsA, file1);
            long evicted = cacheService.invalidateByFileId(wsA, file1);
            assertEquals(1L, evicted, "Should evict exactly the 1 cache entry referencing file1");
            assertEquals(verBefore + 1L, cacheService.currentFileVersion(wsA, file1), "File version must increment");

            // 5. file1 相关缓存立即失效，而引用无关文件 file2 的缓存仍保持命中！
            assertFalse(cacheService.lookup(wsA, scopeAllA, vec1, 0.80d).hit(), "Evicted file1 entry must immediately miss");
            LookupResult untouchedHit = cacheService.lookup(wsA, scopeAllA, vec2, 0.92d);
            assertTrue(untouchedHit.hit(), "Unrelated file2 cache entry must remain warm");
            assertEquals(1L, cacheService.getMetrics(wsA).invalidations());
        } finally {
            cacheService.invalidateByFileId(wsA, file1);
            cacheService.invalidateByFileId(wsA, file2);
            redis.delete("docvault:rag:file_ver:" + wsA + ":" + file1);
            redis.delete("docvault:rag:file_ver:" + wsA + ":" + file2);
            redis.delete("docvault:rag:scache:idx:" + wsA + ":" + scopeAllA);
            factory.destroy();
        }
    }
}
