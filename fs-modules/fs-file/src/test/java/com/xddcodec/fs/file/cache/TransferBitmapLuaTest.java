package com.xddcodec.fs.file.cache;

import com.xddcodec.fs.framework.redis.repository.RedisRepository;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class TransferBitmapLuaTest {

    @Test
    void extractSetBitIndicesShouldDecodeBigEndianRedisBitmapAccurately() {
        // Byte 0: bits 0 and 7 set -> 10000001 (0x81)
        // Byte 1: bit 8 (bit 0 of byte 1) and bit 15 (bit 7 of byte 1) -> 0x81
        // Byte 2: 0x00 (empty)
        // Byte 3: bit 26 (bit 2 of byte 3 -> 0x20)
        byte[] raw = new byte[]{(byte) 0x81, (byte) 0x81, 0x00, 0x20};
        Set<Integer> indices = TransferTaskCacheManager.extractSetBitIndices(raw);
        assertEquals(Set.of(0, 7, 8, 15, 26), indices);
        assertTrue(TransferTaskCacheManager.extractSetBitIndices(null).isEmpty());
        assertTrue(TransferTaskCacheManager.extractSetBitIndices(new byte[0]).isEmpty());
    }

    @SuppressWarnings("unchecked")
    @Test
    void concurrentDuplicateChunkUploadsShouldNeverInflateBytesAndTriggerMergeExactlyOnce() throws Exception {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration("127.0.0.1", 16379);
        config.setPassword(System.getenv().getOrDefault("DOCVAULT_REDIS_PASSWORD", "docvault123"));
        LettuceConnectionFactory factory = new LettuceConnectionFactory(config);
        factory.afterPropertiesSet();

        StringRedisTemplate stringRedisTemplate = new StringRedisTemplate(factory);
        try {
            String pong = factory.getConnection().ping();
            Assumptions.assumeTrue("PONG".equalsIgnoreCase(pong), "Local docvault-redis is not reachable");
        } catch (Exception ex) {
            factory.destroy();
            Assumptions.assumeTrue(false, "Skipping live Redis Lua test: " + ex.getMessage());
            return;
        }

        RedisRepository mockRepo = mock(RedisRepository.class);
        ObjectProvider<RedissonClient> mockRedisson = mock(ObjectProvider.class);
        TransferTaskCacheManager cacheManager = new TransferTaskCacheManager(mockRepo, stringRedisTemplate, mockRedisson);

        String taskId = "junit-lua-" + UUID.randomUUID();
        int totalChunks = 6;
        long chunkSize = 5L * 1024 * 1024;
        long expectedTotalBytes = totalChunks * chunkSize;

        try {
            // 1. 先并发 16 次重复提交前 5 个分片（每片多并发重复提交），验证字节不膨胀且绝不提前触发 merge
            ExecutorService pool = Executors.newFixedThreadPool(16);
            CountDownLatch phase1Start = new CountDownLatch(1);
            AtomicInteger prematureMergeTriggers = new AtomicInteger(0);
            List<Future<?>> phase1Futures = new ArrayList<>();
            for (int t = 0; t < 16; t++) {
                final int chunkIdx = t % 5;
                final String etag = "etag-" + chunkIdx;
                phase1Futures.add(pool.submit(() -> {
                    try {
                        phase1Start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    TransferTaskCacheManager.UploadChunkRecordResult res =
                            cacheManager.recordUploadChunkAtomically(taskId, chunkIdx, etag, chunkSize, totalChunks);
                    if (res.shouldTriggerMerge()) {
                        prematureMergeTriggers.incrementAndGet();
                    }
                }));
            }
            phase1Start.countDown();
            for (Future<?> f : phase1Futures) {
                f.get(10, TimeUnit.SECONDS);
            }

            assertEquals(0, prematureMergeTriggers.get(), "Must not trigger merge before all chunks arrive");
            assertEquals(5, cacheManager.getTransferredChunks(taskId));
            assertEquals(5L * chunkSize, cacheManager.getTransferredBytes(taskId));

            // 2. 16 线程同时提交最后一片 (chunkIndex=5)，验证只有一个线程获得 shouldTriggerMerge=true 且总字节零膨胀
            CountDownLatch phase2Start = new CountDownLatch(1);
            AtomicInteger mergeWinners = new AtomicInteger(0);
            AtomicInteger newlyRecordedCount = new AtomicInteger(0);
            List<Future<?>> phase2Futures = new ArrayList<>();
            for (int t = 0; t < 16; t++) {
                phase2Futures.add(pool.submit(() -> {
                    try {
                        phase2Start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    TransferTaskCacheManager.UploadChunkRecordResult res =
                            cacheManager.recordUploadChunkAtomically(taskId, 5, "etag-5", chunkSize, totalChunks);
                    if (res.shouldTriggerMerge()) {
                        mergeWinners.incrementAndGet();
                    }
                    if (res.newlyRecorded()) {
                        newlyRecordedCount.incrementAndGet();
                    }
                }));
            }
            phase2Start.countDown();
            for (Future<?> f : phase2Futures) {
                f.get(10, TimeUnit.SECONDS);
            }
            pool.shutdownNow();

            assertEquals(1, mergeWinners.get(), "Exactly one thread must receive shouldTriggerMerge=true");
            assertEquals(1, newlyRecordedCount.get(), "Exactly one thread must observe newlyRecorded=true");
            assertEquals(totalChunks, cacheManager.getTransferredChunks(taskId));
            assertEquals(expectedTotalBytes, cacheManager.getTransferredBytes(taskId));
            assertEquals(Set.of(0, 1, 2, 3, 4, 5), cacheManager.getUploadedChunkIndices(taskId));

            // 3. 验证下载 Bitmap Lua 脚本同样幂等且精准解码边界位
            TransferTaskCacheManager.DownloadChunkRecordResult d1 =
                    cacheManager.recordDownloadChunkAtomically(taskId, 0, 1024L, 2);
            TransferTaskCacheManager.DownloadChunkRecordResult d1Dup =
                    cacheManager.recordDownloadChunkAtomically(taskId, 0, 1024L, 2);
            TransferTaskCacheManager.DownloadChunkRecordResult d2 =
                    cacheManager.recordDownloadChunkAtomically(taskId, 1, 2048L, 2);

            assertTrue(d1.newlyRecorded());
            assertFalse(d1.completed());
            assertFalse(d1Dup.newlyRecorded());
            assertEquals(1, d1Dup.downloadedChunks());
            assertTrue(d2.newlyRecorded());
            assertTrue(d2.completed());
            assertEquals(Set.of(0, 1), cacheManager.getDownloadedChunkIndices(taskId));
        } finally {
            cacheManager.cleanTask(taskId);
            factory.destroy();
        }
    }
}
