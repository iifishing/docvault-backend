package com.xddcodec.fs.share;

import com.xddcodec.fs.file.domain.FileInfo;
import com.xddcodec.fs.file.domain.FileShare;
import com.xddcodec.fs.file.mapper.FileDocumentMetaMapper;
import com.xddcodec.fs.file.mapper.FileShareMapper;
import com.xddcodec.fs.file.preview.PreviewConversionCacheService;
import com.xddcodec.fs.file.share.cache.ShareCacheSnapshot;
import com.xddcodec.fs.file.share.cache.ShareMetadataCacheService;
import com.xddcodec.fs.file.share.guard.ShareAccessGuardService;
import com.xddcodec.fs.file.share.telemetry.ShareTelemetryPublisher;
import com.xddcodec.fs.framework.common.exception.BusinessException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * M3 热点外链两级缓存、版本号防旧回填、Lua 限次/防爆破、预览 SingleFlight 与异步聚合集成测试
 */
@SpringBootTest
class ShareCacheGuardAndDlpIntegrationTest {

    @Autowired
    private ShareMetadataCacheService cacheService;

    @Autowired
    private ShareAccessGuardService guardService;

    @Autowired
    private PreviewConversionCacheService previewConversionCacheService;

    @Autowired
    private ShareTelemetryPublisher telemetryPublisher;

    @Autowired
    private FileShareMapper fileShareMapper;

    @Autowired
    private FileDocumentMetaMapper fileDocumentMetaMapper;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Test
    @DisplayName("Stale DB backfill is rejected by monotonic version Lua CAS when concurrent cancel bumps version")
    void shouldRejectStaleBackfillWhenVersionAdvancesDuringDbLoad() throws Exception {
        String shareId = "junit-m3-cas-" + UUID.randomUUID().toString().substring(0, 8);
        cacheService.invalidate(shareId, "TEST_INIT");
        long beforeRejections = cacheService.getMetricsSnapshot().casRejections();

        CountDownLatch insideDbLoad = new CountDownLatch(1);
        CountDownLatch cancelDone = new CountDownLatch(1);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<ShareCacheSnapshot> staleReader = executor.submit(() ->
                    cacheService.getOrLoad(shareId, readVersion -> {
                        insideDbLoad.countDown();
                        try {
                            cancelDone.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        FileShare staleEntity = buildDummyShare(shareId, "stale-name", 5);
                        return ShareCacheSnapshot.fromEntity(staleEntity, List.of("f1"), readVersion, 60_000L);
                    })
            );

            insideDbLoad.await();
            // Simulate concurrent cancelShares bumping monotonic version while DB read is in flight
            cacheService.invalidate(shareId, "CONCURRENT_CANCEL");
            cancelDone.countDown();

            staleReader.get();
        }

        // L2 Redis MUST NOT contain the stale snapshot, and casRejections must have incremented
        assertThat(stringRedisTemplate.opsForValue().get(ShareMetadataCacheService.metaKey(shareId))).isNull();
        assertThat(cacheService.getMetricsSnapshot().casRejections()).isGreaterThan(beforeRejections);
    }

    @Test
    @DisplayName("100 concurrent virtual threads competing for maxDownloadCount=5 strictly allow 5 and reject 95")
    void shouldEnforceMaxDownloadCountWithZeroOversellUnder100Concurrency() throws Exception {
        String shareId = "junit-m3-dl-" + UUID.randomUUID().toString().substring(0, 8);
        stringRedisTemplate.delete(ShareMetadataCacheService.DOWNLOAD_CNT_KEY_PREFIX + shareId);

        FileShare share = buildDummyShare(shareId, "hot-file", 5);
        ShareCacheSnapshot snapshot = ShareCacheSnapshot.fromEntity(share, List.of("f1"), 1L, 60_000L);

        AtomicInteger allowed = new AtomicInteger();
        AtomicInteger rejected = new AtomicInteger();
        CountDownLatch startGate = new CountDownLatch(1);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(100);
            for (int i = 0; i < 100; i++) {
                futures.add(executor.submit(() -> {
                    try {
                        startGate.await();
                        guardService.tryConsumeDownloadQuota(snapshot);
                        allowed.incrementAndGet();
                    } catch (BusinessException ex) {
                        if (ex.getCode() == 403) {
                            rejected.incrementAndGet();
                        } else {
                            throw ex;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }
            startGate.countDown();
            for (Future<?> future : futures) {
                future.get();
            }
        } finally {
            stringRedisTemplate.delete(ShareMetadataCacheService.DOWNLOAD_CNT_KEY_PREFIX + shareId);
        }

        assertThat(allowed.get()).isEqualTo(5);
        assertThat(rejected.get()).isEqualTo(95);
    }

    @Test
    @DisplayName("Sliding window brute-force guard blocks verifyCode attempts after Nacos threshold with 429")
    void shouldBlockBruteForceVerifyCodeAttemptsWith429() {
        String shareId = "junit-m3-rl-" + UUID.randomUUID().toString().substring(0, 8);
        String clientIp = "10.99.88.77";
        guardService.clearVerifyRateLimit(shareId, clientIp);

        int maxAttempts = guardService.resolveMaxVerifyAttemptsPerMin();
        try {
            for (int i = 0; i < maxAttempts; i++) {
                guardService.checkVerifyRateLimit(shareId, clientIp);
            }
            assertThatThrownBy(() -> guardService.checkVerifyRateLimit(shareId, clientIp))
                    .isInstanceOf(BusinessException.class)
                    .satisfies(ex -> assertThat(((BusinessException) ex).getCode()).isEqualTo(429));
        } finally {
            guardService.clearVerifyRateLimit(shareId, clientIp);
        }
    }

    @Test
    @DisplayName("50 concurrent Office-to-PDF preview requests trigger 1 conversion via SingleFlight and 0 on MinIO cache hit")
    void shouldCoalesceConcurrentPreviewConversionsAndCacheInMinio() throws Exception {
        String uniqueId = "junit-m3-pdf-" + UUID.randomUUID().toString().substring(0, 8);
        FileInfo file = new FileInfo();
        file.setId(uniqueId);
        file.setWorkspaceId("01kpq1bqzq1z99r0vd2xxqr3yk");
        file.setDisplayName("architecture.docx");
        file.setSuffix("docx");
        file.setSize(4096L);
        file.setContentMd5("md5-" + uniqueId);

        byte[] fakePdf = "%PDF-1.7\nDocVault M3 SingleFlight Cached Preview\n%%EOF".getBytes(StandardCharsets.UTF_8);
        AtomicInteger conversionCalls = new AtomicInteger(0);
        CountDownLatch ready = new CountDownLatch(50);
        CountDownLatch go = new CountDownLatch(1);

        try {
            try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<byte[]>> futures = new ArrayList<>(50);
                for (int i = 0; i < 50; i++) {
                    futures.add(executor.submit(() -> {
                        ready.countDown();
                        go.await();
                        return previewConversionCacheService.getOrConvert(file, "pdf", () -> {
                            conversionCalls.incrementAndGet();
                            try {
                                Thread.sleep(150);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                            return new ByteArrayInputStream(fakePdf);
                        });
                    }));
                }
                ready.await();
                go.countDown();
                for (Future<byte[]> f : futures) {
                    assertThat(f.get()).isEqualTo(fakePdf);
                }
            }

            assertThat(conversionCalls.get()).isEqualTo(1);

            // Second request must hit MinIO docvault-preview bucket with 0 conversions
            byte[] secondHit = previewConversionCacheService.getOrConvert(file, "pdf", () -> {
                conversionCalls.incrementAndGet();
                return new ByteArrayInputStream(fakePdf);
            });
            assertThat(secondHit).isEqualTo(fakePdf);
            assertThat(conversionCalls.get()).isEqualTo(1);
        } finally {
            fileDocumentMetaMapper.deleteById(uniqueId);
        }
    }

    @Test
    @DisplayName("Buffered telemetry aggregates multiple view/download increments and flushes to MySQL in one batch")
    void shouldAggregateAndFlushTelemetryCountersToMysql() {
        String shareId = "junit-m3-tel-" + UUID.randomUUID().toString().substring(0, 8);
        FileShare share = buildDummyShare(shareId, "telemetry-test", null);
        fileShareMapper.insert(share);

        try {
            for (int i = 0; i < 7; i++) {
                telemetryPublisher.recordView(shareId, null);
            }
            for (int i = 0; i < 3; i++) {
                telemetryPublisher.recordDownload(shareId);
            }

            ShareTelemetryPublisher.FlushSummary summary = telemetryPublisher.flushNow();
            assertThat(summary.updatedViewShares()).isGreaterThanOrEqualTo(1);
            assertThat(summary.updatedDownloadShares()).isGreaterThanOrEqualTo(1);

            FileShare refreshed = fileShareMapper.selectOneById(shareId);
            assertThat(refreshed.getViewCount()).isEqualTo(7);
            assertThat(refreshed.getDownloadCount()).isEqualTo(3);
        } finally {
            fileShareMapper.deleteById(shareId);
        }
    }

    private FileShare buildDummyShare(String id, String name, Integer maxDownloads) {
        FileShare share = new FileShare();
        share.setId(id);
        share.setUserId("1");
        share.setWorkspaceId("01kpq1bqzq1z99r0vd2xxqr3yk");
        share.setShareName(name);
        share.setScope("preview,download");
        share.setViewCount(0);
        share.setDownloadCount(0);
        share.setMaxDownloadCount(maxDownloads);
        share.setCreatedAt(LocalDateTime.now());
        share.setUpdatedAt(LocalDateTime.now());
        return share;
    }
}
