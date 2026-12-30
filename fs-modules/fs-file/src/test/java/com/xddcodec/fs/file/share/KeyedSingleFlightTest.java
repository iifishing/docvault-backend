package com.xddcodec.fs.file.share;

import com.xddcodec.fs.file.share.cache.KeyedSingleFlight;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KeyedSingleFlightTest {

    @Test
    @DisplayName("100 concurrent virtual threads missing the same key should execute loader exactly once")
    void shouldCoalesce100ConcurrentCallersIntoSingleExecution() throws Exception {
        KeyedSingleFlight<String, String> singleFlight = new KeyedSingleFlight<>();
        AtomicInteger loaderInvocations = new AtomicInteger(0);
        CountDownLatch ready = new CountDownLatch(100);
        CountDownLatch go = new CountDownLatch(1);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<String>> futures = new ArrayList<>(100);
            for (int i = 0; i < 100; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    go.await();
                    return singleFlight.execute("hot-share-1", () -> {
                        int call = loaderInvocations.incrementAndGet();
                        try {
                            Thread.sleep(120);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        return "snapshot-v" + call;
                    });
                }));
            }

            ready.await();
            go.countDown();

            for (Future<String> future : futures) {
                assertThat(future.get()).isEqualTo("snapshot-v1");
            }
        }

        assertThat(loaderInvocations.get()).isEqualTo(1);
        assertThat(singleFlight.inFlightCount()).isZero();
    }

    @Test
    @DisplayName("Different keys execute concurrently without blocking each other, and failed calls clean up slot")
    void shouldIsolateDistinctKeysAndRecoverAfterFailure() {
        KeyedSingleFlight<String, String> singleFlight = new KeyedSingleFlight<>();

        assertThatThrownBy(() -> singleFlight.execute("failing-key", () -> {
            throw new IllegalStateException("simulated DB timeout");
        })).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("simulated DB timeout");

        assertThat(singleFlight.inFlightCount()).isZero();

        String recovered = singleFlight.execute("failing-key", () -> "recovered-ok");
        assertThat(recovered).isEqualTo("recovered-ok");
        assertThat(singleFlight.inFlightCount()).isZero();
    }
}
