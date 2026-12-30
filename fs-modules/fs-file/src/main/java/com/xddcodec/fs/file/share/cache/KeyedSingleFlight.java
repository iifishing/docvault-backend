package com.xddcodec.fs.file.share.cache;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * In-process SingleFlight request coalescer keyed by resource identifier.
 * <p>
 * When N concurrent callers (including Java 21 virtual threads) miss the cache for the same key
 * simultaneously, only one leader invokes {@code loader}, while the remaining N-1 callers wait
 * on the shared {@link CompletableFuture} and receive the identical result or failure.
 */
public class KeyedSingleFlight<K, V> {

    private final ConcurrentHashMap<K, CompletableFuture<V>> inFlight = new ConcurrentHashMap<>();

    /**
     * Executes {@code loader} at most once among concurrent callers sharing the same {@code key}.
     */
    public V execute(K key, Supplier<V> loader) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(loader, "loader must not be null");

        CompletableFuture<V> created = new CompletableFuture<>();
        CompletableFuture<V> existing = inFlight.putIfAbsent(key, created);
        if (existing != null) {
            return awaitResult(existing);
        }

        try {
            V result = loader.get();
            created.complete(result);
            return result;
        } catch (Throwable ex) {
            created.completeExceptionally(ex);
            rethrowUnchecked(ex);
            return null; // unreachable
        } finally {
            inFlight.remove(key, created);
        }
    }

    /**
     * Returns the current number of active in-flight keys (for diagnostics/testing).
     */
    public int inFlightCount() {
        return inFlight.size();
    }

    private V awaitResult(CompletableFuture<V> future) {
        try {
            return future.join();
        } catch (CompletionException ex) {
            Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
            rethrowUnchecked(cause);
            return null; // unreachable
        }
    }

    private static void rethrowUnchecked(Throwable ex) {
        if (ex instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (ex instanceof Error error) {
            throw error;
        }
        throw new RuntimeException(ex);
    }
}
