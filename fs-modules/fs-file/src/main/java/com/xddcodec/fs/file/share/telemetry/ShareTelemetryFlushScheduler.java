package com.xddcodec.fs.file.share.telemetry;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Periodic windowed flusher persisting buffered share telemetry deltas and access logs into MySQL.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ShareTelemetryFlushScheduler {

    private final ShareTelemetryPublisher telemetryPublisher;

    @Scheduled(fixedDelayString = "${docvault.share.telemetry.flush-interval-ms:5000}", initialDelay = 5_000L)
    public void scheduledFlush() {
        try {
            telemetryPublisher.flushNow();
        } catch (Exception ex) {
            log.warn("[ShareTelemetry] Scheduled flush failed: {}", ex.getMessage());
        }
    }

    @PreDestroy
    public void flushOnShutdown() {
        try {
            ShareTelemetryPublisher.FlushSummary summary = telemetryPublisher.flushNow();
            log.info("[ShareTelemetry] Shutdown flush completed: {}", summary);
        } catch (Exception ex) {
            log.debug("[ShareTelemetry] Shutdown flush skipped: {}", ex.getMessage());
        }
    }
}
