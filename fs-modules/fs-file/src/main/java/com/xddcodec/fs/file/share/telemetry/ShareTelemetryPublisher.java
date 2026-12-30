package com.xddcodec.fs.file.share.telemetry;

import com.xddcodec.fs.file.domain.dto.CreateFileShareAccessRecordCmd;

/**
 * SPI for asynchronous share view/download counter aggregation and access log buffering.
 * <p>
 * M3 ships {@link RedisBufferedShareTelemetryPublisher} (durable Redis Hash/List windowed batch flush),
 * while M4 can swap in a Kafka-backed implementation with zero changes to business services.
 */
public interface ShareTelemetryPublisher {

    void recordView(String shareId, CreateFileShareAccessRecordCmd accessRecordCmd);

    void recordDownload(String shareId);

    /**
     * Flushes any buffered deltas and access records to MySQL immediately.
     *
     * @return summary of flushed counts
     */
    FlushSummary flushNow();

    record FlushSummary(int updatedViewShares, int updatedDownloadShares, int insertedAccessRecords) {
        public static FlushSummary empty() {
            return new FlushSummary(0, 0, 0);
        }
    }
}
