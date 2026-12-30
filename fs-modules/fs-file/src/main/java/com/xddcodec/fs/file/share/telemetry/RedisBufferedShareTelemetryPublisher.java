package com.xddcodec.fs.file.share.telemetry;

import com.xddcodec.fs.file.domain.FileShareAccessRecord;
import com.xddcodec.fs.file.domain.dto.CreateFileShareAccessRecordCmd;
import com.xddcodec.fs.file.mapper.FileShareMapper;
import com.xddcodec.fs.file.service.FileShareAccessRecordService;
import io.github.linpeilie.Converter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Redis-buffered windowed telemetry aggregator.
 * <p>
 * Absorbs hot-share write spikes using O(1) Redis {@code HINCRBY} and {@code RPUSH}, then drains
 * deltas atomically via {@code share_delta_drain.lua} every 5 seconds into batched MySQL updates
 * and JDBC batch inserts.
 */
@Slf4j
@Service
public class RedisBufferedShareTelemetryPublisher implements ShareTelemetryPublisher {

    public static final String VIEW_DELTA_KEY = "docvault:share:delta:view";
    public static final String DOWNLOAD_DELTA_KEY = "docvault:share:delta:download";
    public static final String ACCESS_LOG_BUFFER_KEY = "docvault:share:access:buf";

    private static final int MAX_BUFFER_LIST_SIZE = 20_000;
    private static final int FLUSH_BATCH_SIZE = 500;

    private final StringRedisTemplate stringRedisTemplate;
    private final FileShareMapper fileShareMapper;
    private final FileShareAccessRecordService accessRecordService;
    private final Converter converter;
    private final ObjectMapper objectMapper;

    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> drainDeltaScript;

    public RedisBufferedShareTelemetryPublisher(
            StringRedisTemplate stringRedisTemplate,
            FileShareMapper fileShareMapper,
            FileShareAccessRecordService accessRecordService,
            Converter converter,
            ObjectMapper objectMapper
    ) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.fileShareMapper = fileShareMapper;
        this.accessRecordService = accessRecordService;
        this.converter = converter;
        this.objectMapper = objectMapper;

        this.drainDeltaScript = new DefaultRedisScript<>();
        this.drainDeltaScript.setScriptSource(new ResourceScriptSource(new ClassPathResource("lua/share_delta_drain.lua")));
        this.drainDeltaScript.setResultType(List.class);
    }

    @Override
    public void recordView(String shareId, CreateFileShareAccessRecordCmd accessRecordCmd) {
        if (shareId == null || shareId.isBlank()) {
            return;
        }
        try {
            stringRedisTemplate.opsForHash().increment(VIEW_DELTA_KEY, shareId, 1L);
            if (accessRecordCmd != null) {
                String json = objectMapper.writeValueAsString(accessRecordCmd);
                Long size = stringRedisTemplate.opsForList().rightPush(ACCESS_LOG_BUFFER_KEY, json);
                if (size != null && size > MAX_BUFFER_LIST_SIZE) {
                    stringRedisTemplate.opsForList().trim(ACCESS_LOG_BUFFER_KEY, -MAX_BUFFER_LIST_SIZE, -1);
                }
            }
        } catch (Exception ex) {
            log.warn("[ShareTelemetry] Redis buffer failed on recordView(shareId={}), falling back to DB: {}", shareId, ex.getMessage());
            try {
                fileShareMapper.incrementCounters(shareId, 1, 0);
                if (accessRecordCmd != null) {
                    accessRecordService.addShareAccessRecord(accessRecordCmd);
                }
            } catch (Exception dbEx) {
                log.debug("[ShareTelemetry] Fallback DB write failed for shareId={}: {}", shareId, dbEx.getMessage());
            }
        }
    }

    @Override
    public void recordDownload(String shareId) {
        if (shareId == null || shareId.isBlank()) {
            return;
        }
        try {
            stringRedisTemplate.opsForHash().increment(DOWNLOAD_DELTA_KEY, shareId, 1L);
        } catch (Exception ex) {
            log.warn("[ShareTelemetry] Redis buffer failed on recordDownload(shareId={}), falling back to DB: {}", shareId, ex.getMessage());
            try {
                fileShareMapper.incrementCounters(shareId, 0, 1);
            } catch (Exception dbEx) {
                log.debug("[ShareTelemetry] Fallback DB write failed for shareId={}: {}", shareId, dbEx.getMessage());
            }
        }
    }

    @Override
    public FlushSummary flushNow() {
        Map<String, Integer> viewDeltas = drainDeltas(VIEW_DELTA_KEY);
        Map<String, Integer> downloadDeltas = drainDeltas(DOWNLOAD_DELTA_KEY);

        Map<String, int[]> merged = new LinkedHashMap<>();
        viewDeltas.forEach((shareId, delta) -> merged.computeIfAbsent(shareId, k -> new int[2])[0] += delta);
        downloadDeltas.forEach((shareId, delta) -> merged.computeIfAbsent(shareId, k -> new int[2])[1] += delta);

        for (Map.Entry<String, int[]> entry : merged.entrySet()) {
            int viewDelta = entry.getValue()[0];
            int dlDelta = entry.getValue()[1];
            if (viewDelta > 0 || dlDelta > 0) {
                try {
                    fileShareMapper.incrementCounters(entry.getKey(), viewDelta, dlDelta);
                } catch (Exception ex) {
                    log.error("[ShareTelemetry] Failed to flush counters for shareId={} (view={}, dl={}): {}",
                            entry.getKey(), viewDelta, dlDelta, ex.getMessage());
                }
            }
        }

        int insertedLogs = flushAccessRecordsBatch();
        if (!merged.isEmpty() || insertedLogs > 0) {
            log.debug("[ShareTelemetry] Flushed viewShares={}, downloadShares={}, accessLogs={}",
                    viewDeltas.size(), downloadDeltas.size(), insertedLogs);
        }
        return new FlushSummary(viewDeltas.size(), downloadDeltas.size(), insertedLogs);
    }

    private Map<String, Integer> drainDeltas(String key) {
        Map<String, Integer> result = new LinkedHashMap<>();
        try {
            @SuppressWarnings("unchecked")
            List<Object> flat = stringRedisTemplate.execute(drainDeltaScript, List.of(key));
            if (flat == null || flat.size() < 2) {
                return result;
            }
            for (int i = 0; i + 1 < flat.size(); i += 2) {
                String shareId = String.valueOf(flat.get(i));
                int delta = Integer.parseInt(String.valueOf(flat.get(i + 1)));
                if (delta > 0) {
                    result.put(shareId, delta);
                }
            }
        } catch (Exception ex) {
            log.warn("[ShareTelemetry] Failed to drain Redis hash {}: {}", key, ex.getMessage());
        }
        return result;
    }

    private int flushAccessRecordsBatch() {
        List<FileShareAccessRecord> batch = new ArrayList<>();
        try {
            List<String> popped = stringRedisTemplate.opsForList().leftPop(ACCESS_LOG_BUFFER_KEY, FLUSH_BATCH_SIZE);
            if (popped == null || popped.isEmpty()) {
                return 0;
            }
            LocalDateTime now = LocalDateTime.now();
            for (String json : popped) {
                if (json == null || json.isBlank()) {
                    continue;
                }
                try {
                    CreateFileShareAccessRecordCmd cmd = objectMapper.readValue(json, CreateFileShareAccessRecordCmd.class);
                    if (cmd.getShareId() == null || cmd.getShareId().isBlank()) {
                        continue;
                    }
                    FileShareAccessRecord record = converter.convert(cmd, FileShareAccessRecord.class);
                    record.setAccessTime(now);
                    batch.add(record);
                } catch (Exception parseEx) {
                    log.debug("[ShareTelemetry] Skipped malformed access log entry: {}", parseEx.getMessage());
                }
            }
            if (!batch.isEmpty()) {
                accessRecordService.saveBatch(batch);
            }
            return batch.size();
        } catch (Exception ex) {
            log.warn("[ShareTelemetry] Failed to flush access log batch: {}", ex.getMessage());
            return 0;
        }
    }
}
