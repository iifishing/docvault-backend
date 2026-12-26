package com.xddcodec.fs.file.cache;

import com.xddcodec.fs.file.domain.FileTransferTask;
import com.xddcodec.fs.file.enums.TransferTaskStatus;
import com.xddcodec.fs.framework.redis.repository.RedisRepository;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Redis transfer state & progress manager backed by single-RTT Bitmap + Hash + Lua scripts
 * and Redisson Watchdog distributed merge locks.
 */
@Slf4j
@Component
public class TransferTaskCacheManager {

    public static final String TASK_PREFIX = "transfer:task:";
    public static final String UPLOAD_BITMAP_PREFIX = "docvault:transfer:bitmap:up:";
    public static final String UPLOAD_ETAGS_PREFIX = "docvault:transfer:etags:";
    public static final String DOWNLOAD_BITMAP_PREFIX = "docvault:transfer:bitmap:down:";
    public static final String BYTES_PREFIX = "docvault:transfer:bytes:";
    public static final String START_TIME_PREFIX = "docvault:transfer:startTime:";
    public static final String MERGE_LOCK_PREFIX = "docvault:transfer:lock:merge:";
    public static final long TASK_EXPIRE_DAYS = 7L * 24 * 60 * 60;

    public record UploadChunkRecordResult(
            boolean newlyRecorded,
            int uploadedChunks,
            long totalBytes,
            boolean shouldTriggerMerge
    ) {
    }

    public record DownloadChunkRecordResult(
            boolean newlyRecorded,
            int downloadedChunks,
            long totalBytes,
            boolean completed
    ) {
    }

    private final RedisRepository redisRepository;
    private final StringRedisTemplate stringRedisTemplate;
    private final ObjectProvider<RedissonClient> redissonClientProvider;

    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> uploadChunkScript;

    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> downloadChunkScript;

    public TransferTaskCacheManager(
            RedisRepository redisRepository,
            StringRedisTemplate stringRedisTemplate,
            ObjectProvider<RedissonClient> redissonClientProvider
    ) {
        this.redisRepository = redisRepository;
        this.stringRedisTemplate = stringRedisTemplate;
        this.redissonClientProvider = redissonClientProvider;

        this.uploadChunkScript = new DefaultRedisScript<>();
        this.uploadChunkScript.setScriptSource(new ResourceScriptSource(new ClassPathResource("lua/record_upload_chunk.lua")));
        this.uploadChunkScript.setResultType(List.class);

        this.downloadChunkScript = new DefaultRedisScript<>();
        this.downloadChunkScript.setScriptSource(new ResourceScriptSource(new ClassPathResource("lua/record_download_chunk.lua")));
        this.downloadChunkScript.setResultType(List.class);
    }

    /**
     * Atomically records an uploaded chunk in 1 Redis RTT via {@code record_upload_chunk.lua}.
     * Guarantees idempotent byte accumulation under concurrent retries and emits {@code shouldTriggerMerge = true}
     * to at most one caller when the final bit transitions from 0 to 1.
     */
    public UploadChunkRecordResult recordUploadChunkAtomically(
            String taskId,
            int chunkIndex,
            String etag,
            long chunkBytes,
            int totalChunks
    ) {
        List<String> keys = List.of(
                UPLOAD_BITMAP_PREFIX + taskId,
                UPLOAD_ETAGS_PREFIX + taskId,
                BYTES_PREFIX + taskId
        );
        List<?> raw = stringRedisTemplate.execute(
                uploadChunkScript,
                keys,
                String.valueOf(chunkIndex),
                etag,
                String.valueOf(chunkBytes),
                String.valueOf(TASK_EXPIRE_DAYS),
                String.valueOf(totalChunks)
        );
        if (raw == null || raw.size() < 4) {
            throw new IllegalStateException("Unexpected null/short response from record_upload_chunk.lua for taskId=" + taskId);
        }
        boolean isNew = toLong(raw.get(0)) == 1L;
        int uploadedCount = (int) toLong(raw.get(1));
        long totalBytes = toLong(raw.get(2));
        boolean triggerMerge = toLong(raw.get(3)) == 1L;
        return new UploadChunkRecordResult(isNew, uploadedCount, totalBytes, triggerMerge);
    }

    /**
     * Atomically records a downloaded chunk in 1 Redis RTT via {@code record_download_chunk.lua},
     * replacing the legacy Java-serialized Set with a compact Bitmap.
     */
    public DownloadChunkRecordResult recordDownloadChunkAtomically(
            String taskId,
            int chunkIndex,
            long chunkBytes,
            int totalChunks
    ) {
        List<String> keys = List.of(
                DOWNLOAD_BITMAP_PREFIX + taskId,
                BYTES_PREFIX + taskId
        );
        List<?> raw = stringRedisTemplate.execute(
                downloadChunkScript,
                keys,
                String.valueOf(chunkIndex),
                String.valueOf(chunkBytes),
                String.valueOf(TASK_EXPIRE_DAYS),
                String.valueOf(totalChunks)
        );
        if (raw == null || raw.size() < 4) {
            throw new IllegalStateException("Unexpected null/short response from record_download_chunk.lua for taskId=" + taskId);
        }
        boolean isNew = toLong(raw.get(0)) == 1L;
        int downloadedCount = (int) toLong(raw.get(1));
        long totalBytes = toLong(raw.get(2));
        boolean completed = toLong(raw.get(3)) == 1L;
        return new DownloadChunkRecordResult(isNew, downloadedCount, totalBytes, completed);
    }

    /**
     * Obtains a thread-bound Redisson Watchdog distributed lock for chunk merge mutual exclusion.
     */
    public RLock getMergeLock(String taskId) {
        RedissonClient redisson = redissonClientProvider.getIfAvailable();
        if (redisson == null) {
            throw new IllegalStateException("RedissonClient is required for merge lock acquisition");
        }
        return redisson.getLock(MERGE_LOCK_PREFIX + taskId);
    }

    public void cacheTask(FileTransferTask task) {
        if (task == null || task.getTaskId() == null) {
            log.warn("缓存任务参数无效");
            return;
        }
        Integer realCount = getTransferredChunks(task.getTaskId());
        task.setUploadedChunks(realCount);
        task.setUpdatedAt(LocalDateTime.now());
        String key = TASK_PREFIX + task.getTaskId();
        redisRepository.setExpire(key, task, TASK_EXPIRE_DAYS);
    }

    public FileTransferTask getTaskFromCache(String taskId) {
        String key = TASK_PREFIX + taskId;
        Object obj = redisRepository.get(key);
        if (obj instanceof FileTransferTask task) {
            return task;
        }
        return null;
    }

    public Integer getTransferredChunks(String taskId) {
        byte[] rawKey = (UPLOAD_BITMAP_PREFIX + taskId).getBytes(StandardCharsets.UTF_8);
        Long count = stringRedisTemplate.execute((RedisCallback<Long>) conn -> conn.stringCommands().bitCount(rawKey));
        return count != null ? count.intValue() : 0;
    }

    public Integer getDownloadedChunkCount(String taskId) {
        byte[] rawKey = (DOWNLOAD_BITMAP_PREFIX + taskId).getBytes(StandardCharsets.UTF_8);
        Long count = stringRedisTemplate.execute((RedisCallback<Long>) conn -> conn.stringCommands().bitCount(rawKey));
        return count != null ? count.intValue() : 0;
    }

    public void addTransferredChunk(String taskId, Integer chunkIndex, String etag) {
        String bitmapKey = UPLOAD_BITMAP_PREFIX + taskId;
        String etagKey = UPLOAD_ETAGS_PREFIX + taskId;
        stringRedisTemplate.opsForValue().setBit(bitmapKey, chunkIndex, true);
        stringRedisTemplate.opsForHash().put(etagKey, String.valueOf(chunkIndex), etag);
        stringRedisTemplate.expire(bitmapKey, TASK_EXPIRE_DAYS, TimeUnit.SECONDS);
        stringRedisTemplate.expire(etagKey, TASK_EXPIRE_DAYS, TimeUnit.SECONDS);
    }

    public Map<Integer, String> getTransferredChunkList(String taskId) {
        String key = UPLOAD_ETAGS_PREFIX + taskId;
        Map<Object, Object> entries = stringRedisTemplate.opsForHash().entries(key);
        if (entries.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<Integer, String> result = new TreeMap<>();
        for (Map.Entry<Object, Object> entry : entries.entrySet()) {
            try {
                Integer chunkIndex = Integer.parseInt(entry.getKey().toString());
                result.put(chunkIndex, entry.getValue().toString());
            } catch (NumberFormatException e) {
                log.error("解析分片索引失败: key={}", entry.getKey(), e);
            }
        }
        return result;
    }

    public Set<Integer> getUploadedChunkIndices(String taskId) {
        return readBitmapIndices(UPLOAD_BITMAP_PREFIX + taskId);
    }

    public Set<Integer> getDownloadedChunkIndices(String taskId) {
        return readBitmapIndices(DOWNLOAD_BITMAP_PREFIX + taskId);
    }

    private Set<Integer> readBitmapIndices(String bitmapKey) {
        byte[] rawKey = bitmapKey.getBytes(StandardCharsets.UTF_8);
        byte[] rawBytes = stringRedisTemplate.execute((RedisCallback<byte[]>) conn -> conn.stringCommands().get(rawKey));
        return extractSetBitIndices(rawBytes);
    }

    /**
     * Decodes all 1-bit offsets from a raw Redis bitmap byte array (big-endian bit ordering per byte).
     */
    public static Set<Integer> extractSetBitIndices(byte[] rawBytes) {
        if (rawBytes == null || rawBytes.length == 0) {
            return Collections.emptySet();
        }
        Set<Integer> indices = new LinkedHashSet<>();
        for (int byteIdx = 0; byteIdx < rawBytes.length; byteIdx++) {
            int b = rawBytes[byteIdx] & 0xFF;
            if (b == 0) {
                continue;
            }
            int baseOffset = byteIdx << 3;
            for (int bit = 0; bit < 8; bit++) {
                if ((b & (0x80 >>> bit)) != 0) {
                    indices.add(baseOffset + bit);
                }
            }
        }
        return indices;
    }

    public boolean isChunkTransferred(String taskId, Integer chunkIndex) {
        Boolean bit = stringRedisTemplate.opsForValue().getBit(UPLOAD_BITMAP_PREFIX + taskId, chunkIndex);
        return Boolean.TRUE.equals(bit);
    }

    public boolean isDownloadChunkTransferred(String taskId, Integer chunkIndex) {
        Boolean bit = stringRedisTemplate.opsForValue().getBit(DOWNLOAD_BITMAP_PREFIX + taskId, chunkIndex);
        return Boolean.TRUE.equals(bit);
    }

    public boolean isAllChunksTransferred(String taskId, Integer totalChunks) {
        return Objects.equals(getTransferredChunks(taskId), totalChunks);
    }

    public void recordTransferredBytes(String taskId, long bytes) {
        String key = BYTES_PREFIX + taskId;
        stringRedisTemplate.opsForValue().increment(key, bytes);
        stringRedisTemplate.expire(key, TASK_EXPIRE_DAYS, TimeUnit.SECONDS);
    }

    public long getTransferredBytes(String taskId) {
        String value = stringRedisTemplate.opsForValue().get(BYTES_PREFIX + taskId);
        if (value == null || value.isBlank()) {
            return 0L;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException ex) {
            return 0L;
        }
    }

    public void recordStartTime(String taskId) {
        String key = START_TIME_PREFIX + taskId;
        stringRedisTemplate.opsForValue().set(key, String.valueOf(System.currentTimeMillis()), TASK_EXPIRE_DAYS, TimeUnit.SECONDS);
    }

    public Long getStartTime(String taskId) {
        String value = stringRedisTemplate.opsForValue().get(START_TIME_PREFIX + taskId);
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException ex) {
            return null;
        }
    }

    public void updateTaskStatus(String taskId, TransferTaskStatus status) {
        FileTransferTask task = getTaskFromCache(taskId);
        if (task != null) {
            task.setStatus(status);
            task.setUpdatedAt(LocalDateTime.now());
            task.setUploadedChunks(getTransferredChunks(taskId));
            cacheTask(task);
        }
    }

    public void updateTaskCompleteTime(String taskId, LocalDateTime completeTime) {
        FileTransferTask task = getTaskFromCache(taskId);
        if (task != null) {
            task.setCompleteTime(completeTime);
            task.setStatus(TransferTaskStatus.completed);
            task.setUpdatedAt(LocalDateTime.now());
            task.setUploadedChunks(getTransferredChunks(taskId));
            cacheTask(task);
        }
    }

    public void cleanTask(String taskId) {
        redisRepository.del(TASK_PREFIX + taskId);
        stringRedisTemplate.delete(List.of(
                UPLOAD_BITMAP_PREFIX + taskId,
                UPLOAD_ETAGS_PREFIX + taskId,
                DOWNLOAD_BITMAP_PREFIX + taskId,
                BYTES_PREFIX + taskId,
                START_TIME_PREFIX + taskId
        ));
    }

    public void cleanTasks(List<String> taskIds) {
        if (taskIds != null) {
            taskIds.forEach(this::cleanTask);
        }
    }

    public void deleteDownloadBitmap(String taskId) {
        stringRedisTemplate.delete(DOWNLOAD_BITMAP_PREFIX + taskId);
    }

    public void extendTaskExpire(String taskId, long days) {
        long seconds = days * 24 * 60 * 60;
        redisRepository.expire(TASK_PREFIX + taskId, seconds);
        stringRedisTemplate.expire(UPLOAD_BITMAP_PREFIX + taskId, seconds, TimeUnit.SECONDS);
        stringRedisTemplate.expire(UPLOAD_ETAGS_PREFIX + taskId, seconds, TimeUnit.SECONDS);
        stringRedisTemplate.expire(DOWNLOAD_BITMAP_PREFIX + taskId, seconds, TimeUnit.SECONDS);
        stringRedisTemplate.expire(BYTES_PREFIX + taskId, seconds, TimeUnit.SECONDS);
        stringRedisTemplate.expire(START_TIME_PREFIX + taskId, seconds, TimeUnit.SECONDS);
    }

    public void cacheCompleteEvent(String taskId, Object completeData) {
        String key = "transfer:complete:" + taskId;
        redisRepository.setExpire(key, completeData, TASK_EXPIRE_DAYS);
    }

    public Object getAndRemoveCompleteEvent(String taskId) {
        String key = "transfer:complete:" + taskId;
        Object data = redisRepository.get(key);
        if (data != null) {
            redisRepository.del(key);
        }
        return data;
    }

    private static long toLong(Object val) {
        if (val instanceof Number n) {
            return n.longValue();
        }
        return Long.parseLong(val.toString());
    }
}
