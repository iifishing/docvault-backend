package com.xddcodec.fs.file.share.cache;

import com.xddcodec.fs.file.domain.FileShare;

import java.time.LocalDateTime;
import java.util.List;

/**
 * Immutable cached snapshot of a public share entry stored in L1 (Caffeine) and L2 (Redis).
 * Supports negative caching ({@code exists = false}) to absorb cache penetration attacks
 * and carries a monotonic {@code version} for stale-write prevention.
 */
public record ShareCacheSnapshot(
        String id,
        boolean exists,
        String userId,
        String workspaceId,
        String shareName,
        String shareCode,
        LocalDateTime expireTime,
        String scope,
        Integer viewCount,
        Integer downloadCount,
        Integer maxViewCount,
        Integer maxDownloadCount,
        LocalDateTime createdAt,
        List<String> rootFileIds,
        long fileCount,
        long version,
        long localExpireAtEpochMs
) {

    public ShareCacheSnapshot {
        rootFileIds = rootFileIds != null ? List.copyOf(rootFileIds) : List.of();
    }

    public static ShareCacheSnapshot fromEntity(
            FileShare share,
            List<String> rootFileIds,
            long version,
            long localTtlMillis
    ) {
        List<String> safeIds = rootFileIds != null ? List.copyOf(rootFileIds) : List.of();
        return new ShareCacheSnapshot(
                share.getId(),
                true,
                share.getUserId(),
                share.getWorkspaceId(),
                share.getShareName(),
                share.getShareCode(),
                share.getExpireTime(),
                share.getScope(),
                share.getViewCount() != null ? share.getViewCount() : 0,
                share.getDownloadCount() != null ? share.getDownloadCount() : 0,
                share.getMaxViewCount(),
                share.getMaxDownloadCount(),
                share.getCreatedAt(),
                safeIds,
                safeIds.size(),
                version,
                System.currentTimeMillis() + Math.max(1_000L, localTtlMillis)
        );
    }

    public static ShareCacheSnapshot notFound(String shareId, long version, long negativeTtlMillis) {
        return new ShareCacheSnapshot(
                shareId,
                false,
                null,
                null,
                null,
                null,
                null,
                null,
                0,
                0,
                null,
                null,
                null,
                List.of(),
                0L,
                version,
                System.currentTimeMillis() + Math.max(1_000L, negativeTtlMillis)
        );
    }

    public ShareCacheSnapshot withLocalExpireAt(long expireAtEpochMs) {
        return new ShareCacheSnapshot(
                id, exists, userId, workspaceId, shareName, shareCode, expireTime, scope,
                viewCount, downloadCount, maxViewCount, maxDownloadCount, createdAt,
                rootFileIds, fileCount, version, expireAtEpochMs
        );
    }

    public boolean isLocalExpired(long nowMillis) {
        return localExpireAtEpochMs > 0 && nowMillis >= localExpireAtEpochMs;
    }

    public boolean isShareExpired() {
        return expireTime != null && LocalDateTime.now().isAfter(expireTime);
    }

    public FileShare toEntity() {
        FileShare share = new FileShare();
        share.setId(id);
        share.setUserId(userId);
        share.setWorkspaceId(workspaceId);
        share.setShareName(shareName);
        share.setShareCode(shareCode);
        share.setExpireTime(expireTime);
        share.setScope(scope);
        share.setViewCount(viewCount);
        share.setDownloadCount(downloadCount);
        share.setMaxViewCount(maxViewCount);
        share.setMaxDownloadCount(maxDownloadCount);
        share.setCreatedAt(createdAt);
        return share;
    }
}
