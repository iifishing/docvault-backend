package com.xddcodec.fs.file.pipeline.outbox;

/**
 * M4 文档与收集箱异步事件类型及载荷定义。
 */
public final class DocumentEventTypes {

    private DocumentEventTypes() {
    }

    public static final String AGGREGATE_FILE = "FILE";
    public static final String AGGREGATE_COLLECTION = "COLLECTION";

    public static final String FILE_UPLOADED = "FILE_UPLOADED";
    public static final String COLLECTION_FILE_UPLOADED = "COLLECTION_FILE_UPLOADED";
    public static final String FILE_METADATA_UPDATED = "FILE_METADATA_UPDATED";
    public static final String FILE_DELETED = "FILE_DELETED";
    public static final String FILE_PERMANENTLY_DELETED = "FILE_PERMANENTLY_DELETED";
    public static final String FILE_RESTORED = "FILE_RESTORED";
    public static final String COLLECTION_DEDUP_REQUESTED = "COLLECTION_DEDUP_REQUESTED";

    public static final String STATUS_PENDING = "PENDING";
    public static final String STATUS_SENT = "SENT";
    public static final String STATUS_DEAD = "DEAD";

    public record DocumentEventPayload(
            String eventId,
            String eventType,
            String workspaceId,
            String fileId,
            String fileName,
            String suffix,
            String contentMd5,
            String treePath,
            Boolean isDeleted,
            String collectionId,
            String submissionId,
            String submitterName,
            long occurredAtEpochMs
    ) {
    }
}
