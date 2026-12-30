package com.xddcodec.fs.file.pipeline.outbox;

import com.mybatisflex.annotation.Id;
import com.mybatisflex.annotation.KeyType;
import com.mybatisflex.annotation.Table;
import lombok.Data;

import java.io.Serial;
import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 本地事务发件箱实体（sys_outbox_event）。
 */
@Data
@Table("sys_outbox_event")
public class SysOutboxEvent implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    @Id(keyType = KeyType.Auto)
    private Long id;

    private String eventId;

    private String aggregateType;

    private String aggregateId;

    private String eventType;

    private String topic;

    private String payload;

    private String status;

    private Integer retryCount;

    private Integer maxRetries;

    private LocalDateTime nextRetryTime;

    private String lastError;

    private LocalDateTime createdAt;

    private LocalDateTime updatedAt;
}
