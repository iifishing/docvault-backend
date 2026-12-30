package com.xddcodec.fs.file.pipeline.outbox;

import com.mybatisflex.annotation.Id;
import com.mybatisflex.annotation.KeyType;
import com.mybatisflex.annotation.Table;
import lombok.Data;

import java.io.Serial;
import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * Kafka 消费端幂等去重日志实体（sys_event_consume_log）。
 */
@Data
@Table("sys_event_consume_log")
public class SysEventConsumeLog implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    @Id(keyType = KeyType.None)
    private String eventId;

    @Id(keyType = KeyType.None)
    private String consumerGroup;

    private String status;

    private Integer retryCount;

    private String lastError;

    private LocalDateTime consumedAt;

    private LocalDateTime updatedAt;
}
