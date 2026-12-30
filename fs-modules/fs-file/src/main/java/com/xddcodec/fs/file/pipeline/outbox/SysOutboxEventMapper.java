package com.xddcodec.fs.file.pipeline.outbox;

import com.mybatisflex.core.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 本地事务发件箱 Mapper。
 */
@Mapper
public interface SysOutboxEventMapper extends BaseMapper<SysOutboxEvent> {

    /**
     * 使用 MySQL 8 FOR UPDATE SKIP LOCKED 抢占待投递事件，避免多实例并发重复投递。
     */
    @Select("""
            SELECT id, event_id, aggregate_type, aggregate_id, event_type, topic, payload,
                   status, retry_count, max_retries, next_retry_time, last_error, created_at, updated_at
            FROM sys_outbox_event
            WHERE status = 'PENDING'
              AND next_retry_time <= #{now}
            ORDER BY id ASC
            LIMIT #{limit}
            FOR UPDATE SKIP LOCKED
            """)
    List<SysOutboxEvent> lockDuePendingEvents(@Param("now") LocalDateTime now, @Param("limit") int limit);

    @Select("SELECT COUNT(1) FROM sys_outbox_event WHERE status = #{status}")
    long countByStatus(@Param("status") String status);

    @Select("""
            SELECT id, event_id, aggregate_type, aggregate_id, event_type, topic, payload,
                   status, retry_count, max_retries, next_retry_time, last_error, created_at, updated_at
            FROM sys_outbox_event
            WHERE status = 'DEAD'
            ORDER BY updated_at DESC
            LIMIT #{limit}
            """)
    List<SysOutboxEvent> selectRecentDeadEvents(@Param("limit") int limit);

    @Select("""
            SELECT id, event_id, aggregate_type, aggregate_id, event_type, topic, payload,
                   status, retry_count, max_retries, next_retry_time, last_error, created_at, updated_at
            FROM sys_outbox_event
            WHERE event_id = #{eventId}
            LIMIT 1
            """)
    SysOutboxEvent selectByEventId(@Param("eventId") String eventId);
}
