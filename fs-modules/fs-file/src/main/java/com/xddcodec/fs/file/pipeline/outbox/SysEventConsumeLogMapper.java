package com.xddcodec.fs.file.pipeline.outbox;

import com.mybatisflex.core.BaseMapper;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;

/**
 * Kafka 消费端幂等记录 Mapper。
 */
@Mapper
public interface SysEventConsumeLogMapper extends BaseMapper<SysEventConsumeLog> {

    @Insert("""
            INSERT IGNORE INTO sys_event_consume_log
            (event_id, consumer_group, status, retry_count, last_error, consumed_at, updated_at)
            VALUES (#{eventId}, #{consumerGroup}, 'PROCESSING', 0, NULL, #{now}, #{now})
            """)
    int tryAcquire(@Param("eventId") String eventId,
                   @Param("consumerGroup") String consumerGroup,
                   @Param("now") LocalDateTime now);

    @Select("""
            SELECT event_id, consumer_group, status, retry_count, last_error, consumed_at, updated_at
            FROM sys_event_consume_log
            WHERE event_id = #{eventId} AND consumer_group = #{consumerGroup}
            LIMIT 1
            """)
    SysEventConsumeLog selectByKey(@Param("eventId") String eventId,
                                   @Param("consumerGroup") String consumerGroup);

    @Update("""
            UPDATE sys_event_consume_log
            SET status = 'SUCCEEDED', last_error = NULL, updated_at = #{now}
            WHERE event_id = #{eventId} AND consumer_group = #{consumerGroup}
            """)
    int markSucceeded(@Param("eventId") String eventId,
                      @Param("consumerGroup") String consumerGroup,
                      @Param("now") LocalDateTime now);

    @Update("""
            UPDATE sys_event_consume_log
            SET status = #{status}, retry_count = #{retryCount}, last_error = #{lastError}, updated_at = #{now}
            WHERE event_id = #{eventId} AND consumer_group = #{consumerGroup}
            """)
    int updateFailure(@Param("eventId") String eventId,
                      @Param("consumerGroup") String consumerGroup,
                      @Param("status") String status,
                      @Param("retryCount") int retryCount,
                      @Param("lastError") String lastError,
                      @Param("now") LocalDateTime now);
}
