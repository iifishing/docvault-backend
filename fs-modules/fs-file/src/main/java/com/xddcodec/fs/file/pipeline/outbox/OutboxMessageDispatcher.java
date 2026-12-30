package com.xddcodec.fs.file.pipeline.outbox;

import java.util.Map;

/**
 * Outbox 消息投递抽象（默认实现为 Kafka 同步确认投递，便于单测注入故障与重试场景）。
 */
public interface OutboxMessageDispatcher {

    void dispatch(String topic, String partitionKey, String payload, Map<String, String> headers) throws Exception;
}
