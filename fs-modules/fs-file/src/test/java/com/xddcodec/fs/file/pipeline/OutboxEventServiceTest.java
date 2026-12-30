package com.xddcodec.fs.file.pipeline;

import com.xddcodec.fs.file.pipeline.outbox.DocVaultOutboxProperties;
import com.xddcodec.fs.file.pipeline.outbox.DocumentEventTypes;
import com.xddcodec.fs.file.pipeline.outbox.OutboxMessageDispatcher;
import com.xddcodec.fs.file.pipeline.outbox.OutboxRelayScheduler;
import com.xddcodec.fs.file.pipeline.outbox.SysOutboxEvent;
import com.xddcodec.fs.file.pipeline.outbox.SysOutboxEventMapper;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.ObjectProvider;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.when;

class OutboxEventServiceTest {

    @Test
    @SuppressWarnings("unchecked")
    void relayTransitionsPendingToSentOnSuccess() {
        SysOutboxEventMapper mapper = Mockito.mock(SysOutboxEventMapper.class);
        ObjectProvider emptyProvider = Mockito.mock(ObjectProvider.class);
        when(emptyProvider.getIfAvailable()).thenReturn(null);

        SysOutboxEvent event = buildPendingEvent("evt-1", 3);
        when(mapper.lockDuePendingEvents(any(), anyInt())).thenReturn(List.of(event));

        AtomicInteger dispatched = new AtomicInteger();
        OutboxMessageDispatcher dispatcher = (topic, key, payload, headers) -> dispatched.incrementAndGet();

        OutboxRelayScheduler scheduler = new OutboxRelayScheduler(
                mapper, dispatcher, new DocVaultOutboxProperties(), emptyProvider, emptyProvider
        );

        OutboxRelayScheduler.RelayBatchResult result = scheduler.relayDueEventsOnce();

        assertEquals(1, result.fetched());
        assertEquals(1, result.sent());
        assertEquals(0, result.dead());
        assertEquals(1, dispatched.get());
        assertEquals(DocumentEventTypes.STATUS_SENT, event.getStatus());
        assertNull(event.getLastError());
    }

    @Test
    @SuppressWarnings("unchecked")
    void relayAppliesExponentialBackoffAndMarksDeadAfterMaxRetries() {
        SysOutboxEventMapper mapper = Mockito.mock(SysOutboxEventMapper.class);
        ObjectProvider emptyProvider = Mockito.mock(ObjectProvider.class);
        when(emptyProvider.getIfAvailable()).thenReturn(null);

        SysOutboxEvent event = buildPendingEvent("evt-fail", 3);
        when(mapper.lockDuePendingEvents(any(), anyInt())).thenReturn(List.of(event));

        OutboxMessageDispatcher failingDispatcher = (topic, key, payload, headers) -> {
            throw new RuntimeException("Kafka broker unreachable");
        };
        OutboxRelayScheduler scheduler = new OutboxRelayScheduler(
                mapper, failingDispatcher, new DocVaultOutboxProperties(), emptyProvider, emptyProvider
        );

        LocalDateTime t0 = LocalDateTime.now();
        OutboxRelayScheduler.RelayBatchResult r1 = scheduler.relayDueEventsOnce();
        assertEquals(1, r1.retried());
        assertEquals(DocumentEventTypes.STATUS_PENDING, event.getStatus());
        assertEquals(1, event.getRetryCount());
        assertTrue(event.getNextRetryTime().isAfter(t0.plusSeconds(8)));

        OutboxRelayScheduler.RelayBatchResult r2 = scheduler.relayDueEventsOnce();
        assertEquals(1, r2.retried());
        assertEquals(2, event.getRetryCount());

        OutboxRelayScheduler.RelayBatchResult r3 = scheduler.relayDueEventsOnce();
        assertEquals(1, r3.dead());
        assertEquals(3, event.getRetryCount());
        assertEquals(DocumentEventTypes.STATUS_DEAD, event.getStatus());
        assertTrue(event.getLastError().contains("Kafka broker unreachable"));
    }

    private static SysOutboxEvent buildPendingEvent(String eventId, int maxRetries) {
        SysOutboxEvent e = new SysOutboxEvent();
        e.setId(1L);
        e.setEventId(eventId);
        e.setAggregateType(DocumentEventTypes.AGGREGATE_FILE);
        e.setAggregateId("file-123");
        e.setEventType(DocumentEventTypes.FILE_UPLOADED);
        e.setTopic("docvault.document.events");
        e.setPayload("{\"eventId\":\"" + eventId + "\"}");
        e.setStatus(DocumentEventTypes.STATUS_PENDING);
        e.setRetryCount(0);
        e.setMaxRetries(maxRetries);
        e.setNextRetryTime(LocalDateTime.now().minusSeconds(1));
        return e;
    }
}
