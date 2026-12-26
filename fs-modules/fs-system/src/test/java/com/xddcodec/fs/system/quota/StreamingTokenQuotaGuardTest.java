package com.xddcodec.fs.system.quota;

import com.xddcodec.fs.system.quota.service.StreamingTokenQuotaGuard;
import com.xddcodec.fs.system.quota.service.WorkspaceQuotaService;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class StreamingTokenQuotaGuardTest {

    @Test
    void settleOnAbortAfterPartialTokensShouldConfirmActualOnceAndIgnoreSubsequentCallbacks() {
        WorkspaceQuotaService quotaService = mock(WorkspaceQuotaService.class);
        StreamingTokenQuotaGuard guard = StreamingTokenQuotaGuard.open(
                quotaService, "ws-1", "req-partial", 1000L, "rag-chat");

        verify(quotaService, times(1)).tryReserveToken("ws-1", "req-partial", 1000L, "rag-chat");

        guard.addConsumedTokens(120L);
        guard.addConsumedTokens(180L);
        assertEquals(300L, guard.getConsumedTokens());

        guard.settleOnAbort("client_disconnect");
        // 后续框架可能仍会回调 onCompletion / onError，必须全部幂等忽略
        guard.settleOnComplete("late_complete");
        guard.settleOnError(new RuntimeException("late_err"));

        assertTrue(guard.isSettled());
        verify(quotaService, times(1)).confirmToken(eq("ws-1"), eq("req-partial"), eq(300L), anyString());
        verify(quotaService, never()).cancelToken(anyString(), anyString(), anyString());
    }

    @Test
    void settleOnErrorWithZeroTokensShouldFullCancelOnce() {
        WorkspaceQuotaService quotaService = mock(WorkspaceQuotaService.class);
        StreamingTokenQuotaGuard guard = StreamingTokenQuotaGuard.open(
                quotaService, "ws-1", "req-zero", 2000L, "rag-chat");

        guard.settleOnError(new RuntimeException("LLM 503"));
        guard.settleOnAbort("duplicate_abort");

        assertTrue(guard.isSettled());
        verify(quotaService, times(1)).cancelToken(eq("ws-1"), eq("req-zero"), anyString());
        verify(quotaService, never()).confirmToken(anyString(), anyString(), anyLong(), anyString());
    }
}
