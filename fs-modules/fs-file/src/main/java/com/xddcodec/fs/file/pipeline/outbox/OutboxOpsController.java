package com.xddcodec.fs.file.pipeline.outbox;

import cn.dev33.satoken.annotation.SaCheckPermission;
import com.xddcodec.fs.framework.common.domain.Result;
import com.xddcodec.fs.framework.common.exception.BusinessException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Transactional Outbox 发件箱观测与死信重放运维接口。
 */
@RestController
@RequiredArgsConstructor
@RequestMapping("/apis/ops/outbox")
@Tag(name = "Outbox发件箱运维", description = "事务发件箱状态监控与死信事件重放")
public class OutboxOpsController {

    private final OutboxEventService outboxEventService;
    private final OutboxRelayScheduler outboxRelayScheduler;

    @GetMapping("/summary")
    @Operation(summary = "查询 Outbox 发件箱各状态计数、死信明细与管线治理配置")
    public Result<OutboxEventService.OutboxSummaryVO> getSummary() {
        return Result.ok(outboxEventService.getSummary());
    }

    @PostMapping("/{eventId}/retry")
    @SaCheckPermission("file:write")
    @Operation(summary = "重置指定死信事件为 PENDING 并立即触发投递")
    public Result<Boolean> retryEvent(@PathVariable String eventId) {
        boolean retried = outboxEventService.retryDeadEvent(eventId);
        if (!retried) {
            throw new BusinessException(404, "未找到指定的 Outbox 事件: " + eventId);
        }
        return Result.ok(true);
    }

    @PostMapping("/relay-now")
    @SaCheckPermission("file:write")
    @Operation(summary = "手动触发一次 Outbox 中继投递")
    public Result<OutboxRelayScheduler.RelayBatchResult> relayNow() {
        return Result.ok(outboxRelayScheduler.relayDueEventsOnce());
    }
}
