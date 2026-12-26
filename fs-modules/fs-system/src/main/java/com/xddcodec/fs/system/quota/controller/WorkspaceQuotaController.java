package com.xddcodec.fs.system.quota.controller;

import cn.dev33.satoken.annotation.SaCheckRole;
import com.mybatisflex.core.paginate.Page;
import com.xddcodec.fs.framework.common.context.WorkspaceContext;
import com.xddcodec.fs.framework.common.domain.Result;
import com.xddcodec.fs.system.quota.domain.WorkspaceQuotaLedger;
import com.xddcodec.fs.system.quota.dto.TokenQuotaCmd;
import com.xddcodec.fs.system.quota.dto.UpdateQuotaLimitsCmd;
import com.xddcodec.fs.system.quota.service.StreamingTokenQuotaGuard;
import com.xddcodec.fs.system.quota.service.WorkspaceQuotaService;
import com.xddcodec.fs.system.quota.vo.QuotaReconcileResultVO;
import com.xddcodec.fs.system.quota.vo.WorkspaceQuotaVO;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.UUID;

/**
 * 工作空间存储容量与 AI Token 双配额账务管理接口
 */
@Slf4j
@Validated
@RestController
@RequestMapping("/apis/workspace/quota")
@RequiredArgsConstructor
@Tag(name = "工作空间双配额账务中心")
public class WorkspaceQuotaController {

    private final WorkspaceQuotaService workspaceQuotaService;

    @Operation(summary = "查询当前工作空间实时双配额视图")
    @GetMapping
    public Result<WorkspaceQuotaVO> getCurrentQuota() {
        String wsId = WorkspaceContext.getWorkspaceId();
        return Result.ok(workspaceQuotaService.getWorkspaceQuota(wsId));
    }

    @Operation(summary = "分页查询双配额 TCC 审计流水")
    @GetMapping("/ledger")
    public Result<Page<WorkspaceQuotaLedger>> pageLedgers(
            @RequestParam(required = false) String quotaType,
            @RequestParam(required = false) String stage,
            @RequestParam(defaultValue = "1") int pageNum,
            @RequestParam(defaultValue = "20") int pageSize
    ) {
        String wsId = WorkspaceContext.getWorkspaceId();
        return Result.ok(workspaceQuotaService.pageLedgers(wsId, quotaType, stage, pageNum, pageSize));
    }

    @Operation(summary = "管理员调整工作空间双配额上限")
    @PutMapping("/limits")
    @SaCheckRole("admin")
    public Result<WorkspaceQuotaVO> updateLimits(@Valid @RequestBody UpdateQuotaLimitsCmd cmd) {
        String wsId = WorkspaceContext.getWorkspaceId();
        return Result.ok(workspaceQuotaService.updateLimits(wsId, cmd));
    }

    @Operation(summary = "管理员手工触发超时冻结回收与账实平账")
    @PostMapping("/reconcile")
    @SaCheckRole("admin")
    public Result<QuotaReconcileResultVO> reconcile() {
        return Result.ok(workspaceQuotaService.reconcileExpiredAndDrift());
    }

    @Operation(summary = "AI Token TCC Try 预占冻结")
    @PostMapping("/token/reserve")
    public Result<WorkspaceQuotaVO> reserveToken(@Valid @RequestBody TokenQuotaCmd cmd) {
        String wsId = WorkspaceContext.getWorkspaceId();
        long amount = cmd.getAmount() != null ? cmd.getAmount() : 0L;
        workspaceQuotaService.tryReserveToken(wsId, cmd.getBizId(), amount, cmd.getRemark());
        return Result.ok(workspaceQuotaService.getWorkspaceQuota(wsId));
    }

    @Operation(summary = "AI Token TCC Confirm 实扣并退差额")
    @PostMapping("/token/confirm")
    public Result<WorkspaceQuotaVO> confirmToken(@Valid @RequestBody TokenQuotaCmd cmd) {
        String wsId = WorkspaceContext.getWorkspaceId();
        long actual = cmd.getAmount() != null ? cmd.getAmount() : 0L;
        workspaceQuotaService.confirmToken(wsId, cmd.getBizId(), actual, cmd.getRemark());
        return Result.ok(workspaceQuotaService.getWorkspaceQuota(wsId));
    }

    @Operation(summary = "AI Token TCC Cancel 取消并释放冻结")
    @PostMapping("/token/cancel")
    public Result<WorkspaceQuotaVO> cancelToken(@Valid @RequestBody TokenQuotaCmd cmd) {
        String wsId = WorkspaceContext.getWorkspaceId();
        workspaceQuotaService.cancelToken(wsId, cmd.getBizId(), cmd.getRemark());
        return Result.ok(workspaceQuotaService.getWorkspaceQuota(wsId));
    }

    @Operation(summary = "流式 AI Token TCC 断流退差实时演示端点（SSE）")
    @GetMapping(value = "/token/stream-demo", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamTokenDemo(
            @RequestParam(defaultValue = "1000") long estimatedTokens,
            @RequestParam(defaultValue = "10") int totalChunks,
            @RequestParam(defaultValue = "100") long tokensPerChunk,
            @RequestParam(defaultValue = "60") long intervalMs
    ) {
        String wsId = WorkspaceContext.getWorkspaceId();
        String bizId = "sse-demo-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        StreamingTokenQuotaGuard guard = StreamingTokenQuotaGuard.open(
                workspaceQuotaService,
                wsId,
                bizId,
                estimatedTokens,
                "SSE流式Token演示"
        );

        SseEmitter emitter = new SseEmitter(60_000L);
        emitter.onTimeout(() -> guard.settleOnAbort("sse_timeout"));
        emitter.onError(guard::settleOnError);
        emitter.onCompletion(() -> guard.settleOnComplete("sse_completion"));

        Thread.ofVirtual().name("quota-sse-", 0).start(() -> {
            try {
                for (int i = 1; i <= totalChunks; i++) {
                    emitter.send(SseEmitter.event()
                            .name("token")
                            .data("{\"chunk\":" + i + ",\"tokens\":" + tokensPerChunk + "}"));
                    guard.addConsumedTokens(tokensPerChunk);
                    if (intervalMs > 0) {
                        Thread.sleep(intervalMs);
                    }
                }
                guard.settleOnComplete("all_chunks_sent");
                emitter.complete();
            } catch (Exception ex) {
                log.debug("[TokenStreamDemo] Stream aborted at consumedTokens={}: {}",
                        guard.getConsumedTokens(), ex.getMessage());
                guard.settleOnAbort("client_disconnect");
                try {
                    emitter.completeWithError(ex);
                } catch (Exception ignored) {
                }
            }
        });
        return emitter;
    }
}
