package com.xddcodec.fs.file.rag.controller;

import cn.dev33.satoken.annotation.SaCheckPermission;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagCacheStatsVO;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagChatRequest;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagSearchRequest;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagSearchResponse;
import com.xddcodec.fs.file.rag.service.RagSearchAndQaService;
import com.xddcodec.fs.framework.common.domain.Result;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * M5 权限下推混合检索、版本感知语义缓存与流式页码溯源问答接口。
 */
@RestController
@RequiredArgsConstructor
@RequestMapping("/apis/rag")
@Tag(name = "智能检索与知识库问答", description = "M5 ES 权限下推混合 RAG、版本语义缓存与流式溯源问答")
public class RagController {

    private final RagSearchAndQaService ragSearchAndQaService;

    @PostMapping("/search")
    @SaCheckPermission("file:read")
    @Operation(summary = "权限下推混合检索", description = "支持 HYBRID / VECTOR_ONLY / BM25_ONLY、目录前缀下推、RRF 重排、父块回填与 search_after 游标分页")
    public Result<RagSearchResponse> search(@RequestBody RagSearchRequest request) {
        return Result.ok(ragSearchAndQaService.search(request));
    }

    @PostMapping(value = "/chat/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    @SaCheckPermission("file:read")
    @Operation(summary = "流式溯源知识库问答", description = "支持多轮指代改写、版本感知语义缓存毫秒级命中、M2 流式 Token 配额护栏与 [文件名 P.页码] 引用角标")
    public SseEmitter streamChat(@RequestBody RagChatRequest request) {
        return ragSearchAndQaService.streamChat(request);
    }

    @DeleteMapping("/sessions/{sessionId}")
    @SaCheckPermission("file:read")
    @Operation(summary = "清空多轮会话上下文")
    public Result<Void> clearSession(@PathVariable String sessionId) {
        ragSearchAndQaService.clearSession(sessionId);
        return Result.ok();
    }

    @GetMapping("/cache/stats")
    @SaCheckPermission("file:read")
    @Operation(summary = "查询当前空间语义缓存与 RAG 治理状态")
    public Result<RagCacheStatsVO> cacheStats() {
        return Result.ok(ragSearchAndQaService.getCacheStats());
    }
}
