package com.xddcodec.fs.file.rag.service;

import cn.dev33.satoken.stp.StpUtil;
import com.xddcodec.fs.file.domain.FileInfo;
import com.xddcodec.fs.file.pipeline.ai.TextEmbeddingService;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.AclFilter;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.Bm25SearchPage;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.EsChildHit;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.EsParentChunk;
import com.xddcodec.fs.file.rag.domain.RagDtos.ConversationTurn;
import com.xddcodec.fs.file.rag.domain.RagDtos.QueryPlan;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagCacheStatsVO;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagChatDoneEvent;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagChatMetaEvent;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagChatRequest;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagCitationVO;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagHitVO;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagSearchRequest;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagSearchResponse;
import com.xddcodec.fs.file.rag.domain.RagDtos.SearchMode;
import com.xddcodec.fs.file.rag.service.HybridReranker.RankedCandidate;
import com.xddcodec.fs.file.rag.service.HybridReranker.SubQueryRecall;
import com.xddcodec.fs.file.rag.service.VersionAwareSemanticCacheService.LookupResult;
import com.xddcodec.fs.file.rag.service.VersionAwareSemanticCacheService.MetricsSnapshot;
import com.xddcodec.fs.file.service.FileInfoService;
import com.xddcodec.fs.file.util.FileTreePathHelper;
import com.xddcodec.fs.framework.common.context.WorkspaceContext;
import com.xddcodec.fs.framework.common.exception.BusinessException;
import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;
import com.xddcodec.fs.system.quota.service.StreamingTokenQuotaGuard;
import com.xddcodec.fs.system.quota.service.WorkspaceQuotaService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * M5 核心编排服务：多空间行级 ACL 权限下推混合检索、版本感知语义缓存、M2 流式 Token 配额闭环与页码溯源问答。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RagSearchAndQaService {

    private static final long SSE_TIMEOUT_MS = 120_000L;

    private final ElasticsearchRestGateway esGateway;
    private final TextEmbeddingService embeddingService;
    private final FileInfoService fileInfoService;
    private final RagSessionMemoryService sessionMemoryService;
    private final RagQueryPlanner queryPlanner;
    private final HybridReranker hybridReranker;
    private final VersionAwareSemanticCacheService semanticCacheService;
    private final DualModeRagAnswerGenerator answerGenerator;
    private final ObjectProvider<WorkspaceQuotaService> quotaServiceProvider;
    private final ObjectProvider<DocVaultDynamicConfigManager> dynamicConfigManagerProvider;

    private final ExecutorService ragVirtualExecutor = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual()
                    .name("docvault-rag-", 0)
                    .inheritInheritableThreadLocals(false)
                    .factory()
    );

    /**
     * 执行多空间行级 ACL 下推混合检索（支持 HYBRID / VECTOR_ONLY / BM25_ONLY 与 search_after 游标分页）。
     */
    public RagSearchResponse search(RagSearchRequest request) {
        String workspaceId = requireWorkspaceId();
        String userId = safeLoginUserId();
        return executeSearch(workspaceId, userId, request);
    }

    public RagSearchResponse executeSearch(String workspaceId, String userId, RagSearchRequest request) {
        long startNs = System.nanoTime();
        if (request == null || request.query() == null || request.query().isBlank()) {
            throw new BusinessException(400, "检索问题不能为空");
        }

        DocVaultGovernanceProperties.RagGovernance gov = resolveGovernance();
        SearchMode requestedMode = SearchMode.parse(request.mode());
        boolean degraded = gov.llmDegradeToKeywordOnly();
        SearchMode effectiveMode = degraded ? SearchMode.BM25_ONLY : requestedMode;

        List<String> allowedPrefixes = resolveAuthorizedTreePrefixes(workspaceId, request.dirId(), request.dirIds());
        AclFilter aclFilter = new AclFilter(workspaceId, allowedPrefixes, request.suffixes());

        int topK = request.topK() != null && request.topK() > 0
                ? Math.min(request.topK(), 50)
                : gov.topK();

        boolean rewriteEnabled = request.rewriteEnabled() != null
                ? request.rewriteEnabled()
                : gov.queryRewriteEnabled();
        // 纯向量/纯BM25基准模式且未显式开启 rewrite 时，避免单路基准被拆解混淆
        if (request.rewriteEnabled() == null && effectiveMode != SearchMode.HYBRID) {
            rewriteEnabled = false;
        }

        List<ConversationTurn> history = (request.sessionId() != null && !request.sessionId().isBlank())
                ? sessionMemoryService.getHistory(workspaceId, userId, request.sessionId())
                : List.of();
        QueryPlan plan = queryPlanner.plan(request.query(), history, rewriteEnabled, degraded, gov.maxSubQueries());

        // 若携带 search_after 游标或处于纯 BM25 模式，直接走稳定游标分页通道
        if (effectiveMode == SearchMode.BM25_ONLY) {
            Bm25SearchPage page = esGateway.searchChildByBm25(plan.standaloneQuery(), aclFilter, topK, request.searchAfter());
            List<RankedCandidate> ranked = new ArrayList<>(page.hits().size());
            for (EsChildHit hit : page.hits()) {
                ranked.add(new RankedCandidate(hit, hit.score(), 0.0d, hit.score(), hit.score()));
            }
            Map<String, EsParentChunk> parents = fetchParents(workspaceId, ranked);
            List<RagHitVO> hits = hybridReranker.assembleWithParents(ranked, parents);
            long tookMs = (System.nanoTime() - startNs) / 1_000_000L;
            return new RagSearchResponse(
                    plan.originalQuery(),
                    plan.standaloneQuery(),
                    plan.subQueries(),
                    effectiveMode.name(),
                    degraded,
                    tookMs,
                    hits.size(),
                    page.nextSearchAfter(),
                    hits
            );
        }

        int candidateK = Math.max(topK * gov.candidateMultiplier(), 20);
        int numCandidates = Math.max(candidateK * 4, 100);
        List<String> subQueries = plan.subQueries().isEmpty() ? List.of(plan.standaloneQuery()) : plan.subQueries();

        ClassLoader appClassLoader = Thread.currentThread().getContextClassLoader();
        List<CompletableFuture<SubQueryRecall>> futures = subQueries.stream()
                .map(subQ -> CompletableFuture.supplyAsync(() -> {
                    Thread current = Thread.currentThread();
                    ClassLoader prev = current.getContextClassLoader();
                    current.setContextClassLoader(appClassLoader);
                    try {
                        List<EsChildHit> bm25Hits = List.of();
                        List<EsChildHit> knnHits = List.of();
                        if (effectiveMode == SearchMode.HYBRID) {
                            bm25Hits = esGateway.searchChildByBm25(subQ, aclFilter, candidateK, null).hits();
                        }
                        float[] vec = embeddingService.embed(subQ);
                        knnHits = esGateway.searchChildByKnn(vec, aclFilter, candidateK, numCandidates);
                        return new SubQueryRecall(subQ, bm25Hits, knnHits);
                    } finally {
                        current.setContextClassLoader(prev);
                    }
                }, ragVirtualExecutor))
                .toList();

        List<SubQueryRecall> recalls = futures.stream().map(CompletableFuture::join).toList();

        boolean rerankEnabled = (effectiveMode == SearchMode.HYBRID);
        double bm25W = effectiveMode == SearchMode.VECTOR_ONLY ? 0.0d : gov.bm25Weight();
        double vecW = gov.vectorWeight();
        List<RankedCandidate> ranked = hybridReranker.fuseAndRerank(
                plan.standaloneQuery(),
                recalls,
                bm25W,
                vecW,
                gov.rrfK(),
                topK,
                rerankEnabled
        );

        Map<String, EsParentChunk> parents = fetchParents(workspaceId, ranked);
        List<RagHitVO> hits = hybridReranker.assembleWithParents(ranked, parents);
        long tookMs = (System.nanoTime() - startNs) / 1_000_000L;

        return new RagSearchResponse(
                plan.originalQuery(),
                plan.standaloneQuery(),
                subQueries,
                effectiveMode.name(),
                degraded,
                tookMs,
                hits.size(),
                null,
                hits
        );
    }

    /**
     * 流式溯源知识库问答（SSE）：串联多轮改写 -> 版本感知语义缓存短路 -> M2 StreamingTokenQuotaGuard -> 混合检索 -> 流式带 [文件名 P.页码] 输出。
     */
    public SseEmitter streamChat(RagChatRequest request) {
        if (request == null || request.query() == null || request.query().isBlank()) {
            throw new BusinessException(400, "提问内容不能为空");
        }
        String workspaceId = requireWorkspaceId();
        String userId = safeLoginUserId();
        // 在请求线程同步完成目录 ACL 归属校验，非法目录直接返回 400/404/403，不进入异步流
        List<String> allowedPrefixes = resolveAuthorizedTreePrefixes(workspaceId, request.dirId(), request.dirIds());
        String sessionId = (request.sessionId() == null || request.sessionId().isBlank())
                ? UUID.randomUUID().toString().replace("-", "")
                : request.sessionId().trim();

        SseEmitter emitter = new SseEmitter(SSE_TIMEOUT_MS);
        AtomicBoolean clientDisconnected = new AtomicBoolean(false);
        emitter.onTimeout(() -> clientDisconnected.set(true));
        emitter.onError(err -> clientDisconnected.set(true));

        ClassLoader appClassLoader = Thread.currentThread().getContextClassLoader();
        ragVirtualExecutor.submit(() -> {
            Thread current = Thread.currentThread();
            ClassLoader prev = current.getContextClassLoader();
            current.setContextClassLoader(appClassLoader);
            try {
                runStreamingChatFlow(
                        workspaceId,
                        userId,
                        sessionId,
                        request,
                        allowedPrefixes,
                        emitter,
                        clientDisconnected
                );
            } catch (BusinessException bizEx) {
                log.warn("[RagChat] Business error ws={}, code={}, msg={}", workspaceId, bizEx.getCode(), bizEx.getMessage());
                sendEventSafe(emitter, "error", Map.of("code", bizEx.getCode(), "message", bizEx.getMessage()), clientDisconnected);
                completeSafe(emitter);
            } catch (Exception ex) {
                log.error("[RagChat] Unexpected streaming failure ws={}", workspaceId, ex);
                sendEventSafe(emitter, "error", Map.of("code", 500, "message", "知识库问答执行失败: " + ex.getMessage()), clientDisconnected);
                completeSafe(emitter);
            } finally {
                current.setContextClassLoader(prev);
            }
        });
        return emitter;
    }

    private void runStreamingChatFlow(
            String workspaceId,
            String userId,
            String sessionId,
            RagChatRequest request,
            List<String> allowedPrefixes,
            SseEmitter emitter,
            AtomicBoolean clientDisconnected
    ) {
        long startNs = System.nanoTime();
        DocVaultGovernanceProperties.RagGovernance gov = resolveGovernance();
        boolean degraded = gov.llmDegradeToKeywordOnly();
        boolean allowCache = gov.semanticCacheEnabled() && !Boolean.FALSE.equals(request.useSemanticCache());

        List<ConversationTurn> history = sessionMemoryService.getHistory(workspaceId, userId, sessionId);
        QueryPlan plan = queryPlanner.plan(request.query(), history, gov.queryRewriteEnabled(), degraded, gov.maxSubQueries());

        String scopeHash = semanticCacheService.computeScopeHash(workspaceId, allowedPrefixes, request.suffixes());
        float[] queryVec = embeddingService.embed(plan.standaloneQuery());

        // 1. 优先探测版本感知语义缓存（命中时零 ES 查询、零 LLM 调用、零 Token 扣费！）
        if (allowCache) {
            LookupResult cached = semanticCacheService.lookup(workspaceId, scopeHash, queryVec, gov.semanticCacheThreshold());
            if (cached.hit() && cached.entry() != null) {
                long ttftMs = Math.max(1L, (System.nanoTime() - startNs) / 1_000_000L);
                List<RagCitationVO> citations = cached.entry().citations() != null ? cached.entry().citations() : List.of();
                RagChatMetaEvent meta = new RagChatMetaEvent(
                        sessionId,
                        plan.originalQuery(),
                        plan.standaloneQuery(),
                        plan.subQueries(),
                        "SEMANTIC_CACHE",
                        true,
                        round4(cached.similarity()),
                        degraded,
                        ttftMs,
                        citations
                );
                if (!sendEventSafe(emitter, "meta", meta, clientDisconnected)) {
                    completeSafe(emitter);
                    return;
                }
                String cachedAnswer = cached.entry().answer();
                int step = 32;
                for (int i = 0; i < cachedAnswer.length(); i += step) {
                    String piece = cachedAnswer.substring(i, Math.min(cachedAnswer.length(), i + step));
                    if (!sendEventSafe(emitter, "delta", Map.of("text", piece), clientDisconnected)) {
                        completeSafe(emitter);
                        return;
                    }
                }
                long totalMs = Math.max(ttftMs, (System.nanoTime() - startNs) / 1_000_000L);
                sendEventSafe(emitter, "done", new RagChatDoneEvent(
                        sessionId, true, degraded, 0L, ttftMs, totalMs, citations.size()
                ), clientDisconnected);
                List<String> citedNames = citations.stream().map(RagCitationVO::fileName).distinct().toList();
                sessionMemoryService.appendTurnPair(workspaceId, userId, sessionId,
                        plan.originalQuery(), plan.standaloneQuery(), cachedAnswer, citedNames);
                completeSafe(emitter);
                return;
            }
        }

        // 2. 缓存未命中 -> 执行行级 ACL 混合检索与父块回填
        RagSearchResponse searchResp = executeSearch(
                workspaceId,
                userId,
                new RagSearchRequest(
                        plan.standaloneQuery(),
                        request.mode(),
                        request.dirId(),
                        request.dirIds(),
                        request.suffixes(),
                        request.topK(),
                        null,
                        false, // 已完成多轮规划，避免重复改写
                        null
                )
        );
        // 若规划器拆解了多个对比子查询，重用 plan 的 subQueries 走完整混合检索
        if (plan.decomposed() && !degraded && SearchMode.parse(request.mode()) == SearchMode.HYBRID) {
            searchResp = executeSearch(
                    workspaceId,
                    userId,
                    new RagSearchRequest(
                            plan.standaloneQuery(),
                            SearchMode.HYBRID.name(),
                            request.dirId(),
                            request.dirIds(),
                            request.suffixes(),
                            request.topK(),
                            null,
                            true,
                            null
                    )
            );
        }

        List<RagHitVO> hits = searchResp.hits();
        List<RagCitationVO> citations = buildCitations(hits);

        // 3. 开启 M2 流式 Token 配额 TCC 预占护栏
        WorkspaceQuotaService quotaService = quotaServiceProvider.getIfAvailable();
        StreamingTokenQuotaGuard guard = null;
        if (quotaService != null) {
            long budget = answerGenerator.estimateInitialBudgetTokens(plan.standaloneQuery(), hits);
            String bizId = "rag:" + sessionId + ":" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
            guard = StreamingTokenQuotaGuard.open(
                    quotaService,
                    workspaceId,
                    bizId,
                    budget,
                    "RAG流式问答(" + truncate(plan.originalQuery(), 28) + ")"
            );
            StreamingTokenQuotaGuard finalGuard = guard;
            emitter.onTimeout(() -> {
                clientDisconnected.set(true);
                finalGuard.settleOnAbort("sse_timeout");
            });
            emitter.onError(err -> {
                clientDisconnected.set(true);
                finalGuard.settleOnError(err);
            });
        }

        long ttftMs = Math.max(1L, (System.nanoTime() - startNs) / 1_000_000L);
        RagChatMetaEvent meta = new RagChatMetaEvent(
                sessionId,
                plan.originalQuery(),
                plan.standaloneQuery(),
                plan.subQueries(),
                searchResp.mode(),
                false,
                0.0d,
                degraded,
                ttftMs,
                citations
        );
        if (!sendEventSafe(emitter, "meta", meta, clientDisconnected)) {
            if (guard != null) {
                guard.settleOnAbort("client_closed_before_delta");
            }
            completeSafe(emitter);
            return;
        }

        // 4. 流式生成带 [文件名 P.页码] 引用角标的回答并累加实际消耗 Token
        StreamingTokenQuotaGuard activeGuard = guard;
        try {
            String fullAnswer = answerGenerator.streamAnswer(
                    plan.originalQuery(),
                    plan.standaloneQuery(),
                    history,
                    hits,
                    citations,
                    degraded,
                    (deltaText, deltaTokens) -> {
                        if (clientDisconnected.get()) {
                            return false;
                        }
                        if (activeGuard != null && deltaTokens > 0L) {
                            activeGuard.addConsumedTokens(deltaTokens);
                        }
                        return sendEventSafe(emitter, "delta", Map.of("text", deltaText), clientDisconnected);
                    }
            );

            if (clientDisconnected.get()) {
                if (activeGuard != null) {
                    activeGuard.settleOnAbort("client_disconnected_mid_stream");
                }
                completeSafe(emitter);
                return;
            }

            if (activeGuard != null) {
                activeGuard.settleOnComplete("rag_stream_ok");
            }
            long consumed = activeGuard != null ? activeGuard.getConsumedTokens() : DualModeRagAnswerGenerator.estimateTokens(fullAnswer);

            // 5. 写入版本感知语义缓存（建立 file_id 反向索引）与多轮会话记忆
            if (allowCache && !citations.isEmpty() && fullAnswer != null && !fullAnswer.isBlank()) {
                semanticCacheService.put(
                        workspaceId,
                        scopeHash,
                        plan.standaloneQuery(),
                        queryVec,
                        fullAnswer,
                        citations,
                        gov.semanticCacheTtlSeconds()
                );
            }
            List<String> citedNames = citations.stream().map(RagCitationVO::fileName).distinct().toList();
            sessionMemoryService.appendTurnPair(workspaceId, userId, sessionId,
                    plan.originalQuery(), plan.standaloneQuery(), fullAnswer, citedNames);

            long totalMs = Math.max(ttftMs, (System.nanoTime() - startNs) / 1_000_000L);
            sendEventSafe(emitter, "done", new RagChatDoneEvent(
                    sessionId, false, degraded, consumed, ttftMs, totalMs, citations.size()
            ), clientDisconnected);
            completeSafe(emitter);
        } catch (Exception ex) {
            if (activeGuard != null) {
                activeGuard.settleOnError(ex);
            }
            throw ex;
        }
    }

    public void clearSession(String sessionId) {
        sessionMemoryService.clearSession(requireWorkspaceId(), safeLoginUserId(), sessionId);
    }

    public RagCacheStatsVO getCacheStats() {
        String workspaceId = requireWorkspaceId();
        DocVaultGovernanceProperties.RagGovernance gov = resolveGovernance();
        MetricsSnapshot snap = semanticCacheService.getMetrics(workspaceId);
        long total = snap.hits() + snap.misses();
        double hitRate = total == 0L ? 0.0d : round4((double) snap.hits() / total);
        return new RagCacheStatsVO(
                workspaceId,
                snap.hits(),
                snap.misses(),
                snap.invalidations(),
                hitRate,
                gov.semanticCacheEnabled(),
                gov.semanticCacheThreshold(),
                gov.llmDegradeToKeywordOnly(),
                gov.bm25Weight(),
                gov.vectorWeight(),
                gov.rrfK(),
                gov.topK()
        );
    }

    private List<String> resolveAuthorizedTreePrefixes(String workspaceId, String dirId, List<String> dirIds) {
        Set<String> ids = new LinkedHashSet<>();
        if (dirId != null && !dirId.isBlank()) {
            ids.add(dirId.trim());
        }
        if (dirIds != null) {
            for (String id : dirIds) {
                if (id != null && !id.isBlank()) {
                    ids.add(id.trim());
                }
            }
        }
        if (ids.isEmpty()) {
            return List.of();
        }
        List<String> prefixes = new ArrayList<>(ids.size());
        String prevWs = WorkspaceContext.getWorkspaceId();
        try {
            WorkspaceContext.setWorkspaceId(workspaceId);
            for (String id : ids) {
                FileInfo dir = fileInfoService.getAuthorizedFile(id);
                if (!Boolean.TRUE.equals(dir.getIsDir())) {
                    throw new BusinessException(400, "指定范围不是合法目录: " + id);
                }
                if (!FileTreePathHelper.isUninitialized(dir.getTreePath())) {
                    prefixes.add(FileTreePathHelper.normalizePrefix(dir.getTreePath()));
                }
            }
        } finally {
            if (prevWs == null) {
                WorkspaceContext.clear();
            } else {
                WorkspaceContext.setWorkspaceId(prevWs);
            }
        }
        return prefixes;
    }

    private Map<String, EsParentChunk> fetchParents(String workspaceId, List<RankedCandidate> ranked) {
        if (ranked == null || ranked.isEmpty()) {
            return Map.of();
        }
        List<String> parentIds = ranked.stream()
                .map(c -> c.child().parentId())
                .filter(id -> id != null && !id.isBlank())
                .distinct()
                .toList();
        return esGateway.mgetParentChunks(parentIds, workspaceId);
    }

    private static List<RagCitationVO> buildCitations(List<RagHitVO> hits) {
        if (hits == null || hits.isEmpty()) {
            return List.of();
        }
        List<RagCitationVO> out = new ArrayList<>(hits.size());
        for (int i = 0; i < hits.size(); i++) {
            RagHitVO h = hits.get(i);
            String tag = "[" + h.fileName() + " P." + h.pageNo() + "]";
            out.add(new RagCitationVO(
                    i + 1,
                    h.fileId(),
                    h.fileName(),
                    h.suffix(),
                    h.pageNo(),
                    h.pageStart(),
                    h.pageEnd(),
                    h.sectionTitle(),
                    h.snippet(),
                    h.score(),
                    h.canPdfJump(),
                    tag
            ));
        }
        return out;
    }

    private boolean sendEventSafe(SseEmitter emitter, String eventName, Object data, AtomicBoolean disconnected) {
        if (disconnected.get()) {
            return false;
        }
        try {
            emitter.send(SseEmitter.event()
                    .name(eventName)
                    .data(data, MediaType.APPLICATION_JSON));
            return true;
        } catch (IOException | IllegalStateException ex) {
            disconnected.set(true);
            return false;
        }
    }

    private static void completeSafe(SseEmitter emitter) {
        try {
            emitter.complete();
        } catch (Exception ignored) {
        }
    }

    private DocVaultGovernanceProperties.RagGovernance resolveGovernance() {
        DocVaultDynamicConfigManager mgr = dynamicConfigManagerProvider.getIfAvailable();
        if (mgr != null && mgr.getSnapshot() != null && mgr.getSnapshot().rag() != null) {
            return mgr.getSnapshot().rag();
        }
        return DocVaultGovernanceProperties.RagGovernance.defaults();
    }

    private static String requireWorkspaceId() {
        String ws = WorkspaceContext.getWorkspaceId();
        if (ws == null || ws.isBlank()) {
            throw new BusinessException(400, "缺少工作空间上下文");
        }
        return ws;
    }

    private static String safeLoginUserId() {
        try {
            return StpUtil.isLogin() ? StpUtil.getLoginIdAsString() : "anonymous";
        } catch (Exception ex) {
            return "anonymous";
        }
    }

    private static String truncate(String s, int max) {
        if (s == null) {
            return "";
        }
        return s.length() <= max ? s : s.substring(0, max);
    }

    private static double round4(double v) {
        return Math.round(v * 10000.0d) / 10000.0d;
    }
}
