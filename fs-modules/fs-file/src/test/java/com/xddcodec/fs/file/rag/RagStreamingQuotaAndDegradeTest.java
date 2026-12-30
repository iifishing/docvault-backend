package com.xddcodec.fs.file.rag;

import com.xddcodec.fs.file.pipeline.ai.DocVaultAiProperties;
import com.xddcodec.fs.file.pipeline.ai.DualModeTextEmbeddingService;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.Bm25SearchPage;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.EsChildHit;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.EsParentChunk;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagChatRequest;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagCitationVO;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagSearchRequest;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagSearchResponse;
import com.xddcodec.fs.file.rag.domain.RagDtos.SemanticCacheEntry;
import com.xddcodec.fs.file.rag.service.DualModeRagAnswerGenerator;
import com.xddcodec.fs.file.rag.service.HybridReranker;
import com.xddcodec.fs.file.rag.service.RagQueryPlanner;
import com.xddcodec.fs.file.rag.service.RagSearchAndQaService;
import com.xddcodec.fs.file.rag.service.RagSessionMemoryService;
import com.xddcodec.fs.file.rag.service.VersionAwareSemanticCacheService;
import com.xddcodec.fs.file.rag.service.VersionAwareSemanticCacheService.LookupResult;
import com.xddcodec.fs.file.service.FileInfoService;
import com.xddcodec.fs.framework.common.context.WorkspaceContext;
import com.xddcodec.fs.framework.nacos.DocVaultDynamicConfigManager;
import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;
import com.xddcodec.fs.system.quota.service.WorkspaceQuotaService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.ObjectMapper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * 验证流式 RAG 问答的语义缓存零扣费短路、M2 流式 Token 配额结算、Nacos 降级切换与 PDF.js 跳页模板契约。
 */
class RagStreamingQuotaAndDegradeTest {

    @AfterEach
    void tearDown() {
        WorkspaceContext.clear();
    }

    @SuppressWarnings("unchecked")
    @Test
    void nacosKeywordDegradeShouldSkipKnnAndReturnDegradedFlag() {
        ObjectMapper om = new ObjectMapper();
        ElasticsearchRestGateway esGateway = mock(ElasticsearchRestGateway.class);
        DualModeTextEmbeddingService embedder = new DualModeTextEmbeddingService(new DocVaultAiProperties(), om);
        FileInfoService fileInfoService = mock(FileInfoService.class);
        RagSessionMemoryService sessionMemory = mock(RagSessionMemoryService.class);
        RagQueryPlanner planner = new RagQueryPlanner(new DocVaultAiProperties(), om);
        HybridReranker reranker = new HybridReranker();
        VersionAwareSemanticCacheService cacheService = mock(VersionAwareSemanticCacheService.class);
        DualModeRagAnswerGenerator generator = new DualModeRagAnswerGenerator(new DocVaultAiProperties(), om);

        WorkspaceQuotaService quotaService = mock(WorkspaceQuotaService.class);
        ObjectProvider<WorkspaceQuotaService> quotaProvider = mock(ObjectProvider.class);
        when(quotaProvider.getIfAvailable()).thenReturn(quotaService);

        DocVaultDynamicConfigManager cfgMgr = mock(DocVaultDynamicConfigManager.class);
        DocVaultGovernanceProperties degradedProps = new DocVaultGovernanceProperties(
                DocVaultGovernanceProperties.TransferGovernance.defaults(),
                DocVaultGovernanceProperties.QuotaGovernance.defaults(),
                DocVaultGovernanceProperties.ShareGovernance.defaults(),
                new DocVaultGovernanceProperties.RagGovernance(0.4, 0.6, 0.92, true)
        );
        when(cfgMgr.getSnapshot()).thenReturn(degradedProps);
        ObjectProvider<DocVaultDynamicConfigManager> cfgProvider = mock(ObjectProvider.class);
        when(cfgProvider.getIfAvailable()).thenReturn(cfgMgr);

        EsChildHit hit = new EsChildHit(
                "c1", "p1", "f1", "ws1", "/ws1/f1/", "运维手册.pdf", "pdf",
                "降级开关", 2, 0, "m1", "Nacos llmDegradeToKeywordOnly 开启后强制仅走 BM25",
                "Nacos <em>llmDegradeToKeywordOnly</em>", 8.5d, null, List.of(8.5d, "c1")
        );
        when(esGateway.searchChildByBm25(anyString(), any(), anyInt(), any()))
                .thenReturn(new Bm25SearchPage(List.of(hit), List.of(8.5d, "c1")));
        when(esGateway.mgetParentChunks(anyList(), eq("ws1")))
                .thenReturn(Map.of("p1", new EsParentChunk("p1", "f1", "ws1", "/ws1/f1/",
                        "运维手册.pdf", "降级开关", 2, 2, false, 50, hit.content())));

        RagSearchAndQaService service = new RagSearchAndQaService(
                esGateway, embedder, fileInfoService, sessionMemory, planner, reranker,
                cacheService, generator, quotaProvider, cfgProvider
        );

        WorkspaceContext.setWorkspaceId("ws1");
        RagSearchResponse resp = service.search(new RagSearchRequest(
                "llmDegradeToKeywordOnly 怎么生效", "HYBRID", null, null, null, 5, null, true, null
        ));

        assertTrue(resp.degraded());
        assertEquals("BM25_ONLY", resp.mode());
        assertEquals(1, resp.hits().size());
        verify(esGateway, never()).searchChildByKnn(any(), any(), anyInt(), anyInt());
    }

    @SuppressWarnings("unchecked")
    @Test
    void semanticCacheHitInStreamChatShouldConsumeZeroQuotaAndSkipEs() throws Exception {
        ObjectMapper om = new ObjectMapper();
        ElasticsearchRestGateway esGateway = mock(ElasticsearchRestGateway.class);
        DualModeTextEmbeddingService embedder = new DualModeTextEmbeddingService(new DocVaultAiProperties(), om);
        FileInfoService fileInfoService = mock(FileInfoService.class);
        RagSessionMemoryService sessionMemory = mock(RagSessionMemoryService.class);
        when(sessionMemory.getHistory(anyString(), anyString(), anyString())).thenReturn(List.of());
        RagQueryPlanner planner = new RagQueryPlanner(new DocVaultAiProperties(), om);
        HybridReranker reranker = new HybridReranker();
        VersionAwareSemanticCacheService cacheService = mock(VersionAwareSemanticCacheService.class);
        DualModeRagAnswerGenerator generator = new DualModeRagAnswerGenerator(new DocVaultAiProperties(), om);

        WorkspaceQuotaService quotaService = mock(WorkspaceQuotaService.class);
        ObjectProvider<WorkspaceQuotaService> quotaProvider = mock(ObjectProvider.class);
        when(quotaProvider.getIfAvailable()).thenReturn(quotaService);

        ObjectProvider<DocVaultDynamicConfigManager> cfgProvider = mock(ObjectProvider.class);
        when(cfgProvider.getIfAvailable()).thenReturn(null);

        RagCitationVO cachedCite = new RagCitationVO(1, "f1", "架构文档.pdf", "pdf", 4, 4, 4,
                "语义缓存", "版本反向索引", 0.99d, true, "[架构文档.pdf P.4]");
        SemanticCacheEntry cachedEntry = new SemanticCacheEntry(
                "e1", "ws1", "scope1", "语义缓存如何失效？", embedder.embed("语义缓存如何失效？"),
                "通过 file_id 反向索引 Lua 原子失效 [架构文档.pdf P.4]。", List.of(cachedCite), Map.of("f1", 0L), System.currentTimeMillis()
        );
        when(cacheService.computeScopeHash(eq("ws1"), anyList(), any())).thenReturn("scope1");
        when(cacheService.lookup(eq("ws1"), eq("scope1"), any(), anyDouble()))
                .thenReturn(new LookupResult(true, 0.995d, cachedEntry));

        RagSearchAndQaService service = new RagSearchAndQaService(
                esGateway, embedder, fileInfoService, sessionMemory, planner, reranker,
                cacheService, generator, quotaProvider, cfgProvider
        );

        WorkspaceContext.setWorkspaceId("ws1");
        SseEmitter emitter = service.streamChat(new RagChatRequest(
                "语义缓存如何失效？", "s-hit", null, null, null, "HYBRID", 5, true
        ));
        assertNotNull(emitter);
        // 等待虚拟线程跑完短路路径
        Thread.sleep(250);

        verify(quotaService, never()).tryReserveToken(anyString(), anyString(), anyLong(), anyString());
        verify(quotaService, never()).confirmToken(anyString(), anyString(), anyLong(), anyString());
        verify(esGateway, never()).searchChildByBm25(anyString(), any(), anyInt(), any());
        verify(esGateway, never()).searchChildByKnn(any(), any(), anyInt(), anyInt());
    }

    @Test
    void pdfPreviewTemplateShouldSupportPageQueryParamAndPostMessageJump() throws Exception {
        Path pdfHtml = Path.of("..", "..", "fs-framework", "fs-preview", "src", "main", "resources", "templates", "preview", "pdf.html")
                .toAbsolutePath().normalize();
        assertTrue(Files.exists(pdfHtml), "pdf.html must exist at " + pdfHtml);
        String html = Files.readString(pdfHtml);
        assertTrue(html.contains("urlParams.get('page')"), "pdf.html must parse ?page=N query param");
        assertTrue(html.contains("'#page=' + targetPage"), "pdf.html must pass #page=N hash to PDF.js viewer without Thymeleaf interpolation clash");
        assertTrue(html.contains("DOCVAULT_PDF_GOTO_PAGE"), "pdf.html must listen to postMessage jump events");
        assertTrue(html.contains("PDFViewerApplication"), "pdf.html must drive PDFViewerApplication.page for live jumps");
    }
}
