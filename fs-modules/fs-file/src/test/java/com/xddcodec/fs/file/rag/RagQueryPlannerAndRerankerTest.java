package com.xddcodec.fs.file.rag;

import com.xddcodec.fs.file.pipeline.ai.DocVaultAiProperties;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.EsChildHit;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.EsParentChunk;
import com.xddcodec.fs.file.rag.domain.RagDtos.ConversationTurn;
import com.xddcodec.fs.file.rag.domain.RagDtos.QueryPlan;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagHitVO;
import com.xddcodec.fs.file.rag.service.HybridReranker;
import com.xddcodec.fs.file.rag.service.HybridReranker.RankedCandidate;
import com.xddcodec.fs.file.rag.service.HybridReranker.SubQueryRecall;
import com.xddcodec.fs.file.rag.service.RagQueryPlanner;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class RagQueryPlannerAndRerankerTest {

    private final RagQueryPlanner planner = new RagQueryPlanner(new DocVaultAiProperties(), new ObjectMapper());
    private final HybridReranker reranker = new HybridReranker();

    @Test
    void multiTurnCoreferenceShouldInjectPreviousTopicAnchor() {
        List<ConversationTurn> history = List.of(
                new ConversationTurn("user", "OutboxRelayScheduler 的退避重试机制是如何设计的？", null, List.of(), 1000L),
                new ConversationTurn("assistant", "OutboxRelayScheduler 采用指数退避重试并在超过上限后转入 DEAD。", null, List.of("M4架构设计.pdf"), 1001L)
        );

        QueryPlan plan = planner.plan("它的最大重试次数默认值是多少？", history, true, false, 3);
        assertTrue(plan.rewritten());
        assertTrue(plan.standaloneQuery().contains("OutboxRelayScheduler"), "Expected anchor in: " + plan.standaloneQuery());
        assertEquals(1, plan.subQueries().size());
    }

    @Test
    void comparativeQuestionShouldDecomposeIntoParallelSubQueries() {
        QueryPlan plan = planner.plan("对比 Caffeine 和 Redis 在热点外链缓存中的淘汰策略区别", List.of(), true, false, 3);
        assertTrue(plan.decomposed());
        assertTrue(plan.subQueries().size() >= 2);
        assertTrue(plan.subQueries().stream().anyMatch(q -> q.contains("Caffeine")));
        assertTrue(plan.subQueries().stream().anyMatch(q -> q.contains("Redis")));
    }

    @Test
    void nacosDegradeFlagShouldBypassRewriteAndDecomposition() {
        QueryPlan plan = planner.plan("对比 A 和 B 的区别", List.of(), true, true, 3);
        assertFalse(plan.rewritten());
        assertFalse(plan.decomposed());
        assertEquals("DEGRADED_PASSTHROUGH", plan.strategy());
        assertEquals(List.of("对比 A 和 B 的区别"), plan.subQueries());
    }

    @Test
    void hybridRerankerShouldPromoteExactErrorCodeAndDeduplicateParentChunks() {
        EsChildHit exactHit = new EsChildHit(
                "c-exact", "p-1", "f-1", "ws1", "/ws1/f-1/", "错误码手册.pdf", "pdf",
                "配额异常 ERR_QUOTA_4091", 4, 0, "m1",
                "当并发预占发生冲突时系统返回错误码 ERR_QUOTA_4091 并自动回滚冻结额度。",
                null, 5.2d, null, null
        );
        EsChildHit siblingSameParent = new EsChildHit(
                "c-sibling", "p-1", "f-1", "ws1", "/ws1/f-1/", "错误码手册.pdf", "pdf",
                "配额异常 ERR_QUOTA_4091", 5, 1, "m1",
                "补充说明：客户端收到后可按指数退避重试。",
                null, 4.9d, null, null
        );
        EsChildHit genericVectorHit = new EsChildHit(
                "c-generic", "p-2", "f-2", "ws1", "/ws1/f-2/", "概述文档.pdf", "pdf",
                "系统简介", 1, 0, "m2",
                "系统支持配额管理和并发控制机制。",
                null, 0.91d, null, null
        );

        SubQueryRecall recall = new SubQueryRecall(
                "ERR_QUOTA_4091 错误码含义",
                List.of(exactHit, siblingSameParent),
                List.of(genericVectorHit, exactHit)
        );

        List<RankedCandidate> ranked = reranker.fuseAndRerank(
                "ERR_QUOTA_4091 错误码含义",
                List.of(recall),
                0.4d, 0.6d, 60, 5, true
        );

        assertEquals(2, ranked.size(), "Sibling child chunks of same parent must deduplicate to 1 parent");
        assertEquals("c-exact", ranked.getFirst().child().chunkId(), "Dual-hit exact error code should rank #1");

        Map<String, EsParentChunk> parentMap = Map.of(
                "p-1", new EsParentChunk("p-1", "f-1", "ws1", "/ws1/f-1/", "错误码手册.pdf",
                        "配额异常 ERR_QUOTA_4091", 4, 5, true, 320, "| 错误码 | 含义 |\n| ERR_QUOTA_4091 | 冻结冲突 |"),
                "p-2", new EsParentChunk("p-2", "f-2", "ws1", "/ws1/f-2/", "概述文档.pdf",
                        "系统简介", 1, 1, false, 120, "系统支持配额管理和并发控制机制。")
        );

        List<RagHitVO> assembled = reranker.assembleWithParents(ranked, parentMap);
        assertEquals(4, assembled.getFirst().pageNo(), "Must keep exact child pageNo for PDF.js jump");
        assertTrue(assembled.getFirst().hasTable());
        assertTrue(assembled.getFirst().canPdfJump());
        assertTrue(assembled.getFirst().parentContent().contains("| ERR_QUOTA_4091 |"));
    }
}
