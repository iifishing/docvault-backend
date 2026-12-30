package com.xddcodec.fs.file.rag;

import com.xddcodec.fs.file.pipeline.ai.DocVaultAiProperties;
import com.xddcodec.fs.file.pipeline.ai.DualModeTextEmbeddingService;
import com.xddcodec.fs.file.pipeline.es.DocVaultEsProperties;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.AclFilter;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.Bm25SearchPage;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.EsChildHit;
import com.xddcodec.fs.file.pipeline.es.ElasticsearchRestGateway.EsParentChunk;
import com.xddcodec.fs.file.pipeline.parser.ChildChunk;
import com.xddcodec.fs.file.pipeline.parser.ParentChunk;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 真实 Elasticsearch 8 集成测试：验证行级 ACL 下推隔离、防后置截断漏检、软删屏蔽与 search_after 游标分页。
 */
class AclHybridSearchIntegrationTest {

    private static final String ES_URL = System.getenv().getOrDefault("DOCVAULT_ES_URL", "http://127.0.0.1:19200");

    @Test
    void aclPushdownShouldPreventCrossWorkspaceLeakSoftDeleteLeakAndPostFilterTruncation() throws Exception {
        assumeEsReachable();

        ObjectMapper objectMapper = new ObjectMapper();
        DocVaultEsProperties esProps = new DocVaultEsProperties();
        esProps.setEnabled(true);
        esProps.setBaseUrl(ES_URL);
        esProps.setChildIndex("docvault_child_chunks");
        esProps.setParentIndex("docvault_parent_chunks");
        esProps.setVectorDims(256);

        ElasticsearchRestGateway gateway = new ElasticsearchRestGateway(esProps, objectMapper);
        DualModeTextEmbeddingService embedder = new DualModeTextEmbeddingService(new DocVaultAiProperties(), objectMapper);
        gateway.ensureIndicesExist();

        String runId = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        String wsA = "ws-acl-a-" + runId;
        String wsB = "ws-acl-b-" + runId;
        String targetDirPath = "/dir-sec-" + runId + "/";
        String otherDirPath = "/dir-pub-" + runId + "/";
        String uniqueToken = "QUANTUM_GUARD_" + runId;

        List<String> createdFileIds = new ArrayList<>();
        try {
            // 1. 写入 12 篇高相似度干扰文档到 WS-B 与 WS-A 的其他目录（若用后置过滤 k=5 会 100% 挤出目标文档！）
            for (int i = 0; i < 6; i++) {
                String fB = "file-wsb-" + runId + "-" + i;
                createdFileIds.add(fB);
                indexSingleDoc(gateway, embedder, fB, wsB, "/other-ws/" + fB + "/", false,
                        "干扰B_" + i + ".pdf", "安全策略", 2,
                        uniqueToken + " 分布式密钥轮换周期为 90 天，支持强制双因素审计 " + i);

                String fOtherDir = "file-wsa-other-" + runId + "-" + i;
                createdFileIds.add(fOtherDir);
                indexSingleDoc(gateway, embedder, fOtherDir, wsA, otherDirPath + fOtherDir + "/", false,
                        "公开目录_" + i + ".pdf", "公开指南", 1,
                        uniqueToken + " 分布式密钥轮换周期为 90 天，公开参考文档 " + i);
            }

            // 2. 写入 1 篇目标保密子目录文档（WS-A + targetDirPath）
            String targetFile = "file-target-" + runId;
            createdFileIds.add(targetFile);
            indexSingleDoc(gateway, embedder, targetFile, wsA, targetDirPath + targetFile + "/", false,
                    "核心机密架构.pdf", "密钥轮换规范", 7,
                    uniqueToken + " 生产环境主密钥轮换周期为 30 天，由 HSM 托管。");

            // 3. 写入 1 篇已放入回收站的软删文档（is_deleted=true）
            String deletedFile = "file-deleted-" + runId;
            createdFileIds.add(deletedFile);
            indexSingleDoc(gateway, embedder, deletedFile, wsA, targetDirPath + deletedFile + "/", true,
                    "已删除旧方案.pdf", "废弃策略", 3,
                    uniqueToken + " 生产环境主密钥轮换周期为 365 天（已作废）。");

            String queryText = uniqueToken + " 生产环境主密钥轮换周期";
            float[] queryVec = embedder.embed(queryText);

            // 验证 A：kNN 前置下推 workspace_id + tree_path + is_deleted=false，在 12 篇高干扰下以 k=5 依然 100% 召回目标文档且零泄漏
            AclFilter targetFilter = new AclFilter(wsA, List.of(targetDirPath), List.of("pdf"));
            List<EsChildHit> knnHits = gateway.searchChildByKnn(queryVec, targetFilter, 5, 30);
            assertEquals(1, knnHits.size(), "Pre-filtered kNN must return ONLY the 1 active doc in target dir");
            assertEquals(targetFile, knnHits.getFirst().fileId());
            assertEquals(7, knnHits.getFirst().pageNo());

            // 验证 B：BM25 前置下推跨空间零越权、回收站文档绝对屏蔽
            Bm25SearchPage bm25Target = gateway.searchChildByBm25(queryText, targetFilter, 5, null);
            assertEquals(1, bm25Target.hits().size());
            assertEquals(targetFile, bm25Target.hits().getFirst().fileId());
            assertTrue(bm25Target.hits().stream().noneMatch(h -> wsB.equals(h.workspaceId())));
            assertTrue(bm25Target.hits().stream().noneMatch(h -> deletedFile.equals(h.fileId())));

            // 验证 C：父块 _mget 批量回填与跨空间二次防线
            Map<String, EsParentChunk> parents = gateway.mgetParentChunks(
                    List.of(targetFile + ":p0", "file-wsb-" + runId + "-0:p0"), wsA);
            assertEquals(1, parents.size(), "mget must filter out parent chunk belonging to WS-B");
            assertTrue(parents.containsKey(targetFile + ":p0"));

            // 验证 D：search_after 游标深分页无重复、无遗漏（WS-A 全目录共 7 篇有效文档：6 公开 + 1 目标）
            AclFilter wsAllFilter = new AclFilter(wsA, List.of(), List.of());
            Bm25SearchPage page1 = gateway.searchChildByBm25(uniqueToken, wsAllFilter, 3, null);
            assertEquals(3, page1.hits().size());
            assertNotNull(page1.nextSearchAfter());

            Bm25SearchPage page2 = gateway.searchChildByBm25(uniqueToken, wsAllFilter, 3, page1.nextSearchAfter());
            assertEquals(3, page2.hits().size());

            Bm25SearchPage page3 = gateway.searchChildByBm25(uniqueToken, wsAllFilter, 3, page2.nextSearchAfter());
            assertEquals(1, page3.hits().size());

            Set<String> seenIds = new HashSet<>();
            page1.hits().forEach(h -> seenIds.add(h.chunkId()));
            page2.hits().forEach(h -> seenIds.add(h.chunkId()));
            page3.hits().forEach(h -> seenIds.add(h.chunkId()));
            assertEquals(7, seenIds.size(), "search_after pagination must return all 7 distinct active chunks");
            assertFalse(seenIds.contains(deletedFile + ":c0"));
        } finally {
            for (String fid : createdFileIds) {
                try {
                    gateway.deleteByFileId(fid, true);
                } catch (Exception ignored) {
                }
            }
        }
    }

    private static void indexSingleDoc(
            ElasticsearchRestGateway gateway,
            DualModeTextEmbeddingService embedder,
            String fileId,
            String workspaceId,
            String treePath,
            boolean isDeleted,
            String fileName,
            String sectionTitle,
            int pageNo,
            String content
    ) {
        String parentId = fileId + ":p0";
        ParentChunk parent = new ParentChunk(
                parentId, fileId, workspaceId, treePath, isDeleted, fileName,
                sectionTitle, pageNo, pageNo, false, 60, content
        );
        ChildChunk child = new ChildChunk(
                fileId + ":c0", parentId, fileId, workspaceId, null, null,
                treePath, isDeleted, fileName, "pdf", sectionTitle,
                pageNo, 0, 60, "md5-" + fileId, content, embedder.embed(content)
        );
        gateway.indexDocumentChunks(fileId, List.of(parent), List.of(child), true);
    }

    private static void assumeEsReachable() {
        try {
            HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
            HttpRequest req = HttpRequest.newBuilder(URI.create(ES_URL)).GET().timeout(Duration.ofSeconds(2)).build();
            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
            Assumptions.assumeTrue(resp.statusCode() == 200, "Local docvault-es not healthy");
        } catch (Exception ex) {
            Assumptions.assumeTrue(false, "Skipping live ES integration test: " + ex.getMessage());
        }
    }
}
