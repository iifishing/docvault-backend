package com.xddcodec.fs.file.pipeline.es;

import com.xddcodec.fs.file.pipeline.parser.ChildChunk;
import com.xddcodec.fs.file.pipeline.parser.ParentChunk;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 基于 JDK 21 原生 {@link HttpClient} + Spring Boot 4 Jackson 3 的轻量 Elasticsearch 8 REST 网关。
 * <p>
 * 规避旧版 ES Java Client 与 Spring Boot 4 / Jackson 3 的依赖冲突，提供：
 * <ol>
 *     <li>幂等初始化 {@code docvault_child_chunks}（含 {@code dense_vector} 与 ACL {@code tree_path}/{@code is_deleted}）及 {@code docvault_parent_chunks} 索引；</li>
 *     <li>单文档先删旧后 Bulk 写入父子块（保证重解析严格幂等）；</li>
 *     <li>文件重命名、移动、回收站软删/还原的元数据同步更新；</li>
 *     <li>按 {@code file_id} 拉取子块稠密向量，供收集箱双层查重第二层段落精判直接复用。</li>
 * </ol>
 */
@Slf4j
@Component
public class ElasticsearchRestGateway {

    private final DocVaultEsProperties properties;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;
    private final AtomicBoolean indicesInitialized = new AtomicBoolean(false);

    public ElasticsearchRestGateway(DocVaultEsProperties properties, ObjectMapper objectMapper) {
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(Math.max(1000, properties.getTimeoutMs())))
                .build();
    }

    public boolean isEnabled() {
        return properties.isEnabled();
    }

    public void ensureIndicesExist() {
        if (!properties.isEnabled() || indicesInitialized.get()) {
            return;
        }
        synchronized (this) {
            if (indicesInitialized.get()) {
                return;
            }
            createIndexIfAbsent(properties.getChildIndex(), buildChildIndexMapping(properties.getVectorDims()));
            createIndexIfAbsent(properties.getParentIndex(), buildParentIndexMapping());
            indicesInitialized.set(true);
        }
    }

    public void indexDocumentChunks(
            String fileId,
            List<ParentChunk> parents,
            List<ChildChunk> children,
            boolean waitForRefresh
    ) {
        if (!properties.isEnabled()) {
            return;
        }
        ensureIndicesExist();
        deleteByFileId(fileId, false);

        if ((parents == null || parents.isEmpty()) && (children == null || children.isEmpty())) {
            return;
        }
        StringBuilder ndjson = new StringBuilder();
        String nowIso = Instant.now().toString();

        if (parents != null) {
            for (ParentChunk p : parents) {
                ndjson.append(toJson(Map.of("index", Map.of("_index", properties.getParentIndex(), "_id", p.parentId())))).append('\n');
                Map<String, Object> doc = new LinkedHashMap<>();
                doc.put("parent_id", p.parentId());
                doc.put("file_id", p.fileId());
                doc.put("workspace_id", p.workspaceId());
                doc.put("tree_path", p.treePath());
                doc.put("is_deleted", p.isDeleted());
                doc.put("file_name", p.fileName());
                doc.put("section_title", p.sectionTitle());
                doc.put("page_start", p.pageStart());
                doc.put("page_end", p.pageEnd());
                doc.put("has_table", p.hasTable());
                doc.put("token_count", p.tokenCount());
                doc.put("content", p.content());
                doc.put("updated_at", nowIso);
                ndjson.append(toJson(doc)).append('\n');
            }
        }

        if (children != null) {
            for (ChildChunk c : children) {
                ndjson.append(toJson(Map.of("index", Map.of("_index", properties.getChildIndex(), "_id", c.chunkId())))).append('\n');
                Map<String, Object> doc = new LinkedHashMap<>();
                doc.put("chunk_id", c.chunkId());
                doc.put("parent_id", c.parentId());
                doc.put("file_id", c.fileId());
                doc.put("workspace_id", c.workspaceId());
                if (c.collectionId() != null) {
                    doc.put("collection_id", c.collectionId());
                }
                if (c.submissionId() != null) {
                    doc.put("submission_id", c.submissionId());
                }
                doc.put("tree_path", c.treePath());
                doc.put("is_deleted", c.isDeleted());
                doc.put("file_name", c.fileName());
                doc.put("suffix", c.suffix());
                doc.put("section_title", c.sectionTitle());
                doc.put("page_no", c.pageNo());
                doc.put("chunk_index", c.chunkIndex());
                doc.put("token_count", c.tokenCount());
                doc.put("content_md5", c.contentMd5());
                doc.put("content", c.content());
                if (c.embedding() != null && c.embedding().length == properties.getVectorDims()) {
                    doc.put("embedding", toDoubleList(c.embedding()));
                }
                doc.put("updated_at", nowIso);
                ndjson.append(toJson(doc)).append('\n');
            }
        }

        String path = waitForRefresh ? "/_bulk?refresh=wait_for" : "/_bulk?refresh=true";
        HttpResponse<String> resp = send("POST", path, ndjson.toString(), "application/x-ndjson");
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException("ES bulk index failed HTTP " + resp.statusCode() + ": " + resp.body());
        }
        JsonNode root = objectMapper.readTree(resp.body());
        if (root.path("errors").asBoolean(false)) {
            throw new IllegalStateException("ES bulk index returned item errors: " + truncate(resp.body(), 400));
        }
    }

    public void updateFileLifecycleMetadata(String fileId, String fileName, String treePath, Boolean isDeleted) {
        if (!properties.isEnabled() || fileId == null || fileId.isBlank()) {
            return;
        }
        ensureIndicesExist();
        Map<String, Object> params = new LinkedHashMap<>();
        StringBuilder script = new StringBuilder();
        if (fileName != null) {
            script.append("ctx._source.file_name = params.file_name;");
            params.put("file_name", fileName);
        }
        if (treePath != null) {
            script.append("ctx._source.tree_path = params.tree_path;");
            params.put("tree_path", treePath);
        }
        if (isDeleted != null) {
            script.append("ctx._source.is_deleted = params.is_deleted;");
            params.put("is_deleted", isDeleted);
        }
        if (script.isEmpty()) {
            return;
        }
        script.append("ctx._source.updated_at = params.updated_at;");
        params.put("updated_at", Instant.now().toString());

        Map<String, Object> body = Map.of(
                "query", Map.of("term", Map.of("file_id", fileId)),
                "script", Map.of("source", script.toString(), "lang", "painless", "params", params)
        );
        String json = toJson(body);
        sendIgnore404("POST", "/" + properties.getChildIndex() + "/_update_by_query?conflicts=proceed&refresh=true", json);
        sendIgnore404("POST", "/" + properties.getParentIndex() + "/_update_by_query?conflicts=proceed&refresh=true", json);
    }

    public void deleteByFileId(String fileId, boolean refresh) {
        if (!properties.isEnabled() || fileId == null || fileId.isBlank()) {
            return;
        }
        String queryJson = toJson(Map.of("query", Map.of("term", Map.of("file_id", fileId))));
        String qs = refresh ? "?conflicts=proceed&refresh=true" : "?conflicts=proceed";
        sendIgnore404("POST", "/" + properties.getChildIndex() + "/_delete_by_query" + qs, queryJson);
        sendIgnore404("POST", "/" + properties.getParentIndex() + "/_delete_by_query" + qs, queryJson);
    }

    /**
     * 按 fileId 拉取该文档已入 ES 的子块向量与位置信息（供收集箱二层段落余弦精判使用）。
     */
    public List<IndexedChildVector> fetchChildVectorsByFileId(String fileId, int maxChunks) {
        if (!properties.isEnabled() || fileId == null || fileId.isBlank()) {
            return List.of();
        }
        ensureIndicesExist();
        Map<String, Object> query = Map.of(
                "size", Math.max(1, Math.min(maxChunks, 500)),
                "query", Map.of("term", Map.of("file_id", fileId)),
                "sort", List.of(Map.of("chunk_index", Map.of("order", "asc"))),
                "_source", List.of("chunk_id", "parent_id", "file_id", "section_title", "page_no", "chunk_index", "content", "embedding")
        );
        HttpResponse<String> resp = send("POST", "/" + properties.getChildIndex() + "/_search", toJson(query), "application/json");
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException("ES fetchChildVectors HTTP " + resp.statusCode() + ": " + truncate(resp.body(), 200));
        }
        JsonNode hits = objectMapper.readTree(resp.body()).path("hits").path("hits");
        List<IndexedChildVector> out = new ArrayList<>();
        if (hits.isArray()) {
            for (JsonNode hit : hits) {
                JsonNode src = hit.path("_source");
                JsonNode embNode = src.path("embedding");
                if (!embNode.isArray() || embNode.isEmpty()) {
                    continue;
                }
                float[] vec = new float[embNode.size()];
                for (int i = 0; i < embNode.size(); i++) {
                    vec[i] = (float) embNode.get(i).asDouble();
                }
                out.add(new IndexedChildVector(
                        src.path("chunk_id").asText(""),
                        src.path("parent_id").asText(""),
                        src.path("file_id").asText(fileId),
                        src.path("section_title").asText(""),
                        src.path("page_no").asInt(1),
                        src.path("chunk_index").asInt(0),
                        src.path("content").asText(""),
                        vec
                ));
            }
        }
        return out;
    }

    public long countChunksByFileId(String indexName, String fileId) {
        if (!properties.isEnabled()) {
            return 0L;
        }
        String queryJson = toJson(Map.of("query", Map.of("term", Map.of("file_id", fileId))));
        HttpResponse<String> resp = send("POST", "/" + indexName + "/_count", queryJson, "application/json");
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            return 0L;
        }
        return objectMapper.readTree(resp.body()).path("count").asLong(0L);
    }

    /**
     * M5: 下推行级 ACL（workspace_id + is_deleted=false + tree_path 前缀 + suffix）执行 BM25 全文召回与 search_after 游标分页。
     */
    public Bm25SearchPage searchChildByBm25(
            String queryText,
            AclFilter filter,
            int size,
            List<Object> searchAfter
    ) {
        if (!properties.isEnabled() || filter == null || filter.workspaceId() == null || filter.workspaceId().isBlank()) {
            return new Bm25SearchPage(List.of(), null);
        }
        if (queryText == null || queryText.isBlank()) {
            return new Bm25SearchPage(List.of(), null);
        }
        ensureIndicesExist();

        Map<String, Object> multiMatch = new LinkedHashMap<>();
        multiMatch.put("query", queryText.trim());
        multiMatch.put("fields", List.of("content^2.0", "section_title^3.0", "file_name^2.5"));
        multiMatch.put("type", "best_fields");

        Map<String, Object> boolQuery = new LinkedHashMap<>();
        boolQuery.put("must", List.of(Map.of("multi_match", multiMatch)));
        boolQuery.put("filter", buildAclFilterClauses(filter));

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("size", Math.max(1, Math.min(size, 200)));
        body.put("query", Map.of("bool", boolQuery));
        body.put("sort", List.of(
                Map.of("_score", Map.of("order", "desc")),
                Map.of("chunk_id", Map.of("order", "asc"))
        ));
        if (searchAfter != null && searchAfter.size() == 2) {
            body.put("search_after", searchAfter);
        }
        body.put("highlight", Map.of(
                "pre_tags", List.of("<em>"),
                "post_tags", List.of("</em>"),
                "fields", Map.of(
                        "content", Map.of("fragment_size", 180, "number_of_fragments", 2),
                        "section_title", Map.of("number_of_fragments", 0)
                )
        ));
        body.put("_source", CHILD_SEARCH_SOURCE_FIELDS);

        HttpResponse<String> resp = send("POST", "/" + properties.getChildIndex() + "/_search", toJson(body), "application/json");
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException("ES BM25 search HTTP " + resp.statusCode() + ": " + truncate(resp.body(), 300));
        }
        return parseChildSearchPage(resp.body());
    }

    /**
     * M5: 使用 ES 8 原生 knn.filter 在 HNSW 图遍历前置下推行级 ACL，杜绝后置权限过滤导致的 Top-K 截断漏检。
     */
    public List<EsChildHit> searchChildByKnn(
            float[] queryVector,
            AclFilter filter,
            int k,
            int numCandidates
    ) {
        if (!properties.isEnabled() || queryVector == null || queryVector.length != properties.getVectorDims()) {
            return List.of();
        }
        if (filter == null || filter.workspaceId() == null || filter.workspaceId().isBlank()) {
            return List.of();
        }
        ensureIndicesExist();

        int safeK = Math.max(1, Math.min(k, 200));
        int safeCandidates = Math.max(safeK, Math.min(numCandidates, 1000));

        Map<String, Object> knn = new LinkedHashMap<>();
        knn.put("field", "embedding");
        knn.put("query_vector", toDoubleList(queryVector));
        knn.put("k", safeK);
        knn.put("num_candidates", safeCandidates);
        knn.put("filter", Map.of("bool", Map.of("filter", buildAclFilterClauses(filter))));

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("size", safeK);
        // ES 8 cosine similarity maps cos in [-1,1] to _score = (1 + cos) / 2;
        // 0.56 corresponds to cos >= 0.12, filtering out near-orthogonal noise documents.
        body.put("min_score", 0.56d);
        body.put("knn", knn);
        body.put("_source", CHILD_SEARCH_SOURCE_FIELDS);

        HttpResponse<String> resp = send("POST", "/" + properties.getChildIndex() + "/_search", toJson(body), "application/json");
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException("ES kNN search HTTP " + resp.statusCode() + ": " + truncate(resp.body(), 300));
        }
        return parseChildSearchPage(resp.body()).hits();
    }

    /**
     * M5: 按 parent_id 批量回填父块完整章节与整表上下文，并在内存侧二次校验 workspace_id 与 is_deleted 防线。
     */
    public Map<String, EsParentChunk> mgetParentChunks(List<String> parentIds, String expectedWorkspaceId) {
        if (!properties.isEnabled() || parentIds == null || parentIds.isEmpty()) {
            return Map.of();
        }
        ensureIndicesExist();
        List<String> distinctIds = parentIds.stream()
                .filter(id -> id != null && !id.isBlank())
                .distinct()
                .toList();
        if (distinctIds.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> body = Map.of("ids", distinctIds);
        HttpResponse<String> resp = send("POST", "/" + properties.getParentIndex() + "/_mget", toJson(body), "application/json");
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException("ES parent _mget HTTP " + resp.statusCode() + ": " + truncate(resp.body(), 300));
        }
        JsonNode docs = objectMapper.readTree(resp.body()).path("docs");
        Map<String, EsParentChunk> result = new LinkedHashMap<>();
        if (docs.isArray()) {
            for (JsonNode doc : docs) {
                if (!doc.path("found").asBoolean(false)) {
                    continue;
                }
                JsonNode src = doc.path("_source");
                String ws = src.path("workspace_id").asText("");
                boolean deleted = src.path("is_deleted").asBoolean(false);
                if (deleted) {
                    continue;
                }
                if (expectedWorkspaceId != null && !expectedWorkspaceId.isBlank() && !expectedWorkspaceId.equals(ws)) {
                    continue;
                }
                String parentId = src.path("parent_id").asText(doc.path("_id").asText(""));
                result.put(parentId, new EsParentChunk(
                        parentId,
                        src.path("file_id").asText(""),
                        ws,
                        src.path("tree_path").asText(""),
                        src.path("file_name").asText(""),
                        src.path("section_title").asText(""),
                        src.path("page_start").asInt(1),
                        src.path("page_end").asInt(1),
                        src.path("has_table").asBoolean(false),
                        src.path("token_count").asInt(0),
                        src.path("content").asText("")
                ));
            }
        }
        return result;
    }

    private static final List<String> CHILD_SEARCH_SOURCE_FIELDS = List.of(
            "chunk_id", "parent_id", "file_id", "workspace_id", "tree_path", "is_deleted",
            "file_name", "suffix", "section_title", "page_no", "chunk_index", "token_count",
            "content_md5", "content", "embedding"
    );

    private List<Map<String, Object>> buildAclFilterClauses(AclFilter filter) {
        List<Map<String, Object>> clauses = new ArrayList<>();
        clauses.add(Map.of("term", Map.of("workspace_id", filter.workspaceId())));
        clauses.add(Map.of("term", Map.of("is_deleted", false)));

        if (filter.allowedTreePathPrefixes() != null && !filter.allowedTreePathPrefixes().isEmpty()) {
            List<Map<String, Object>> prefixClauses = new ArrayList<>();
            for (String rawPrefix : filter.allowedTreePathPrefixes()) {
                if (rawPrefix == null || rawPrefix.isBlank()) {
                    continue;
                }
                String normalized = rawPrefix.endsWith("/") ? rawPrefix : rawPrefix + "/";
                prefixClauses.add(Map.of("prefix", Map.of("tree_path", normalized)));
            }
            if (!prefixClauses.isEmpty()) {
                clauses.add(Map.of("bool", Map.of(
                        "should", prefixClauses,
                        "minimum_should_match", 1
                )));
            }
        }

        if (filter.suffixes() != null && !filter.suffixes().isEmpty()) {
            List<String> cleaned = filter.suffixes().stream()
                    .filter(s -> s != null && !s.isBlank())
                    .map(s -> s.trim().toLowerCase())
                    .distinct()
                    .toList();
            if (!cleaned.isEmpty()) {
                clauses.add(Map.of("terms", Map.of("suffix", cleaned)));
            }
        }
        return clauses;
    }

    private Bm25SearchPage parseChildSearchPage(String responseBody) {
        JsonNode hitsArray = objectMapper.readTree(responseBody).path("hits").path("hits");
        List<EsChildHit> hits = new ArrayList<>();
        List<Object> lastSort = null;
        if (hitsArray.isArray()) {
            for (JsonNode hit : hitsArray) {
                JsonNode src = hit.path("_source");
                double score = hit.path("_score").isNumber() ? hit.path("_score").asDouble() : 0.0d;
                String highlightSnippet = extractHighlight(hit.path("highlight"));
                float[] embedding = parseEmbedding(src.path("embedding"));
                List<Object> sortValues = parseSortValues(hit.path("sort"));
                if (sortValues != null) {
                    lastSort = sortValues;
                }
                hits.add(new EsChildHit(
                        src.path("chunk_id").asText(hit.path("_id").asText("")),
                        src.path("parent_id").asText(""),
                        src.path("file_id").asText(""),
                        src.path("workspace_id").asText(""),
                        src.path("tree_path").asText(""),
                        src.path("file_name").asText(""),
                        src.path("suffix").asText(""),
                        src.path("section_title").asText(""),
                        src.path("page_no").asInt(1),
                        src.path("chunk_index").asInt(0),
                        src.path("content_md5").asText(""),
                        src.path("content").asText(""),
                        highlightSnippet,
                        score,
                        embedding,
                        sortValues
                ));
            }
        }
        return new Bm25SearchPage(hits, lastSort);
    }

    private static String extractHighlight(JsonNode highlightNode) {
        if (highlightNode == null || highlightNode.isMissingNode() || highlightNode.isNull()) {
            return null;
        }
        JsonNode contentFrags = highlightNode.path("content");
        if (contentFrags.isArray() && !contentFrags.isEmpty()) {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < contentFrags.size(); i++) {
                if (i > 0) {
                    sb.append(" ... ");
                }
                sb.append(contentFrags.get(i).asText(""));
            }
            return sb.toString();
        }
        JsonNode titleFrags = highlightNode.path("section_title");
        if (titleFrags.isArray() && !titleFrags.isEmpty()) {
            return titleFrags.get(0).asText("");
        }
        return null;
    }

    private static float[] parseEmbedding(JsonNode embNode) {
        if (embNode == null || !embNode.isArray() || embNode.isEmpty()) {
            return null;
        }
        float[] vec = new float[embNode.size()];
        for (int i = 0; i < embNode.size(); i++) {
            vec[i] = (float) embNode.get(i).asDouble();
        }
        return vec;
    }

    private static List<Object> parseSortValues(JsonNode sortNode) {
        if (sortNode == null || !sortNode.isArray() || sortNode.isEmpty()) {
            return null;
        }
        List<Object> values = new ArrayList<>(sortNode.size());
        for (JsonNode n : sortNode) {
            if (n.isNumber()) {
                values.add(n.asDouble());
            } else if (n.isTextual()) {
                values.add(n.asText());
            } else {
                values.add(n.toString());
            }
        }
        return values;
    }

    private void createIndexIfAbsent(String indexName, Map<String, Object> mappingBody) {
        HttpResponse<String> head = send("HEAD", "/" + indexName, null, "application/json");
        if (head.statusCode() == 200) {
            return;
        }
        HttpResponse<String> put = send("PUT", "/" + indexName, toJson(mappingBody), "application/json");
        if (put.statusCode() >= 200 && put.statusCode() < 300) {
            log.info("[ES] Created index {} successfully.", indexName);
        } else if (put.statusCode() == 400 && put.body() != null && put.body().contains("resource_already_exists_exception")) {
            log.debug("[ES] Index {} already exists.", indexName);
        } else {
            throw new IllegalStateException("Failed to create ES index " + indexName + ": HTTP " + put.statusCode() + " " + put.body());
        }
    }

    private static Map<String, Object> buildChildIndexMapping(int vectorDims) {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("chunk_id", Map.of("type", "keyword"));
        props.put("parent_id", Map.of("type", "keyword"));
        props.put("file_id", Map.of("type", "keyword"));
        props.put("workspace_id", Map.of("type", "keyword"));
        props.put("collection_id", Map.of("type", "keyword"));
        props.put("submission_id", Map.of("type", "keyword"));
        props.put("tree_path", Map.of("type", "keyword"));
        props.put("is_deleted", Map.of("type", "boolean"));
        props.put("file_name", Map.of("type", "text", "fields", Map.of("raw", Map.of("type", "keyword"))));
        props.put("suffix", Map.of("type", "keyword"));
        props.put("section_title", Map.of("type", "text", "fields", Map.of("raw", Map.of("type", "keyword"))));
        props.put("page_no", Map.of("type", "integer"));
        props.put("chunk_index", Map.of("type", "integer"));
        props.put("token_count", Map.of("type", "integer"));
        props.put("content_md5", Map.of("type", "keyword"));
        props.put("content", Map.of("type", "text"));
        props.put("embedding", Map.of(
                "type", "dense_vector",
                "dims", vectorDims,
                "index", true,
                "similarity", "cosine"
        ));
        props.put("updated_at", Map.of("type", "date"));

        return Map.of(
                "settings", Map.of("number_of_shards", 1, "number_of_replicas", 0),
                "mappings", Map.of("properties", props)
        );
    }

    private static Map<String, Object> buildParentIndexMapping() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("parent_id", Map.of("type", "keyword"));
        props.put("file_id", Map.of("type", "keyword"));
        props.put("workspace_id", Map.of("type", "keyword"));
        props.put("tree_path", Map.of("type", "keyword"));
        props.put("is_deleted", Map.of("type", "boolean"));
        props.put("file_name", Map.of("type", "keyword"));
        props.put("section_title", Map.of("type", "keyword"));
        props.put("page_start", Map.of("type", "integer"));
        props.put("page_end", Map.of("type", "integer"));
        props.put("has_table", Map.of("type", "boolean"));
        props.put("token_count", Map.of("type", "integer"));
        props.put("content", Map.of("type", "text"));
        props.put("updated_at", Map.of("type", "date"));

        return Map.of(
                "settings", Map.of("number_of_shards", 1, "number_of_replicas", 0),
                "mappings", Map.of("properties", props)
        );
    }

    private void sendIgnore404(String method, String path, String body) {
        HttpResponse<String> resp = send(method, path, body, "application/json");
        if (resp.statusCode() == 404) {
            return;
        }
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException("ES " + method + " " + path + " HTTP " + resp.statusCode() + ": " + truncate(resp.body(), 250));
        }
    }

    private HttpResponse<String> send(String method, String path, String body, String contentType) {
        try {
            String base = properties.getBaseUrl().endsWith("/")
                    ? properties.getBaseUrl().substring(0, properties.getBaseUrl().length() - 1)
                    : properties.getBaseUrl();
            HttpRequest.Builder builder = HttpRequest.newBuilder()
                    .uri(URI.create(base + path))
                    .timeout(Duration.ofMillis(Math.max(1000, properties.getTimeoutMs())));
            if (body != null) {
                builder.header("Content-Type", contentType);
                builder.method(method, HttpRequest.BodyPublishers.ofString(body));
            } else {
                builder.method(method, HttpRequest.BodyPublishers.noBody());
            }
            return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
        } catch (Exception ex) {
            throw new IllegalStateException("ES HTTP request failed (" + method + " " + path + "): " + ex.getMessage(), ex);
        }
    }

    private String toJson(Object obj) {
        return objectMapper.writeValueAsString(obj);
    }

    private static List<Double> toDoubleList(float[] arr) {
        List<Double> out = new ArrayList<>(arr.length);
        for (float v : arr) {
            out.add((double) v);
        }
        return out;
    }

    private static String truncate(String s, int max) {
        if (s == null) {
            return "";
        }
        return s.length() <= max ? s : s.substring(0, max);
    }

    public record IndexedChildVector(
            String chunkId,
            String parentId,
            String fileId,
            String sectionTitle,
            int pageNo,
            int chunkIndex,
            String content,
            float[] embedding
    ) {
    }

    public record AclFilter(
            String workspaceId,
            List<String> allowedTreePathPrefixes,
            List<String> suffixes
    ) {
        public AclFilter {
            allowedTreePathPrefixes = allowedTreePathPrefixes != null ? List.copyOf(allowedTreePathPrefixes) : List.of();
            suffixes = suffixes != null ? List.copyOf(suffixes) : List.of();
        }
    }

    public record EsChildHit(
            String chunkId,
            String parentId,
            String fileId,
            String workspaceId,
            String treePath,
            String fileName,
            String suffix,
            String sectionTitle,
            int pageNo,
            int chunkIndex,
            String contentMd5,
            String content,
            String highlight,
            double score,
            float[] embedding,
            List<Object> sortValues
    ) {
    }

    public record Bm25SearchPage(
            List<EsChildHit> hits,
            List<Object> nextSearchAfter
    ) {
    }

    public record EsParentChunk(
            String parentId,
            String fileId,
            String workspaceId,
            String treePath,
            String fileName,
            String sectionTitle,
            int pageStart,
            int pageEnd,
            boolean hasTable,
            int tokenCount,
            String content
    ) {
    }
}
