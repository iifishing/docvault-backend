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
}
