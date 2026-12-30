package com.xddcodec.fs.file.pipeline.ai;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * 双模静默 AI 编目服务：
 * <ul>
 *     <li>启用外部 AI 时，使用 OpenAI-Compatible Structured Output ({@code json_object}) 提取摘要、标签、文档类型与建议规范名；</li>
 *     <li>未启用或超时时，无缝降级为本地结构化启发式编目，确保离线/压测场景零阻断且产出规范元数据。</li>
 * </ul>
 */
@Slf4j
@Service
public class DualModeDocumentCatalogingService implements DocumentCatalogingService {

    private static final Map<String, List<String>> DOMAIN_TAG_RULES = new LinkedHashMap<>();

    static {
        DOMAIN_TAG_RULES.put("分布式架构", List.of("kafka", "redis", "outbox", "微服务", "分布式", "分片", "一致性", "幂等"));
        DOMAIN_TAG_RULES.put("AI与检索", List.of("rag", "embedding", "向量", "simhash", "大模型", "llm", "检索", "重排", "elasticsearch"));
        DOMAIN_TAG_RULES.put("安全合规", List.of("dlp", "脱敏", "密钥", "权限", "acl", "审计", "合规", "加密"));
        DOMAIN_TAG_RULES.put("数据库与存储", List.of("mysql", "minio", "索引", "事务", "sql", "存储", "对象存储", "b+tree"));
        DOMAIN_TAG_RULES.put("实验与项目报告", List.of("实验", "报告", "总结", "周报", "复盘", "压测", "基准", "吞吐"));
        DOMAIN_TAG_RULES.put("财务与合同", List.of("合同", "报价", "预算", "发票", "甲方", "乙方", "金额", "协议"));
        DOMAIN_TAG_RULES.put("研发代码", List.of("class ", "public ", "function ", "import ", "def ", "interface "));
    }

    private final DocVaultAiProperties properties;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;

    public DualModeDocumentCatalogingService(DocVaultAiProperties properties, ObjectMapper objectMapper) {
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(Math.max(500, properties.getTimeoutMs())))
                .build();
    }

    @Override
    public CatalogResult catalog(CatalogRequest request) {
        if (properties.isEnabled() && properties.getApiKey() != null && !properties.getApiKey().isBlank()) {
            try {
                return callRemoteCatalog(request);
            } catch (Exception ex) {
                log.warn("[DocCatalog] Remote cataloging failed ({}), degrading to local heuristic: {}",
                        properties.getChatModel(), ex.getMessage());
            }
        }
        return catalogLocally(request);
    }

    private CatalogResult callRemoteCatalog(CatalogRequest request) throws Exception {
        String snippet = request.previewText() == null ? "" :
                (request.previewText().length() > 2500 ? request.previewText().substring(0, 2500) : request.previewText());

        String systemPrompt = """
                You are an enterprise document cataloging assistant. Analyze the document metadata and preview snippet.
                Respond strictly in JSON:
                {
                  "summary": "2-3 sentences concise Chinese summary (<=160 chars)",
                  "aiTags": ["tag1", "tag2", "tag3"],
                  "docType": "REPORT|CONTRACT|RESUME|CODE|SPREADSHEET|NOTE|OTHER",
                  "suggestedName": "clean standardized filename preserving original suffix"
                }
                """;
        String userPrompt = String.format(
                "fileName=%s | suffix=%s | submitter=%s | headings=%s\npreview:\n%s",
                request.fileName(), request.suffix(),
                request.submitterName() == null ? "" : request.submitterName(),
                request.headings() == null ? List.of() : request.headings().stream().limit(8).toList(),
                snippet
        );

        Map<String, Object> body = Map.of(
                "model", properties.getChatModel(),
                "temperature", 0.1,
                "response_format", Map.of("type", "json_object"),
                "messages", List.of(
                        Map.of("role", "system", "content", systemPrompt),
                        Map.of("role", "user", "content", userPrompt)
                )
        );
        String endpoint = properties.getBaseUrl().endsWith("/")
                ? properties.getBaseUrl() + "chat/completions"
                : properties.getBaseUrl() + "/chat/completions";

        HttpRequest httpRequest = HttpRequest.newBuilder()
                .uri(URI.create(endpoint))
                .timeout(Duration.ofMillis(Math.max(1000, properties.getTimeoutMs())))
                .header("Authorization", "Bearer " + properties.getApiKey().trim())
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(body)))
                .build();

        HttpResponse<String> response = httpClient.send(httpRequest, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IllegalStateException("Catalog HTTP " + response.statusCode());
        }
        JsonNode root = objectMapper.readTree(response.body());
        String content = root.path("choices").path(0).path("message").path("content").asText("");
        JsonNode parsed = objectMapper.readTree(content);

        String summary = parsed.path("summary").asText("").trim();
        String docType = parsed.path("docType").asText("OTHER").trim().toUpperCase(Locale.ROOT);
        String suggestedName = sanitizeSuggestedName(parsed.path("suggestedName").asText(""), request.suffix());
        List<String> tags = new ArrayList<>();
        JsonNode tagsNode = parsed.path("aiTags");
        if (tagsNode.isArray()) {
            for (JsonNode n : tagsNode) {
                String t = n.asText("").trim();
                if (!t.isEmpty() && tags.size() < 6) {
                    tags.add(t);
                }
            }
        }
        if (summary.isEmpty()) {
            CatalogResult fallback = catalogLocally(request);
            summary = fallback.summary();
        }
        if (suggestedName.isEmpty()) {
            suggestedName = catalogLocally(request).suggestedName();
        }
        return new CatalogResult(summary, List.copyOf(tags), docType, suggestedName, "LLM");
    }

    public static CatalogResult catalogLocally(CatalogRequest request) {
        String text = request.previewText() == null ? "" : request.previewText().trim();
        String lower = (text + " " + (request.fileName() == null ? "" : request.fileName())).toLowerCase(Locale.ROOT);
        String ext = request.suffix() == null ? "" : request.suffix().toLowerCase(Locale.ROOT).replace(".", "");

        String docType = inferDocType(ext, lower);
        Set<String> tags = new LinkedHashSet<>();
        for (Map.Entry<String, List<String>> entry : DOMAIN_TAG_RULES.entrySet()) {
            for (String kw : entry.getValue()) {
                if (lower.contains(kw)) {
                    tags.add(entry.getKey());
                    break;
                }
            }
            if (tags.size() >= 4) {
                break;
            }
        }
        if (tags.isEmpty()) {
            tags.add(switch (docType) {
                case "SPREADSHEET" -> "数据表格";
                case "CODE" -> "源码文档";
                case "CONTRACT" -> "合同协议";
                case "RESUME" -> "简历档案";
                case "REPORT" -> "文档报告";
                default -> "团队知识";
            });
        }

        String primaryTitle = (request.headings() != null && !request.headings().isEmpty())
                ? request.headings().getFirst().trim()
                : stripExt(request.fileName());
        if (primaryTitle.length() > 36) {
            primaryTitle = primaryTitle.substring(0, 36);
        }

        String cleanBody = text.replaceAll("\\s+", " ").trim();
        String summary;
        if (cleanBody.isEmpty()) {
            summary = "文档《" + primaryTitle + "》，暂无可提取文本内容。";
        } else {
            String excerpt = cleanBody.length() > 140 ? cleanBody.substring(0, 140) + "..." : cleanBody;
            summary = "【" + docType + "】" + primaryTitle + "：" + excerpt;
        }

        StringBuilder suggested = new StringBuilder();
        suggested.append(docType).append("-");
        suggested.append(cleanFileToken(primaryTitle));
        if (request.submitterName() != null && !request.submitterName().isBlank()) {
            suggested.append("-").append(cleanFileToken(request.submitterName()));
        }
        if (!ext.isEmpty()) {
            suggested.append(".").append(ext);
        }

        return new CatalogResult(
                summary,
                List.copyOf(tags),
                docType,
                sanitizeSuggestedName(suggested.toString(), ext),
                "LOCAL_HEURISTIC"
        );
    }

    private static String inferDocType(String ext, String lower) {
        if ("xlsx".equals(ext) || "xls".equals(ext) || "csv".equals(ext)) {
            return "SPREADSHEET";
        }
        if (Set.of("java", "py", "ts", "tsx", "js", "go", "rs", "sql", "cpp", "c").contains(ext)) {
            return "CODE";
        }
        if (lower.contains("简历") || lower.contains("教育经历") || lower.contains("resume") || lower.contains("curriculum vitae")) {
            return "RESUME";
        }
        if (lower.contains("合同") || lower.contains("甲方") || lower.contains("协议") || lower.contains("contract")) {
            return "CONTRACT";
        }
        if (lower.contains("报告") || lower.contains("实验") || lower.contains("压测") || lower.contains("总结") || lower.contains("周报") || lower.contains("report")) {
            return "REPORT";
        }
        if ("md".equals(ext) || "txt".equals(ext)) {
            return "NOTE";
        }
        return "OTHER";
    }

    private static String cleanFileToken(String raw) {
        if (raw == null) {
            return "untitled";
        }
        String cleaned = raw.replaceAll("[\\\\/:*?\"<>|\\s#]+", "_").replaceAll("^_+|_+$", "");
        if (cleaned.isEmpty()) {
            return "doc";
        }
        return cleaned.length() > 40 ? cleaned.substring(0, 40) : cleaned;
    }

    private static String sanitizeSuggestedName(String raw, String ext) {
        if (raw == null || raw.isBlank()) {
            return "";
        }
        String cleaned = raw.replaceAll("[\\\\/:*?\"<>|\\p{Cntrl}]+", "_").trim();
        if (cleaned.length() > 120) {
            cleaned = cleaned.substring(0, 120);
        }
        if (ext != null && !ext.isBlank()) {
            String dotExt = "." + ext.toLowerCase(Locale.ROOT).replace(".", "");
            if (!cleaned.toLowerCase(Locale.ROOT).endsWith(dotExt)) {
                cleaned = cleaned + dotExt;
            }
        }
        return cleaned;
    }

    private static String stripExt(String fileName) {
        if (fileName == null || fileName.isBlank()) {
            return "未命名文档";
        }
        int dot = fileName.lastIndexOf('.');
        return dot > 0 ? fileName.substring(0, dot) : fileName;
    }
}
