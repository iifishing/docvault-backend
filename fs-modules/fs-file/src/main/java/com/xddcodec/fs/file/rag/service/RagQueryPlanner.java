package com.xddcodec.fs.file.rag.service;

import com.xddcodec.fs.file.pipeline.ai.DocVaultAiProperties;
import com.xddcodec.fs.file.rag.domain.RagDtos.ConversationTurn;
import com.xddcodec.fs.file.rag.domain.RagDtos.QueryPlan;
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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * M5 双模查询规划器：负责多轮指代改写（Coreference Resolution）与跨文档对比/复合问题并行子查询拆解（Sub-Query Decomposition）。
 * <p>
 * 当远端 LLM 启用且未处于 Nacos 关键词降级态时优先调用 OpenAI-Compatible 模型输出结构化改写；
 * 离线、超时或降级时自动无缝走确定性规则引擎，保证单元测试与 50 题评测集 100% 稳定可复现。
 */
@Slf4j
@Service
public class RagQueryPlanner {

    private static final Pattern COREFERENCE_PATTERN = Pattern.compile(
            "(^|[，,。？！?\\s])(它|它们|其|该|这个|那个|上述|前面|上面|前者|后者|默认呢|它的|它们的|其默认|该方案|该模块|该机制|该接口|该服务|它支持|怎么配|如何配置|阈值是多少|超时时间是多少|重试策略)"
    );

    private static final Pattern COMPARE_PATTERN_1 = Pattern.compile(
            "(?:对比|比较|区别|差异|分析)?\\s*([\\p{IsHan}A-Za-z0-9_\\-\\.]{2,24})\\s*(?:和|与|跟|及|vs|VS)\\s*([\\p{IsHan}A-Za-z0-9_\\-\\.]{2,24})\\s*(?:在|的)?\\s*(.*)"
    );

    private static final Pattern COMPARE_TRIGGER = Pattern.compile(
            "(对比|比较|区别|差异|不同|异同|分别|以及|vs|VS)"
    );

    private static final Pattern TOPIC_ENTITY_PATTERN = Pattern.compile(
            "([A-Za-z][A-Za-z0-9_\\-\\.]{1,28}|[\\p{IsHan}]{2,10}(?:模块|服务|机制|方案|索引|网关|缓存|配额|队列|协议|规范|系统|引擎|流水|护栏|算法|分片|架构|配置|参数|策略|接口|错误码))"
    );

    private static final Set<String> STOP_ENTITIES = Set.of(
            "什么", "怎么", "如何", "多少", "哪些", "为什么", "是否", "请问", "帮我", "一下", "说明", "介绍"
    );

    private final DocVaultAiProperties aiProperties;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;

    public RagQueryPlanner(DocVaultAiProperties aiProperties, ObjectMapper objectMapper) {
        this.aiProperties = aiProperties;
        this.objectMapper = objectMapper;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(Math.max(800, aiProperties.getTimeoutMs())))
                .build();
    }

    public QueryPlan plan(
            String rawQuery,
            List<ConversationTurn> history,
            boolean rewriteEnabled,
            boolean llmDegraded,
            int maxSubQueries
    ) {
        String cleanQuery = rawQuery == null ? "" : rawQuery.trim();
        if (cleanQuery.isEmpty()) {
            return new QueryPlan("", "", List.of(), false, false, "EMPTY");
        }
        if (!rewriteEnabled || llmDegraded) {
            return new QueryPlan(cleanQuery, cleanQuery, List.of(cleanQuery), false, false,
                    llmDegraded ? "DEGRADED_PASSTHROUGH" : "DISABLED");
        }

        int safeMaxSub = Math.max(1, Math.min(maxSubQueries, 5));
        if (isRemoteEnabled()) {
            try {
                QueryPlan remotePlan = planRemotely(cleanQuery, history, safeMaxSub);
                if (remotePlan != null && !remotePlan.subQueries().isEmpty()) {
                    return remotePlan;
                }
            } catch (Exception ex) {
                log.warn("[RagQueryPlanner] Remote rewrite failed, degrading to deterministic planner: {}", ex.getMessage());
            }
        }
        return planDeterministically(cleanQuery, history, safeMaxSub);
    }

    public QueryPlan planDeterministically(String cleanQuery, List<ConversationTurn> history, int maxSubQueries) {
        String standalone = cleanQuery;
        boolean rewritten = false;

        // 1. 多轮指代消解：存在指代词或超短追问且存在历史对话时，注入上一轮核心实体主题
        if (history != null && !history.isEmpty() && needsCoreferenceResolution(cleanQuery)) {
            String anchor = extractHistoryAnchor(history);
            if (anchor != null && !anchor.isBlank() && !cleanQuery.contains(anchor)) {
                standalone = resolvePronounWithAnchor(cleanQuery, anchor);
                rewritten = !standalone.equals(cleanQuery);
            }
        }

        // 2. 对比/并列复合问句拆解为多个独立子查询
        List<String> subQueries = decomposeQuery(standalone, maxSubQueries);
        boolean decomposed = subQueries.size() > 1;
        return new QueryPlan(
                cleanQuery,
                standalone,
                subQueries,
                rewritten,
                decomposed,
                "DETERMINISTIC"
        );
    }

    private QueryPlan planRemotely(String cleanQuery, List<ConversationTurn> history, int maxSubQueries) throws Exception {
        StringBuilder historyText = new StringBuilder();
        if (history != null && !history.isEmpty()) {
            int start = Math.max(0, history.size() - 6);
            for (int i = start; i < history.size(); i++) {
                ConversationTurn turn = history.get(i);
                historyText.append(turn.role()).append(": ").append(turn.content()).append('\n');
            }
        }

        String systemPrompt = """
                你是企业文档知识库检索引擎的查询规划器。
                请根据对话历史将用户的当前问题改写为语义完整、无指代歧义的独立检索问句 standaloneQuery；
                若问题涉及跨文档对比或多个独立子话题，请拆解为不超过 %d 条可并行检索的 subQueries。
                仅返回严格 JSON：{"standaloneQuery":"...","subQueries":["..."]}。
                """.formatted(maxSubQueries);

        String userPrompt = historyText.isEmpty()
                ? "当前问题：" + cleanQuery
                : "对话历史：\n" + historyText + "\n当前问题：" + cleanQuery;

        String endpoint = aiProperties.getBaseUrl().endsWith("/")
                ? aiProperties.getBaseUrl() + "chat/completions"
                : aiProperties.getBaseUrl() + "/chat/completions";

        Map<String, Object> body = Map.of(
                "model", aiProperties.getChatModel(),
                "temperature", 0.1,
                "response_format", Map.of("type", "json_object"),
                "messages", List.of(
                        Map.of("role", "system", "content", systemPrompt),
                        Map.of("role", "user", "content", userPrompt)
                )
        );
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(endpoint))
                .timeout(Duration.ofMillis(Math.max(1500, aiProperties.getTimeoutMs())))
                .header("Authorization", "Bearer " + aiProperties.getApiKey().trim())
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(body)))
                .build();

        HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException("LLM rewrite HTTP " + resp.statusCode());
        }
        JsonNode root = objectMapper.readTree(resp.body());
        String content = root.path("choices").path(0).path("message").path("content").asText("");
        if (content.isBlank()) {
            return null;
        }
        JsonNode parsed = objectMapper.readTree(stripJsonFence(content));
        String standalone = parsed.path("standaloneQuery").asText(cleanQuery).trim();
        if (standalone.isBlank()) {
            standalone = cleanQuery;
        }
        Set<String> subs = new LinkedHashSet<>();
        JsonNode arr = parsed.path("subQueries");
        if (arr.isArray()) {
            for (JsonNode n : arr) {
                String q = n.asText("").trim();
                if (!q.isBlank() && subs.size() < maxSubQueries) {
                    subs.add(q);
                }
            }
        }
        if (subs.isEmpty()) {
            subs.add(standalone);
        }
        List<String> subList = List.copyOf(subs);
        return new QueryPlan(
                cleanQuery,
                standalone,
                subList,
                !standalone.equals(cleanQuery),
                subList.size() > 1,
                "REMOTE_LLM"
        );
    }

    private boolean isRemoteEnabled() {
        return aiProperties.isEnabled() && aiProperties.getApiKey() != null && !aiProperties.getApiKey().isBlank();
    }

    private static boolean needsCoreferenceResolution(String query) {
        if (COREFERENCE_PATTERN.matcher(query).find()) {
            return true;
        }
        // 超短追问（如 "阈值呢？"、"怎么降级？"、"默认多少？"）且不含具体英文标识符时触发指代补全
        if (query.length() <= 12 && !query.matches(".*[A-Za-z0-9_]{3,}.*")) {
            return true;
        }
        return false;
    }

    private static String extractHistoryAnchor(List<ConversationTurn> history) {
        // 优先从最近一轮用户问题（优先其 rewrittenQuery）提取核心主题实体
        for (int i = history.size() - 1; i >= 0; i--) {
            ConversationTurn turn = history.get(i);
            if (!"user".equalsIgnoreCase(turn.role())) {
                continue;
            }
            String candidateText = (turn.rewrittenQuery() != null && !turn.rewrittenQuery().isBlank())
                    ? turn.rewrittenQuery() : turn.content();
            String extracted = extractPrimarySubject(candidateText);
            if (extracted != null && !extracted.isBlank()) {
                return extracted;
            }
        }
        // 退化从最近助手引用的文件名提取去扩展名的主体名
        for (int i = history.size() - 1; i >= 0; i--) {
            ConversationTurn turn = history.get(i);
            if (turn.citedFileNames() != null && !turn.citedFileNames().isEmpty()) {
                String name = turn.citedFileNames().getFirst();
                int dot = name.lastIndexOf('.');
                return dot > 0 ? name.substring(0, dot) : name;
            }
        }
        return null;
    }

    static String extractPrimarySubject(String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        List<String> entities = new ArrayList<>();
        Matcher m = TOPIC_ENTITY_PATTERN.matcher(text);
        while (m.find()) {
            String token = m.group(1).trim();
            if (token.length() >= 2 && !STOP_ENTITIES.contains(token)) {
                entities.add(token);
            }
        }
        if (!entities.isEmpty()) {
            // 最多拼接前 2 个不重复实体（例如 "Outbox Kafka" 或 "SimHash 查重机制"）
            Set<String> picked = new LinkedHashSet<>();
            for (String e : entities) {
                picked.add(e);
                if (picked.size() >= 2) {
                    break;
                }
            }
            return String.join(" ", picked);
        }
        // 若未命中正则，剥离常见疑问词后取前 14 字作为主题锚点
        String cleaned = text.replaceAll("(请问|帮我|告诉我|什么是|如何|怎么|为什么|有哪些|多少|吗|呢|[？?。！!，,])", " ")
                .replaceAll("\\s+", " ")
                .trim();
        if (cleaned.length() > 18) {
            cleaned = cleaned.substring(0, 18).trim();
        }
        return cleaned.length() >= 2 ? cleaned : null;
    }

    private static String resolvePronounWithAnchor(String query, String anchor) {
        String replaced = query
                .replace("它们的", anchor + "的")
                .replace("它的", anchor + "的")
                .replace("它们", anchor)
                .replace("它", anchor)
                .replace("该方案", anchor)
                .replace("该模块", anchor)
                .replace("该机制", anchor)
                .replace("该接口", anchor)
                .replace("该服务", anchor)
                .replace("上述方案", anchor)
                .replace("上述", anchor)
                .replace("这个方案", anchor)
                .replace("这个", anchor);
        if (!replaced.equals(query)) {
            return replaced.trim();
        }
        return (anchor + " " + query).trim();
    }

    private static List<String> decomposeQuery(String standalone, int maxSubQueries) {
        if (maxSubQueries <= 1 || standalone.length() < 6) {
            return List.of(standalone);
        }
        if (!COMPARE_TRIGGER.matcher(standalone).find()) {
            return List.of(standalone);
        }

        Set<String> subs = new LinkedHashSet<>();
        Matcher matcher = COMPARE_PATTERN_1.matcher(standalone);
        if (matcher.find()) {
            String left = cleanSubjectPiece(matcher.group(1));
            String right = cleanSubjectPiece(matcher.group(2));
            if (left.length() >= 2 && right.length() >= 2 && !left.equalsIgnoreCase(right)) {
                // 使用纯净的对比双主体独立检索，避免共享尾句中的跨文档词汇互相稀释排序
                subs.add(left);
                subs.add(right);
                if (maxSubQueries >= 3) {
                    subs.add(standalone);
                }
                return List.copyOf(subs).subList(0, Math.min(subs.size(), maxSubQueries));
            }
        }

        // 兜底：按“以及 / 并且 / 分别”拆句
        String[] parts = standalone.split("(?:以及|并且|；|;)");
        if (parts.length >= 2) {
            for (String part : parts) {
                String p = part.trim();
                if (p.length() >= 4 && subs.size() < maxSubQueries) {
                    subs.add(p);
                }
            }
        }
        if (subs.isEmpty()) {
            subs.add(standalone);
        }
        return List.copyOf(subs);
    }

    private static String cleanSubjectPiece(String s) {
        if (s == null) {
            return "";
        }
        return s.replaceAll("^(请|帮我|说明|简述|分析|一下|关于)", "").trim();
    }

    private static String cleanTail(String s) {
        if (s == null) {
            return "";
        }
        return s.replaceAll("(的区别|的差异|有什么不同|有何区别|分别是什么|分别是|对比|比较|异同|[？?。！!])", " ")
                .replaceAll("\\s+", " ")
                .trim();
    }

    private static String stripJsonFence(String text) {
        String t = text.trim();
        if (t.startsWith("```")) {
            int firstNl = t.indexOf('\n');
            if (firstNl > 0) {
                t = t.substring(firstNl + 1);
            }
            if (t.endsWith("```")) {
                t = t.substring(0, t.length() - 3);
            }
        }
        return t.trim();
    }
}
