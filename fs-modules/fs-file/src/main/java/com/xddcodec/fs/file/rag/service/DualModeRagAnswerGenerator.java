package com.xddcodec.fs.file.rag.service;

import com.xddcodec.fs.file.pipeline.ai.DocVaultAiProperties;
import com.xddcodec.fs.file.rag.domain.RagDtos.ConversationTurn;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagCitationVO;
import com.xddcodec.fs.file.rag.domain.RagDtos.RagHitVO;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * M5 双模流式溯源回答生成器：
 * <ul>
 *     <li>当 {@code docvault.ai.enabled=true} 且未触发 Nacos 关键词降级时，调用 OpenAI-Compatible SSE 流式输出；</li>
 *     <li>离线/未配置 Key/Nacos 降级时，自动走确定性结构化抽取式流，严格输出 {@code [文件名 P.页码]} 溯源角标，
 *     并在每次增量回调中上报真实/估算 Token 消耗供 {@code StreamingTokenQuotaGuard} 精确计费。</li>
 * </ul>
 */
@Slf4j
@Service
public class DualModeRagAnswerGenerator {

    @FunctionalInterface
    public interface TokenStreamCallback {
        /**
         * @param deltaText   本次增量文本
         * @param deltaTokens 本次增量计费 Token 数
         * @return 返回 false 表示客户端已断流，需立即停止生成
         */
        boolean onDelta(String deltaText, long deltaTokens);
    }

    private final DocVaultAiProperties aiProperties;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;

    public DualModeRagAnswerGenerator(DocVaultAiProperties aiProperties, ObjectMapper objectMapper) {
        this.aiProperties = aiProperties;
        this.objectMapper = objectMapper;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(Math.max(1000, aiProperties.getTimeoutMs())))
                .build();
    }

    public String streamAnswer(
            String originalQuery,
            String rewrittenQuery,
            List<ConversationTurn> history,
            List<RagHitVO> hits,
            List<RagCitationVO> citations,
            boolean degradedToKeywordOnly,
            TokenStreamCallback callback
    ) {
        if (hits == null || hits.isEmpty()) {
            String emptyMsg = "在当前权限范围内的知识库文档中，未检索到与「" + originalQuery + "」直接相关的依据。请尝试更换关键词、放宽目录筛选范围，或确认相关文档已完成解析索引。";
            callback.onDelta(emptyMsg, estimateTokens(emptyMsg));
            return emptyMsg;
        }

        if (!degradedToKeywordOnly && isRemoteEnabled()) {
            try {
                return streamFromRemoteLlm(originalQuery, rewrittenQuery, history, hits, citations, callback);
            } catch (Exception ex) {
                log.warn("[RagAnswerGen] Remote LLM streaming failed, degrading to extractive answer: {}", ex.getMessage());
            }
        }

        return streamExtractiveAnswer(originalQuery, rewrittenQuery, hits, citations, degradedToKeywordOnly, callback);
    }

    public long estimateInitialBudgetTokens(String query, List<RagHitVO> hits) {
        long promptChars = query == null ? 0L : query.length();
        if (hits != null) {
            for (RagHitVO h : hits) {
                if (h.parentContent() != null) {
                    promptChars += Math.min(h.parentContent().length(), 1600);
                }
            }
        }
        long inputEstimate = Math.max(120L, promptChars / 2L);
        long outputReserve = 600L;
        return inputEstimate + outputReserve;
    }

    public static long estimateTokens(String text) {
        if (text == null || text.isEmpty()) {
            return 0L;
        }
        // 中英混合粗估：中文约 1 字符 ≈ 1 token，ASCII 约 3~4 字符 ≈ 1 token
        int han = 0;
        int other = 0;
        for (int i = 0; i < text.length(); i++) {
            if (Character.UnicodeScript.of(text.charAt(i)) == Character.UnicodeScript.HAN) {
                han++;
            } else {
                other++;
            }
        }
        return Math.max(1L, han + (other + 3) / 4);
    }

    private String streamFromRemoteLlm(
            String originalQuery,
            String rewrittenQuery,
            List<ConversationTurn> history,
            List<RagHitVO> hits,
            List<RagCitationVO> citations,
            TokenStreamCallback callback
    ) throws Exception {
        StringBuilder contextBuilder = new StringBuilder();
        for (int i = 0; i < hits.size(); i++) {
            RagHitVO h = hits.get(i);
            String tag = (i < citations.size()) ? citations.get(i).citationTag()
                    : "[" + h.fileName() + " P." + h.pageNo() + "]";
            contextBuilder.append("【证据 ").append(i + 1).append("】 ")
                    .append(tag);
            if (h.sectionTitle() != null && !h.sectionTitle().isBlank()) {
                contextBuilder.append(" 章节：").append(h.sectionTitle());
            }
            contextBuilder.append('\n');
            String content = h.parentContent() != null ? h.parentContent() : h.snippet();
            if (content.length() > 1600) {
                content = content.substring(0, 1600) + "...";
            }
            contextBuilder.append(content).append("\n\n");
        }

        String systemPrompt = """
                你是企业级文档知识库（DocVault）智能问答助手。
                请严格依据下方【证据】内容用简洁、准确的简体中文回答用户问题，严禁编造证据中不存在的事实。
                每次引用证据中的结论、数值、配置或表格数据时，必须在句末严格附上对应的溯源角标，格式为 [文件名 P.页码]（例如 [设计文档.pdf P.3]）。
                如果证据存在多份文档对比，请分点对比并分别标注溯源角标。
                """;

        List<Map<String, String>> messages = new ArrayList<>();
        messages.add(Map.of("role", "system", "content", systemPrompt));
        if (history != null && !history.isEmpty()) {
            int start = Math.max(0, history.size() - 4);
            for (int i = start; i < history.size(); i++) {
                ConversationTurn turn = history.get(i);
                messages.add(Map.of("role", turn.role(), "content", turn.content()));
            }
        }
        String userContent = "用户问题：" + originalQuery
                + (rewrittenQuery != null && !rewrittenQuery.equals(originalQuery) ? "\n改写后的独立查询：" + rewrittenQuery : "")
                + "\n\n检索到的知识库证据：\n" + contextBuilder;
        messages.add(Map.of("role", "user", "content", userContent));

        String endpoint = aiProperties.getBaseUrl().endsWith("/")
                ? aiProperties.getBaseUrl() + "chat/completions"
                : aiProperties.getBaseUrl() + "/chat/completions";

        Map<String, Object> body = Map.of(
                "model", aiProperties.getChatModel(),
                "temperature", 0.2,
                "stream", true,
                "messages", messages
        );
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(endpoint))
                .timeout(Duration.ofMillis(Math.max(5000, aiProperties.getTimeoutMs() * 4)))
                .header("Authorization", "Bearer " + aiProperties.getApiKey().trim())
                .header("Content-Type", "application/json")
                .header("Accept", "text/event-stream")
                .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(body)))
                .build();

        HttpResponse<InputStream> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofInputStream());
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException("LLM chat stream HTTP " + resp.statusCode());
        }

        StringBuilder fullAnswer = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.startsWith("data:")) {
                    continue;
                }
                String payload = line.substring(5).trim();
                if (payload.isEmpty() || "[DONE]".equals(payload)) {
                    break;
                }
                JsonNode chunk = objectMapper.readTree(payload);
                String delta = chunk.path("choices").path(0).path("delta").path("content").asText("");
                if (!delta.isEmpty()) {
                    fullAnswer.append(delta);
                    boolean cont = callback.onDelta(delta, estimateTokens(delta));
                    if (!cont) {
                        break;
                    }
                }
            }
        }
        return fullAnswer.toString();
    }

    private String streamExtractiveAnswer(
            String originalQuery,
            String rewrittenQuery,
            List<RagHitVO> hits,
            List<RagCitationVO> citations,
            boolean degradedToKeywordOnly,
            TokenStreamCallback callback
    ) {
        StringBuilder sb = new StringBuilder();
        if (degradedToKeywordOnly) {
            sb.append("【当前已由 Nacos 降级为纯关键词检索模式】根据权限内文档检索，命中以下核心依据：\n\n");
        } else {
            sb.append("根据知识库中权限内匹配度最高的文档证据");
            if (rewrittenQuery != null && !rewrittenQuery.equals(originalQuery)) {
                sb.append("（结合上下文解析为「").append(rewrittenQuery).append("」）");
            }
            sb.append("，为您汇总结论如下：\n\n");
        }

        int limit = Math.min(hits.size(), 4);
        for (int i = 0; i < limit; i++) {
            RagHitVO hit = hits.get(i);
            String tag = (i < citations.size()) ? citations.get(i).citationTag()
                    : "[" + hit.fileName() + " P." + hit.pageNo() + "]";
            String excerpt = extractBestEvidenceExcerpt(hit.parentContent(), hit.snippet(), 220);
            sb.append(i + 1).append(". ");
            if (hit.sectionTitle() != null && !hit.sectionTitle().isBlank()) {
                sb.append("**").append(hit.sectionTitle()).append("**：");
            }
            sb.append(excerpt).append(' ').append(tag).append("\n\n");
        }

        String fullText = sb.toString().trim();
        // 按语义块分片流式推送，还原真实流式增量体验并支持客户端中途断流退差
        int chunkSize = 24;
        for (int start = 0; start < fullText.length(); start += chunkSize) {
            int end = Math.min(fullText.length(), start + chunkSize);
            String piece = fullText.substring(start, end);
            boolean cont = callback.onDelta(piece, estimateTokens(piece));
            if (!cont) {
                return fullText.substring(0, end);
            }
        }
        return fullText;
    }

    private static String extractBestEvidenceExcerpt(String parentContent, String snippet, int maxLen) {
        String source = (parentContent != null && !parentContent.isBlank()) ? parentContent : snippet;
        if (source == null || source.isBlank()) {
            return "";
        }
        String cleaned = source.replaceAll("</?em>", "").replaceAll("\\r\\n?", "\n").trim();
        if (cleaned.length() <= maxLen) {
            return cleaned;
        }
        // 尽量在句末标点或换行处截断，避免生硬切词
        int cut = maxLen;
        for (int i = maxLen; i >= Math.max(80, maxLen - 50); i--) {
            char ch = cleaned.charAt(i);
            if (ch == '。' || ch == '；' || ch == '\n' || ch == '.') {
                cut = i + 1;
                break;
            }
        }
        return cleaned.substring(0, cut).trim() + (cut < cleaned.length() ? "..." : "");
    }

    private boolean isRemoteEnabled() {
        return aiProperties.isEnabled() && aiProperties.getApiKey() != null && !aiProperties.getApiKey().isBlank();
    }
}
