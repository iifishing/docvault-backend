package com.xddcodec.fs.file.dlp;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Dual-mode Layer-2 DLP context disambiguator.
 * <p>
 * When {@code docvault.dlp.llm.enabled=true} and an API key is configured, sends ONLY the masked
 * {@code ±80} char snippet (never full document contents) to an OpenAI-compatible lightweight model
 * with a strict timeout ({@code 2.5s}). If disabled, unconfigured, or on any timeout/error,
 * seamlessly degrades to {@link HeuristicDlpDisambiguator}.
 */
@Slf4j
@Primary
@Component
public class OpenAiCompatibleDlpDisambiguator implements DlpContextDisambiguator {

    private final DlpLlmProperties properties;
    private final HeuristicDlpDisambiguator heuristicFallback;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;

    public OpenAiCompatibleDlpDisambiguator(
            DlpLlmProperties properties,
            HeuristicDlpDisambiguator heuristicFallback,
            ObjectMapper objectMapper
    ) {
        this.properties = properties;
        this.heuristicFallback = heuristicFallback;
        this.objectMapper = objectMapper;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(Math.max(500, properties.getTimeoutMs())))
                .build();
    }

    @Override
    public DisambiguationDecision evaluate(DlpCandidate candidate) {
        if (!properties.isEnabled() || properties.getApiKey() == null || properties.getApiKey().isBlank()) {
            return heuristicFallback.evaluate(candidate);
        }

        // Fast-path obvious public examples locally without spending LLM tokens
        DisambiguationDecision fastHeuristic = heuristicFallback.evaluate(candidate);
        if (!fastHeuristic.realSecret() && fastHeuristic.confidence() >= 0.95) {
            return fastHeuristic;
        }

        try {
            return callLightweightLlm(candidate);
        } catch (Exception ex) {
            log.warn("[DlpDisambiguator] Lightweight LLM call failed/timed out ({}), degrading to heuristic: {}",
                    properties.getModel(), ex.getMessage());
            return new DisambiguationDecision(
                    fastHeuristic.realSecret(),
                    fastHeuristic.confidence(),
                    "LLM_FALLBACK_HEURISTIC",
                    fastHeuristic.reason() + "（LLM超时降级）"
            );
        }
    }

    private DisambiguationDecision callLightweightLlm(DlpCandidate candidate) throws Exception {
        // Mask the raw secret before transmitting context to any external model
        String maskedContext = candidate.contextWindow() != null && candidate.rawValue() != null && !candidate.rawValue().isEmpty()
                ? candidate.contextWindow().replace(candidate.rawValue(), candidate.maskedSnippet())
                : candidate.maskedSnippet();

        String systemPrompt = """
                You are a DLP security classifier. Decide whether the flagged token in the file snippet is a
                REAL production secret/PII or a harmless documentation example / placeholder / test stub.
                Respond strictly in JSON: {"isRealSecret": true|false, "confidence": 0.0-1.0, "reason": "short Chinese reason"}.
                """;
        String userPrompt = String.format(
                "fileName=%s | ruleType=%s | ruleName=%s | entropy=%.2f | maskedToken=%s | context=%s",
                candidate.fileName(), candidate.ruleType(), candidate.ruleName(),
                candidate.entropy(), candidate.maskedSnippet(), maskedContext
        );

        Map<String, Object> body = Map.of(
                "model", properties.getModel(),
                "temperature", 0.0,
                "response_format", Map.of("type", "json_object"),
                "messages", List.of(
                        Map.of("role", "system", "content", systemPrompt),
                        Map.of("role", "user", "content", userPrompt)
                )
        );

        String endpoint = properties.getBaseUrl().endsWith("/")
                ? properties.getBaseUrl() + "chat/completions"
                : properties.getBaseUrl() + "/chat/completions";

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(endpoint))
                .timeout(Duration.ofMillis(Math.max(500, properties.getTimeoutMs())))
                .header("Authorization", "Bearer " + properties.getApiKey().trim())
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(body)))
                .build();

        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IllegalStateException("HTTP " + response.statusCode());
        }

        JsonNode root = objectMapper.readTree(response.body());
        String content = root.path("choices").path(0).path("message").path("content").asText("");
        JsonNode parsed = objectMapper.readTree(content);
        boolean isReal = parsed.path("isRealSecret").asBoolean(true);
        double confidence = parsed.path("confidence").asDouble(0.85);
        String reason = parsed.path("reason").asText("轻量模型上下文消歧结果");
        return new DisambiguationDecision(isReal, confidence, "LLM", reason);
    }
}
