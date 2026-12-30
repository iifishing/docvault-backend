package com.xddcodec.fs.file.rag.service;

import com.xddcodec.fs.file.rag.domain.RagDtos.ConversationTurn;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * 基于 Redis List 的多轮 RAG 会话上下文记忆管理（按 workspaceId + userId + sessionId 三重隔离）。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RagSessionMemoryService {

    private static final String SESSION_KEY_PREFIX = "docvault:rag:session:";
    private static final int MAX_TURNS = 12; // 保留最近 6 轮（user + assistant 共 12 条消息）
    private static final Duration SESSION_TTL = Duration.ofMinutes(30);

    private final StringRedisTemplate stringRedisTemplate;
    private final ObjectMapper objectMapper;

    public List<ConversationTurn> getHistory(String workspaceId, String userId, String sessionId) {
        if (isBlank(workspaceId) || isBlank(userId) || isBlank(sessionId)) {
            return List.of();
        }
        String key = buildKey(workspaceId, userId, sessionId);
        try {
            List<String> raw = stringRedisTemplate.opsForList().range(key, 0, -1);
            if (raw == null || raw.isEmpty()) {
                return List.of();
            }
            List<ConversationTurn> turns = new ArrayList<>(raw.size());
            for (String item : raw) {
                if (item == null || item.isBlank()) {
                    continue;
                }
                try {
                    turns.add(objectMapper.readValue(item, ConversationTurn.class));
                } catch (Exception ignored) {
                }
            }
            stringRedisTemplate.expire(key, SESSION_TTL);
            return turns;
        } catch (Exception ex) {
            log.warn("[RagSession] Failed to load session history (degrading to stateless): {}", ex.getMessage());
            return List.of();
        }
    }

    public void appendTurnPair(
            String workspaceId,
            String userId,
            String sessionId,
            String userQuery,
            String rewrittenQuery,
            String assistantAnswer,
            List<String> citedFileNames
    ) {
        if (isBlank(workspaceId) || isBlank(userId) || isBlank(sessionId)) {
            return;
        }
        String key = buildKey(workspaceId, userId, sessionId);
        long now = System.currentTimeMillis();
        String trimmedAnswer = assistantAnswer == null ? "" :
                (assistantAnswer.length() > 600 ? assistantAnswer.substring(0, 600) : assistantAnswer);
        ConversationTurn userTurn = new ConversationTurn(
                "user",
                userQuery,
                rewrittenQuery,
                List.of(),
                now
        );
        ConversationTurn assistantTurn = new ConversationTurn(
                "assistant",
                trimmedAnswer,
                null,
                citedFileNames != null ? List.copyOf(citedFileNames) : List.of(),
                now + 1
        );
        try {
            stringRedisTemplate.opsForList().rightPushAll(
                    key,
                    objectMapper.writeValueAsString(userTurn),
                    objectMapper.writeValueAsString(assistantTurn)
            );
            stringRedisTemplate.opsForList().trim(key, -MAX_TURNS, -1);
            stringRedisTemplate.expire(key, SESSION_TTL);
        } catch (Exception ex) {
            log.warn("[RagSession] Failed to persist session turns: {}", ex.getMessage());
        }
    }

    public void clearSession(String workspaceId, String userId, String sessionId) {
        if (isBlank(workspaceId) || isBlank(userId) || isBlank(sessionId)) {
            return;
        }
        try {
            stringRedisTemplate.delete(buildKey(workspaceId, userId, sessionId));
        } catch (Exception ex) {
            log.warn("[RagSession] Failed to clear session: {}", ex.getMessage());
        }
    }

    private static String buildKey(String workspaceId, String userId, String sessionId) {
        return SESSION_KEY_PREFIX + workspaceId + ":" + userId + ":" + sessionId.trim();
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
