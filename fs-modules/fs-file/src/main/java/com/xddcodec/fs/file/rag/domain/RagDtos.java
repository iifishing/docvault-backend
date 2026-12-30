package com.xddcodec.fs.file.rag.domain;

import java.util.List;
import java.util.Map;

/**
 * M5 权限下推混合检索、版本感知语义缓存与流式溯源问答 DTO/VO 定义。
 */
public final class RagDtos {

    private RagDtos() {
    }

    public enum SearchMode {
        HYBRID,
        VECTOR_ONLY,
        BM25_ONLY;

        public static SearchMode parse(String raw) {
            if (raw == null || raw.isBlank()) {
                return HYBRID;
            }
            for (SearchMode m : values()) {
                if (m.name().equalsIgnoreCase(raw.trim())) {
                    return m;
                }
            }
            return HYBRID;
        }
    }

    public record RagSearchRequest(
            String query,
            String mode,
            String dirId,
            List<String> dirIds,
            List<String> suffixes,
            Integer topK,
            List<Object> searchAfter,
            Boolean rewriteEnabled,
            String sessionId
    ) {
    }

    public record RagHitVO(
            String chunkId,
            String parentId,
            String fileId,
            String fileName,
            String suffix,
            String treePath,
            String sectionTitle,
            int pageNo,
            int pageStart,
            int pageEnd,
            boolean hasTable,
            String snippet,
            String parentContent,
            double score,
            double bm25Score,
            double vectorScore,
            double rrfScore,
            boolean canPdfJump
    ) {
    }

    public record RagSearchResponse(
            String originalQuery,
            String rewrittenQuery,
            List<String> subQueries,
            String mode,
            boolean degraded,
            long tookMs,
            int totalHits,
            List<Object> nextSearchAfter,
            List<RagHitVO> hits
    ) {
    }

    public record RagChatRequest(
            String query,
            String sessionId,
            String dirId,
            List<String> dirIds,
            List<String> suffixes,
            String mode,
            Integer topK,
            Boolean useSemanticCache
    ) {
    }

    public record RagCitationVO(
            int index,
            String fileId,
            String fileName,
            String suffix,
            int pageNo,
            int pageStart,
            int pageEnd,
            String sectionTitle,
            String snippet,
            double score,
            boolean canPdfJump,
            String citationTag
    ) {
    }

    public record RagChatMetaEvent(
            String sessionId,
            String originalQuery,
            String rewrittenQuery,
            List<String> subQueries,
            String mode,
            boolean cacheHit,
            double cacheSimilarity,
            boolean degraded,
            long ttftMs,
            List<RagCitationVO> citations
    ) {
    }

    public record RagChatDoneEvent(
            String sessionId,
            boolean cacheHit,
            boolean degraded,
            long consumedTokens,
            long ttftMs,
            long totalMs,
            int citationCount
    ) {
    }

    public record RagCacheStatsVO(
            String workspaceId,
            long hits,
            long misses,
            long invalidations,
            double hitRate,
            boolean semanticCacheEnabled,
            double semanticCacheThreshold,
            boolean llmDegradeToKeywordOnly,
            double bm25Weight,
            double vectorWeight,
            int rrfK,
            int topK
    ) {
    }

    public record ConversationTurn(
            String role,
            String content,
            String rewrittenQuery,
            List<String> citedFileNames,
            long timestampMs
    ) {
    }

    public record QueryPlan(
            String originalQuery,
            String standaloneQuery,
            List<String> subQueries,
            boolean rewritten,
            boolean decomposed,
            String strategy
    ) {
    }

    public record SemanticCacheEntry(
            String entryId,
            String workspaceId,
            String scopeHash,
            String query,
            float[] embedding,
            String answer,
            List<RagCitationVO> citations,
            Map<String, Long> fileVersions,
            long createdAtMs
    ) {
    }
}
