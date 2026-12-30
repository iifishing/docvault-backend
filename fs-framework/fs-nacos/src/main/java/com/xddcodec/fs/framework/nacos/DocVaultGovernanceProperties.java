package com.xddcodec.fs.framework.nacos;

import java.util.List;

/**
 * Immutable runtime governance snapshot held in an AtomicReference and hot-reloaded from Nacos.
 */
public record DocVaultGovernanceProperties(
        TransferGovernance transfer,
        QuotaGovernance quota,
        ShareGovernance share,
        RagGovernance rag,
        PipelineGovernance pipeline
) {

    public DocVaultGovernanceProperties {
        transfer = transfer != null ? transfer : TransferGovernance.defaults();
        quota = quota != null ? quota : QuotaGovernance.defaults();
        share = share != null ? share : ShareGovernance.defaults();
        rag = rag != null ? rag : RagGovernance.defaults();
        pipeline = pipeline != null ? pipeline : PipelineGovernance.defaults();
    }

    public DocVaultGovernanceProperties(
            TransferGovernance transfer,
            QuotaGovernance quota,
            ShareGovernance share,
            RagGovernance rag
    ) {
        this(transfer, quota, share, rag, PipelineGovernance.defaults());
    }

    public static DocVaultGovernanceProperties defaults() {
        return new DocVaultGovernanceProperties(
                TransferGovernance.defaults(),
                QuotaGovernance.defaults(),
                ShareGovernance.defaults(),
                RagGovernance.defaults(),
                PipelineGovernance.defaults()
        );
    }

    public static String defaultYaml() {
        return """
                transfer:
                  chunkSizeMb: 5
                  orphanExpireHours: 24
                  bloomFilterEnabled: true
                quota:
                  defaultStorageBytes: 10737418240
                  defaultMonthlyTokens: 500000
                share:
                  verifyCodeMaxAttemptsPerMin: 5
                  dlpScanEnabled: true
                  dlpEntropyThreshold: 4.2
                  dlpBlockedPrefixes:
                    - "AKIA"
                    - "LTAI"
                    - "sk-"
                rag:
                  bm25Weight: 0.4
                  vectorWeight: 0.6
                  semanticCacheThreshold: 0.92
                  llmDegradeToKeywordOnly: false
                  rrfK: 60
                  topK: 5
                  candidateMultiplier: 4
                  semanticCacheEnabled: true
                  semanticCacheTtlSeconds: 3600
                  queryRewriteEnabled: true
                  maxSubQueries: 3
                pipeline:
                  outboxBatchSize: 50
                  outboxPollIntervalMs: 1000
                  outboxMaxRetries: 5
                  childChunkTargetTokens: 200
                  childChunkOverlapTokens: 30
                  parentChunkMaxTokens: 1200
                  simhashHammingThreshold: 6
                  vectorCosineHighThreshold: 0.88
                  vectorCosineMediumThreshold: 0.78
                  collectionAutoRenameEnabled: false
                """;
    }

    public record TransferGovernance(
            int chunkSizeMb,
            int orphanExpireHours,
            boolean bloomFilterEnabled
    ) {
        public static TransferGovernance defaults() {
            return new TransferGovernance(5, 24, true);
        }
    }

    public record QuotaGovernance(
            long defaultStorageBytes,
            long defaultMonthlyTokens
    ) {
        public static QuotaGovernance defaults() {
            return new QuotaGovernance(10_737_418_240L, 500_000L);
        }
    }

    public record ShareGovernance(
            int verifyCodeMaxAttemptsPerMin,
            boolean dlpScanEnabled,
            double dlpEntropyThreshold,
            List<String> dlpBlockedPrefixes,
            List<String> dlpSensitiveKeywords,
            boolean dlpLlmDisambiguationEnabled,
            int shareCacheLocalTtlSeconds
    ) {
        public static final List<String> DEFAULT_BLOCKED_PREFIXES = List.of("AKIA", "LTAI", "sk-");
        public static final List<String> DEFAULT_SENSITIVE_KEYWORDS = List.of(
                "BEGIN PRIVATE KEY",
                "BEGIN RSA PRIVATE KEY",
                "jdbc:mysql://",
                "redis://",
                "mongodb://"
        );

        public ShareGovernance {
            verifyCodeMaxAttemptsPerMin = verifyCodeMaxAttemptsPerMin > 0 ? verifyCodeMaxAttemptsPerMin : 5;
            dlpEntropyThreshold = dlpEntropyThreshold > 0 ? dlpEntropyThreshold : 4.2d;
            dlpBlockedPrefixes = dlpBlockedPrefixes != null
                    ? List.copyOf(dlpBlockedPrefixes)
                    : DEFAULT_BLOCKED_PREFIXES;
            dlpSensitiveKeywords = dlpSensitiveKeywords != null
                    ? List.copyOf(dlpSensitiveKeywords)
                    : DEFAULT_SENSITIVE_KEYWORDS;
            shareCacheLocalTtlSeconds = shareCacheLocalTtlSeconds > 0 ? shareCacheLocalTtlSeconds : 60;
        }

        public ShareGovernance(
                int verifyCodeMaxAttemptsPerMin,
                boolean dlpScanEnabled,
                double dlpEntropyThreshold,
                List<String> dlpBlockedPrefixes
        ) {
            this(
                    verifyCodeMaxAttemptsPerMin,
                    dlpScanEnabled,
                    dlpEntropyThreshold,
                    dlpBlockedPrefixes,
                    DEFAULT_SENSITIVE_KEYWORDS,
                    true,
                    60
            );
        }

        public static ShareGovernance defaults() {
            return new ShareGovernance(
                    5,
                    true,
                    4.2d,
                    DEFAULT_BLOCKED_PREFIXES,
                    DEFAULT_SENSITIVE_KEYWORDS,
                    true,
                    60
            );
        }
    }

    public record RagGovernance(
            double bm25Weight,
            double vectorWeight,
            double semanticCacheThreshold,
            boolean llmDegradeToKeywordOnly,
            int rrfK,
            int topK,
            int candidateMultiplier,
            boolean semanticCacheEnabled,
            int semanticCacheTtlSeconds,
            boolean queryRewriteEnabled,
            int maxSubQueries
    ) {
        public RagGovernance {
            bm25Weight = bm25Weight >= 0.0d ? bm25Weight : 0.4d;
            vectorWeight = vectorWeight >= 0.0d ? vectorWeight : 0.6d;
            if (bm25Weight + vectorWeight <= 0.0d) {
                bm25Weight = 0.4d;
                vectorWeight = 0.6d;
            }
            semanticCacheThreshold = (semanticCacheThreshold >= 0.70d && semanticCacheThreshold <= 0.999d)
                    ? semanticCacheThreshold : 0.92d;
            rrfK = (rrfK >= 1 && rrfK <= 500) ? rrfK : 60;
            topK = (topK >= 1 && topK <= 50) ? topK : 5;
            candidateMultiplier = (candidateMultiplier >= 1 && candidateMultiplier <= 20) ? candidateMultiplier : 4;
            semanticCacheTtlSeconds = semanticCacheTtlSeconds >= 30 ? semanticCacheTtlSeconds : 3600;
            maxSubQueries = (maxSubQueries >= 1 && maxSubQueries <= 5) ? maxSubQueries : 3;
        }

        public RagGovernance(
                double bm25Weight,
                double vectorWeight,
                double semanticCacheThreshold,
                boolean llmDegradeToKeywordOnly
        ) {
            this(bm25Weight, vectorWeight, semanticCacheThreshold, llmDegradeToKeywordOnly,
                    60, 5, 4, true, 3600, true, 3);
        }

        public static RagGovernance defaults() {
            return new RagGovernance(0.4d, 0.6d, 0.92d, false, 60, 5, 4, true, 3600, true, 3);
        }
    }

    public record PipelineGovernance(
            int outboxBatchSize,
            long outboxPollIntervalMs,
            int outboxMaxRetries,
            int childChunkTargetTokens,
            int childChunkOverlapTokens,
            int parentChunkMaxTokens,
            int simhashHammingThreshold,
            double vectorCosineHighThreshold,
            double vectorCosineMediumThreshold,
            boolean collectionAutoRenameEnabled
    ) {
        public PipelineGovernance {
            outboxBatchSize = outboxBatchSize > 0 ? Math.min(outboxBatchSize, 500) : 50;
            outboxPollIntervalMs = outboxPollIntervalMs >= 200 ? outboxPollIntervalMs : 1000L;
            outboxMaxRetries = outboxMaxRetries > 0 ? Math.min(outboxMaxRetries, 20) : 5;
            childChunkTargetTokens = childChunkTargetTokens >= 50 ? childChunkTargetTokens : 200;
            childChunkOverlapTokens = (childChunkOverlapTokens >= 0 && childChunkOverlapTokens < childChunkTargetTokens)
                    ? childChunkOverlapTokens : 30;
            parentChunkMaxTokens = parentChunkMaxTokens >= childChunkTargetTokens ? parentChunkMaxTokens : 1200;
            simhashHammingThreshold = (simhashHammingThreshold >= 0 && simhashHammingThreshold <= 32)
                    ? simhashHammingThreshold : 6;
            vectorCosineHighThreshold = (vectorCosineHighThreshold > 0 && vectorCosineHighThreshold <= 1.0d)
                    ? vectorCosineHighThreshold : 0.88d;
            vectorCosineMediumThreshold = (vectorCosineMediumThreshold > 0 && vectorCosineMediumThreshold < vectorCosineHighThreshold)
                    ? vectorCosineMediumThreshold : 0.78d;
        }

        public static PipelineGovernance defaults() {
            return new PipelineGovernance(50, 1000L, 5, 200, 30, 1200, 6, 0.88d, 0.78d, false);
        }
    }
}
