package com.xddcodec.fs.framework.nacos;

import java.util.List;

/**
 * Immutable runtime governance snapshot held in an AtomicReference and hot-reloaded from Nacos.
 */
public record DocVaultGovernanceProperties(
        TransferGovernance transfer,
        QuotaGovernance quota,
        ShareGovernance share,
        RagGovernance rag
) {

    public DocVaultGovernanceProperties {
        transfer = transfer != null ? transfer : TransferGovernance.defaults();
        quota = quota != null ? quota : QuotaGovernance.defaults();
        share = share != null ? share : ShareGovernance.defaults();
        rag = rag != null ? rag : RagGovernance.defaults();
    }

    public static DocVaultGovernanceProperties defaults() {
        return new DocVaultGovernanceProperties(
                TransferGovernance.defaults(),
                QuotaGovernance.defaults(),
                ShareGovernance.defaults(),
                RagGovernance.defaults()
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
            boolean llmDegradeToKeywordOnly
    ) {
        public static RagGovernance defaults() {
            return new RagGovernance(0.4d, 0.6d, 0.92d, false);
        }
    }
}
