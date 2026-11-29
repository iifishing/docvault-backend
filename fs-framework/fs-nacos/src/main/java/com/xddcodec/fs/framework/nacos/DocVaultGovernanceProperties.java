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
            List<String> dlpBlockedPrefixes
    ) {
        public ShareGovernance {
            dlpBlockedPrefixes = dlpBlockedPrefixes != null
                    ? List.copyOf(dlpBlockedPrefixes)
                    : List.of("AKIA", "LTAI", "sk-");
        }

        public static ShareGovernance defaults() {
            return new ShareGovernance(5, true, 4.2d, List.of("AKIA", "LTAI", "sk-"));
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
