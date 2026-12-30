package com.xddcodec.fs.file.dlp;

import com.xddcodec.fs.framework.nacos.DocVaultGovernanceProperties;

import java.time.Instant;
import java.util.List;

/**
 * Immutable snapshot of compiled DLP automata and thresholds swapped atomically on Nacos hot-reload.
 */
public record CompiledDlpRuleSet(
        long ruleVersion,
        Instant compiledAt,
        boolean enabled,
        double entropyThreshold,
        boolean llmDisambiguationEnabled,
        List<String> blockedPrefixes,
        List<String> sensitiveKeywords,
        AhoCorasickAutomaton prefixAutomaton,
        AhoCorasickAutomaton keywordAutomaton
) {

    public static CompiledDlpRuleSet compile(long version, DocVaultGovernanceProperties.ShareGovernance shareGovernance) {
        DocVaultGovernanceProperties.ShareGovernance safe = shareGovernance != null
                ? shareGovernance
                : DocVaultGovernanceProperties.ShareGovernance.defaults();
        List<String> prefixes = List.copyOf(safe.dlpBlockedPrefixes());
        List<String> keywords = List.copyOf(safe.dlpSensitiveKeywords());

        return new CompiledDlpRuleSet(
                version,
                Instant.now(),
                safe.dlpScanEnabled(),
                safe.dlpEntropyThreshold(),
                safe.dlpLlmDisambiguationEnabled(),
                prefixes,
                keywords,
                AhoCorasickAutomaton.build(prefixes, false),
                AhoCorasickAutomaton.build(keywords, true)
        );
    }
}
