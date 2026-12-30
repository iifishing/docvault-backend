package com.xddcodec.fs.framework.nacos;

import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Safe YAML parser converting raw Nacos configuration text into an immutable
 * {@link DocVaultGovernanceProperties} snapshot with partial-override fallback.
 */
public final class DocVaultGovernanceYamlParser {

    private DocVaultGovernanceYamlParser() {
    }

    public static DocVaultGovernanceProperties parse(String yamlContent) {
        if (yamlContent == null || yamlContent.isBlank()) {
            return DocVaultGovernanceProperties.defaults();
        }

        LoaderOptions options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        Yaml yaml = new Yaml(new SafeConstructor(options));
        Object loaded = yaml.load(yamlContent);
        if (loaded == null) {
            return DocVaultGovernanceProperties.defaults();
        }
        if (!(loaded instanceof Map<?, ?> rootMap)) {
            throw new IllegalArgumentException("Governance YAML root must be a mapping object, got: " + loaded.getClass().getSimpleName());
        }

        DocVaultGovernanceProperties defaults = DocVaultGovernanceProperties.defaults();

        Map<?, ?> transferMap = asSection(rootMap, "transfer");
        var transferDefaults = defaults.transfer();
        var transfer = new DocVaultGovernanceProperties.TransferGovernance(
                asInt(transferMap, "chunkSizeMb", transferDefaults.chunkSizeMb()),
                asInt(transferMap, "orphanExpireHours", transferDefaults.orphanExpireHours()),
                asBoolean(transferMap, "bloomFilterEnabled", transferDefaults.bloomFilterEnabled())
        );

        Map<?, ?> quotaMap = asSection(rootMap, "quota");
        var quotaDefaults = defaults.quota();
        var quota = new DocVaultGovernanceProperties.QuotaGovernance(
                asLong(quotaMap, "defaultStorageBytes", quotaDefaults.defaultStorageBytes()),
                asLong(quotaMap, "defaultMonthlyTokens", quotaDefaults.defaultMonthlyTokens())
        );

        Map<?, ?> shareMap = asSection(rootMap, "share");
        var shareDefaults = defaults.share();
        var share = new DocVaultGovernanceProperties.ShareGovernance(
                asInt(shareMap, "verifyCodeMaxAttemptsPerMin", shareDefaults.verifyCodeMaxAttemptsPerMin()),
                asBoolean(shareMap, "dlpScanEnabled", shareDefaults.dlpScanEnabled()),
                asDouble(shareMap, "dlpEntropyThreshold", shareDefaults.dlpEntropyThreshold()),
                asStringList(shareMap, "dlpBlockedPrefixes", shareDefaults.dlpBlockedPrefixes()),
                asStringList(shareMap, "dlpSensitiveKeywords", shareDefaults.dlpSensitiveKeywords()),
                asBoolean(shareMap, "dlpLlmDisambiguationEnabled", shareDefaults.dlpLlmDisambiguationEnabled()),
                asInt(shareMap, "shareCacheLocalTtlSeconds", shareDefaults.shareCacheLocalTtlSeconds())
        );

        Map<?, ?> ragMap = asSection(rootMap, "rag");
        var ragDefaults = defaults.rag();
        var rag = new DocVaultGovernanceProperties.RagGovernance(
                asDouble(ragMap, "bm25Weight", ragDefaults.bm25Weight()),
                asDouble(ragMap, "vectorWeight", ragDefaults.vectorWeight()),
                asDouble(ragMap, "semanticCacheThreshold", ragDefaults.semanticCacheThreshold()),
                asBoolean(ragMap, "llmDegradeToKeywordOnly", ragDefaults.llmDegradeToKeywordOnly()),
                asInt(ragMap, "rrfK", ragDefaults.rrfK()),
                asInt(ragMap, "topK", ragDefaults.topK()),
                asInt(ragMap, "candidateMultiplier", ragDefaults.candidateMultiplier()),
                asBoolean(ragMap, "semanticCacheEnabled", ragDefaults.semanticCacheEnabled()),
                asInt(ragMap, "semanticCacheTtlSeconds", ragDefaults.semanticCacheTtlSeconds()),
                asBoolean(ragMap, "queryRewriteEnabled", ragDefaults.queryRewriteEnabled()),
                asInt(ragMap, "maxSubQueries", ragDefaults.maxSubQueries())
        );

        Map<?, ?> pipelineMap = asSection(rootMap, "pipeline");
        var pipelineDefaults = defaults.pipeline();
        var pipeline = new DocVaultGovernanceProperties.PipelineGovernance(
                asInt(pipelineMap, "outboxBatchSize", pipelineDefaults.outboxBatchSize()),
                asLong(pipelineMap, "outboxPollIntervalMs", pipelineDefaults.outboxPollIntervalMs()),
                asInt(pipelineMap, "outboxMaxRetries", pipelineDefaults.outboxMaxRetries()),
                asInt(pipelineMap, "childChunkTargetTokens", pipelineDefaults.childChunkTargetTokens()),
                asInt(pipelineMap, "childChunkOverlapTokens", pipelineDefaults.childChunkOverlapTokens()),
                asInt(pipelineMap, "parentChunkMaxTokens", pipelineDefaults.parentChunkMaxTokens()),
                asInt(pipelineMap, "simhashHammingThreshold", pipelineDefaults.simhashHammingThreshold()),
                asDouble(pipelineMap, "vectorCosineHighThreshold", pipelineDefaults.vectorCosineHighThreshold()),
                asDouble(pipelineMap, "vectorCosineMediumThreshold", pipelineDefaults.vectorCosineMediumThreshold()),
                asBoolean(pipelineMap, "collectionAutoRenameEnabled", pipelineDefaults.collectionAutoRenameEnabled())
        );

        return new DocVaultGovernanceProperties(transfer, quota, share, rag, pipeline);
    }

    private static Map<?, ?> asSection(Map<?, ?> parent, String key) {
        if (parent == null) {
            return Map.of();
        }
        Object raw = parent.get(key);
        if (raw == null) {
            return Map.of();
        }
        if (raw instanceof Map<?, ?> map) {
            return map;
        }
        throw new IllegalArgumentException("Expected section '" + key + "' to be a YAML mapping");
    }

    private static int asInt(Map<?, ?> map, String key, int defaultValue) {
        Object val = map.get(key);
        if (val == null) {
            return defaultValue;
        }
        if (val instanceof Number number) {
            return number.intValue();
        }
        return Integer.parseInt(val.toString().trim());
    }

    private static long asLong(Map<?, ?> map, String key, long defaultValue) {
        Object val = map.get(key);
        if (val == null) {
            return defaultValue;
        }
        if (val instanceof Number number) {
            return number.longValue();
        }
        return Long.parseLong(val.toString().trim());
    }

    private static double asDouble(Map<?, ?> map, String key, double defaultValue) {
        Object val = map.get(key);
        if (val == null) {
            return defaultValue;
        }
        if (val instanceof Number number) {
            return number.doubleValue();
        }
        return Double.parseDouble(val.toString().trim());
    }

    private static boolean asBoolean(Map<?, ?> map, String key, boolean defaultValue) {
        Object val = map.get(key);
        if (val == null) {
            return defaultValue;
        }
        if (val instanceof Boolean bool) {
            return bool;
        }
        String text = val.toString().trim();
        if ("true".equalsIgnoreCase(text)) {
            return true;
        }
        if ("false".equalsIgnoreCase(text)) {
            return false;
        }
        throw new IllegalArgumentException("Invalid boolean value for '" + key + "': " + val);
    }

    private static List<String> asStringList(Map<?, ?> map, String key, List<String> defaultValue) {
        Object val = map.get(key);
        if (val == null) {
            return defaultValue;
        }
        if (val instanceof List<?> list) {
            List<String> out = new ArrayList<>(list.size());
            for (Object item : list) {
                if (item != null) {
                    String trimmed = item.toString().trim();
                    if (!trimmed.isEmpty()) {
                        out.add(trimmed);
                    }
                }
            }
            return List.copyOf(out);
        }
        throw new IllegalArgumentException("Expected list for '" + key + "'");
    }
}
