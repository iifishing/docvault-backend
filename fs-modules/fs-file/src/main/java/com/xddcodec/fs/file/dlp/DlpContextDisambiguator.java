package com.xddcodec.fs.file.dlp;

/**
 * Layer-2 context disambiguator distinguishing real production secrets from
 * documentation examples, test stubs, and placeholder templates.
 */
public interface DlpContextDisambiguator {

    DisambiguationDecision evaluate(DlpCandidate candidate);

    record DlpCandidate(
            String fileName,
            String ruleType,
            String ruleName,
            String rawValue,
            String maskedSnippet,
            String contextWindow,
            double entropy
    ) {
    }

    record DisambiguationDecision(
            boolean realSecret,
            double confidence,
            String source,
            String reason
    ) {
    }
}
