package com.xddcodec.fs.file.dlp;

import java.util.List;

/**
 * 外链 AI DLP 双层扫描结构化结果视图（所有敏感片段强制脱敏，永不返回明文密钥）
 */
public record DlpScanResultVO(
        boolean blocked,
        String riskLevel,
        long ruleVersion,
        boolean dlpEnabled,
        int scannedFiles,
        int layer1CandidateCount,
        int confirmedFindingCount,
        int filteredFalsePositiveCount,
        long elapsedMs,
        List<DlpFindingItem> findings
) {

    public record DlpFindingItem(
            String fileId,
            String fileName,
            String ruleType,
            String ruleName,
            String maskedSnippet,
            double entropy,
            boolean realSecret,
            double confidence,
            String disambiguationSource,
            String reason
    ) {
    }
}
