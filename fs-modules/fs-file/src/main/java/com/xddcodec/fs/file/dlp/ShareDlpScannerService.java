package com.xddcodec.fs.file.dlp;

import com.mybatisflex.core.query.QueryWrapper;
import com.xddcodec.fs.file.domain.FileDocumentMeta;
import com.xddcodec.fs.file.domain.FileInfo;
import com.xddcodec.fs.file.mapper.FileDocumentMetaMapper;
import com.xddcodec.fs.file.service.FileInfoService;
import com.xddcodec.fs.file.util.FileTreePathHelper;
import com.xddcodec.fs.framework.common.exception.BusinessException;
import com.xddcodec.fs.storage.facade.StorageServiceFacade;
import com.xddcodec.fs.storage.plugin.core.IStorageOperationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.xddcodec.fs.file.domain.table.FileInfoTableDef.FILE_INFO;

/**
 * Two-layer AI DLP guard protecting public share creation against credential & PII leakage.
 * <p>
 * Layer 1 (sub-millisecond local scan): Lock-free Nacos hot-reloaded {@link AhoCorasickAutomaton}
 * + regex (PEM private keys, DB connection strings, GB 11643-1999 checksummed Chinese ID cards,
 * mobile phones) + Shannon information entropy on secret assignments.<br>
 * Layer 2 (context disambiguation): {@link DlpContextDisambiguator} filters documentation examples
 * and placeholders so false positives drop dramatically without missing genuine credentials.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ShareDlpScannerService {

    private static final int MAX_FILES_PER_SHARE_SCAN = 20;
    private static final int MAX_SCAN_BYTES_PER_FILE = 256 * 1024;
    private static final int CONTEXT_RADIUS = 80;

    private static final Set<String> BINARY_SKIP_EXTENSIONS = Set.of(
            "jpg", "jpeg", "png", "gif", "webp", "bmp", "ico", "svg", "tif", "tiff",
            "mp4", "mkv", "avi", "mov", "wmv", "flv", "webm",
            "mp3", "wav", "flac", "aac", "ogg", "m4a",
            "zip", "rar", "7z", "tar", "gz", "bz2", "xz",
            "exe", "dll", "so", "dylib", "class", "jar", "war", "bin", "iso", "dmg", "woff", "woff2", "ttf"
    );

    // Token characters allowed after an AC-matched prefix (e.g. AKIA..., LTAI..., sk-...)
    private static final Pattern SECRET_ASSIGNMENT_PATTERN = Pattern.compile(
            "(?i)(?:api[_-]?key|secret[_-]?key|access[_-]?key|access[_-]?secret|client[_-]?secret|private[_-]?key|password|passwd|pwd|token|auth[_-]?secret|bearer)[\"']?\\s*[:=]\\s*[\"']?([^\\s\"'`,;]{16,128})[\"']?"
    );
    private static final Pattern CONN_STRING_PATTERN = Pattern.compile(
            "(?i)((?:jdbc:mysql|jdbc:postgresql|mysql|postgres|postgresql|redis|rediss|mongodb|mongodb\\+srv|amqp)://[^\\s\"'<>]{8,220})"
    );
    private static final Pattern PEM_PRIVATE_KEY_PATTERN = Pattern.compile(
            "-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----[\\s\\S]{0,600}"
    );
    private static final Pattern CHINESE_ID_CARD_PATTERN = Pattern.compile(
            "(?<![0-9A-Za-z])([1-9]\\d{5}(?:19|20)\\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\\d|3[01])\\d{3}[0-9Xx])(?![0-9A-Za-z])"
    );
    private static final Pattern CHINESE_MOBILE_PATTERN = Pattern.compile(
            "(?<![0-9])(1[3-9]\\d{9})(?![0-9])"
    );
    private static final List<String> PHONE_CONTEXT_HINTS = List.of(
            "phone", "mobile", "tel", "contact", "手机", "电话", "联系方式", "客户", "联系人"
    );

    private static final int[] ID_CARD_WEIGHTS = {7, 9, 10, 5, 8, 4, 2, 1, 6, 3, 7, 9, 10, 5, 8, 4, 2};
    private static final char[] ID_CARD_CHECKSUMS = {'1', '0', 'X', '9', '8', '7', '6', '5', '4', '3', '2'};

    private final DlpRuleManager ruleManager;
    private final DlpContextDisambiguator disambiguator;
    private final FileInfoService fileInfoService;
    private final StorageServiceFacade storageServiceFacade;
    private final ObjectProvider<FileDocumentMetaMapper> documentMetaMapperProvider;
    private final ObjectProvider<PlatformTransactionManager> transactionManagerProvider;
    private final ObjectMapper objectMapper;

    /**
     * Enforces DLP policy before creating a public share. Throws HTTP 422 {@link BusinessException}
     * with masked finding details when confirmed sensitive credentials/PII are detected.
     */
    public DlpScanResultVO assertSafeForPublicShare(List<FileInfo> authorizedFiles) {
        DlpScanResultVO result = scanFiles(authorizedFiles, false, true);
        if (result.blocked()) {
            DlpScanResultVO.DlpFindingItem first = result.findings().stream()
                    .filter(DlpScanResultVO.DlpFindingItem::realSecret)
                    .findFirst()
                    .orElse(result.findings().getFirst());
            throw new BusinessException(422, String.format(
                    "外链安全护栏拦截（DLP v%d）：文件 [%s] 检出高危敏感信息（规则：%s，脱敏片段：%s），共 %d 处风险，已阻断公开分享。",
                    result.ruleVersion(),
                    first.fileName(),
                    first.ruleName(),
                    first.maskedSnippet(),
                    result.confirmedFindingCount()
            ));
        }
        return result;
    }

    /**
     * Scans a list of files/folders (bounded expansion via tree_path) and optionally persists
     * masked audit metadata into {@code file_document_meta}.
     */
    public DlpScanResultVO scanFiles(List<FileInfo> rootFiles, boolean bypassDisambiguation, boolean persistMeta) {
        long startNs = System.nanoTime();
        CompiledDlpRuleSet rules = ruleManager.getActiveRuleSet();
        if (!rules.enabled()) {
            return new DlpScanResultVO(false, "NONE", rules.ruleVersion(), false, 0, 0, 0, 0, 0L, List.of());
        }

        List<FileInfo> scannableFiles = expandScannableFiles(rootFiles);
        List<DlpScanResultVO.DlpFindingItem> allFindings = new ArrayList<>();
        int totalLayer1 = 0;
        int totalConfirmed = 0;
        int totalFiltered = 0;

        for (FileInfo file : scannableFiles) {
            String text = extractTextContent(file);
            if (text == null || text.isBlank()) {
                continue;
            }
            FileScanOutcome outcome = scanSingleText(file.getId(), file.getDisplayName(), text, rules, bypassDisambiguation);
            allFindings.addAll(outcome.findings());
            totalLayer1 += outcome.layer1Candidates();
            totalConfirmed += outcome.confirmedCount();
            totalFiltered += outcome.filteredCount();

            if (persistMeta) {
                persistDocumentMetaBestEffort(file, outcome);
            }
        }

        boolean blocked = totalConfirmed > 0;
        String riskLevel = resolveRiskLevel(totalConfirmed, totalFiltered);
        long elapsedMs = Math.max(0L, (System.nanoTime() - startNs) / 1_000_000L);
        return new DlpScanResultVO(
                blocked,
                riskLevel,
                rules.ruleVersion(),
                true,
                scannableFiles.size(),
                totalLayer1,
                totalConfirmed,
                totalFiltered,
                elapsedMs,
                List.copyOf(allFindings)
        );
    }

    /**
     * Scans raw sample text directly (for preflight checks, Nacos hot-reload probes, and accuracy benchmarks).
     */
    public DlpScanResultVO scanSampleText(String fileName, String sampleText, boolean bypassDisambiguation) {
        long startNs = System.nanoTime();
        CompiledDlpRuleSet rules = ruleManager.getActiveRuleSet();
        if (!rules.enabled()) {
            return new DlpScanResultVO(false, "NONE", rules.ruleVersion(), false, 0, 0, 0, 0, 0L, List.of());
        }
        String safeName = (fileName == null || fileName.isBlank()) ? "sample.txt" : fileName;
        String safeText = sampleText == null ? "" : sampleText;
        FileScanOutcome outcome = scanSingleText("sample", safeName, safeText, rules, bypassDisambiguation);
        boolean blocked = outcome.confirmedCount() > 0;
        String riskLevel = resolveRiskLevel(outcome.confirmedCount(), outcome.filteredCount());
        long elapsedMs = Math.max(0L, (System.nanoTime() - startNs) / 1_000_000L);
        return new DlpScanResultVO(
                blocked,
                riskLevel,
                rules.ruleVersion(),
                true,
                1,
                outcome.layer1Candidates(),
                outcome.confirmedCount(),
                outcome.filteredCount(),
                elapsedMs,
                outcome.findings()
        );
    }

    private FileScanOutcome scanSingleText(
            String fileId,
            String fileName,
            String text,
            CompiledDlpRuleSet rules,
            boolean bypassDisambiguation
    ) {
        // Deduplicate candidates by normalized raw value so one secret isn't double-counted by multiple rules
        Map<String, DlpContextDisambiguator.DlpCandidate> candidateMap = new LinkedHashMap<>();

        // 1A. Aho-Corasick blocked prefixes (case-sensitive, e.g., AKIA, LTAI, sk-, DOCVAULT_SECRET_)
        for (AhoCorasickAutomaton.Match match : rules.prefixAutomaton().search(text)) {
            if (!isTokenBoundaryBefore(text, match.start())) {
                continue;
            }
            String token = extractTokenFrom(text, match.start(), 128);
            // Ignore trivially short fragments (just the prefix itself without secret body)
            if (token.length() < match.pattern().length() + 8) {
                continue;
            }
            double entropy = ShannonEntropyCalculator.calculate(token);
            String context = extractContextWindow(text, match.start(), match.start() + token.length());
            candidateMap.putIfAbsent(token, new DlpContextDisambiguator.DlpCandidate(
                    fileName,
                    "PREFIX_SECRET",
                    "AC_PREFIX:" + match.pattern(),
                    token,
                    ShannonEntropyCalculator.maskSecret(token),
                    context,
                    entropy
            ));
        }

        // 1B. Aho-Corasick sensitive keywords -> trigger PEM private key or connection string extraction
        List<AhoCorasickAutomaton.Match> kwMatches = rules.keywordAutomaton().search(text);
        if (!kwMatches.isEmpty()) {
            Matcher pemMatcher = PEM_PRIVATE_KEY_PATTERN.matcher(text);
            while (pemMatcher.find()) {
                String block = pemMatcher.group();
                String key = "PEM:" + pemMatcher.start();
                candidateMap.putIfAbsent(key, new DlpContextDisambiguator.DlpCandidate(
                        fileName,
                        "PRIVATE_KEY",
                        "AC_KEYWORD:PEM_PRIVATE_KEY",
                        block,
                        "-----BEGIN PRIVATE KEY-----[MASKED]",
                        extractContextWindow(text, pemMatcher.start(), pemMatcher.end()),
                        ShannonEntropyCalculator.calculate(block)
                ));
            }
            Matcher connMatcher = CONN_STRING_PATTERN.matcher(text);
            while (connMatcher.find()) {
                String uri = connMatcher.group(1);
                // Only flag connection strings that carry credentials (user:pass@host or password=...)
                if (uri.contains("@") || uri.toLowerCase(Locale.ROOT).contains("password=")) {
                    candidateMap.putIfAbsent(uri, new DlpContextDisambiguator.DlpCandidate(
                            fileName,
                            "CONNECTION_STRING",
                            "AC_KEYWORD:DB_URI_CREDENTIAL",
                            uri,
                            ShannonEntropyCalculator.maskSecret(uri),
                            extractContextWindow(text, connMatcher.start(), connMatcher.end()),
                            ShannonEntropyCalculator.calculate(uri)
                    ));
                }
            }
        }

        // 1C. Structured PII: GB 11643-1999 checksummed 18-digit Chinese ID card
        Matcher idMatcher = CHINESE_ID_CARD_PATTERN.matcher(text);
        while (idMatcher.find()) {
            String idCard = idMatcher.group(1);
            if (isValidChineseIdCard(idCard)) {
                candidateMap.putIfAbsent(idCard, new DlpContextDisambiguator.DlpCandidate(
                        fileName,
                        "PII_ID_CARD",
                        "REGEX:CN_ID_CARD_CHECKSUM",
                        idCard,
                        ShannonEntropyCalculator.maskSecret(idCard),
                        extractContextWindow(text, idMatcher.start(), idMatcher.end()),
                        ShannonEntropyCalculator.calculate(idCard)
                ));
            }
        }

        // 1D. Structured PII: Chinese mobile phone (only when contextualized by phone/contact hint to curb order-id noise)
        Matcher phoneMatcher = CHINESE_MOBILE_PATTERN.matcher(text);
        while (phoneMatcher.find()) {
            String phone = phoneMatcher.group(1);
            String ctx = extractContextWindow(text, phoneMatcher.start(), phoneMatcher.end());
            if (containsAnyIgnoreCase(ctx, PHONE_CONTEXT_HINTS)) {
                candidateMap.putIfAbsent(phone, new DlpContextDisambiguator.DlpCandidate(
                        fileName,
                        "PII_PHONE",
                        "REGEX:CN_MOBILE_PHONE",
                        phone,
                        ShannonEntropyCalculator.maskSecret(phone),
                        ctx,
                        ShannonEntropyCalculator.calculate(phone)
                ));
            }
        }

        // 1E. Shannon Information Entropy scan on secret-like assignment RHS tokens
        Matcher assignMatcher = SECRET_ASSIGNMENT_PATTERN.matcher(text);
        while (assignMatcher.find()) {
            String value = assignMatcher.group(1);
            if (candidateMap.containsKey(value) || value.startsWith("http://") || value.startsWith("https://")) {
                continue;
            }
            double entropy = ShannonEntropyCalculator.calculate(value);
            if (entropy >= rules.entropyThreshold()) {
                candidateMap.putIfAbsent(value, new DlpContextDisambiguator.DlpCandidate(
                        fileName,
                        "HIGH_ENTROPY",
                        String.format(Locale.ROOT, "ENTROPY>=%.2f", rules.entropyThreshold()),
                        value,
                        ShannonEntropyCalculator.maskSecret(value),
                        extractContextWindow(text, assignMatcher.start(), assignMatcher.end()),
                        entropy
                ));
            }
        }

        // Layer 2: Disambiguate each candidate (unless explicitly bypassed for benchmark comparison)
        List<DlpScanResultVO.DlpFindingItem> findings = new ArrayList<>();
        int confirmed = 0;
        int filtered = 0;
        boolean runDisambiguation = !bypassDisambiguation && rules.llmDisambiguationEnabled();

        for (DlpContextDisambiguator.DlpCandidate candidate : candidateMap.values()) {
            DlpContextDisambiguator.DisambiguationDecision decision;
            if (runDisambiguation) {
                decision = disambiguator.evaluate(candidate);
            } else {
                decision = new DlpContextDisambiguator.DisambiguationDecision(
                        true, 1.0, "LAYER1_ONLY", "仅启用第一层规则与香农熵粗扫"
                );
            }

            if (decision.realSecret()) {
                confirmed++;
            } else {
                filtered++;
            }

            findings.add(new DlpScanResultVO.DlpFindingItem(
                    fileId,
                    fileName,
                    candidate.ruleType(),
                    candidate.ruleName(),
                    candidate.maskedSnippet(),
                    Math.round(candidate.entropy() * 100.0d) / 100.0d,
                    decision.realSecret(),
                    decision.confidence(),
                    decision.source(),
                    decision.reason()
            ));
        }

        return new FileScanOutcome(candidateMap.size(), confirmed, filtered, List.copyOf(findings));
    }

    private List<FileInfo> expandScannableFiles(List<FileInfo> rootFiles) {
        if (rootFiles == null || rootFiles.isEmpty()) {
            return List.of();
        }
        List<FileInfo> collected = new ArrayList<>();
        Set<String> seenIds = new HashSet<>();

        for (FileInfo item : rootFiles) {
            if (item == null || collected.size() >= MAX_FILES_PER_SHARE_SCAN) {
                break;
            }
            if (!Boolean.TRUE.equals(item.getIsDir())) {
                if (isScannableFile(item) && seenIds.add(item.getId())) {
                    collected.add(item);
                }
            } else if (!FileTreePathHelper.isUninitialized(item.getTreePath())) {
                // O(1) materialized-path prefix expansion bounded to MAX_FILES_PER_SHARE_SCAN
                List<FileInfo> descendants = fileInfoService.list(new QueryWrapper()
                        .where(FILE_INFO.WORKSPACE_ID.eq(item.getWorkspaceId()))
                        .and(FILE_INFO.IS_DELETED.eq(false))
                        .and(FILE_INFO.IS_DIR.eq(false))
                        .and(FILE_INFO.TREE_PATH.likeRight(item.getTreePath()))
                        .limit(MAX_FILES_PER_SHARE_SCAN));
                for (FileInfo child : descendants) {
                    if (collected.size() >= MAX_FILES_PER_SHARE_SCAN) {
                        break;
                    }
                    if (isScannableFile(child) && seenIds.add(child.getId())) {
                        collected.add(child);
                    }
                }
            }
        }
        return collected;
    }

    private boolean isScannableFile(FileInfo file) {
        if (file == null || Boolean.TRUE.equals(file.getIsDir())) {
            return false;
        }
        String suffix = file.getSuffix() != null ? file.getSuffix().toLowerCase(Locale.ROOT) : "";
        if (BINARY_SKIP_EXTENSIONS.contains(suffix)) {
            return false;
        }
        return file.getObjectKey() != null && !file.getObjectKey().isBlank();
    }

    private String extractTextContent(FileInfo file) {
        try {
            IStorageOperationService storage = storageServiceFacade.getStorageService(file.getStoragePlatformSettingId());
            if (storage == null || !storage.isFileExist(file.getObjectKey())) {
                return "";
            }
            try (InputStream in = storage.downloadFile(file.getObjectKey())) {
                byte[] sample = readUpTo(in, MAX_SCAN_BYTES_PER_FILE);
                if (sample.length == 0 || looksLikeBinary(sample)) {
                    return "";
                }
                return new String(sample, StandardCharsets.UTF_8);
            }
        } catch (Exception ex) {
            log.warn("[DlpScanner] Failed to read fileId={} ({}) for DLP scan: {}",
                    file.getId(), file.getDisplayName(), ex.getMessage());
            return "";
        }
    }

    private void persistDocumentMetaBestEffort(FileInfo file, FileScanOutcome outcome) {
        FileDocumentMetaMapper mapper = documentMetaMapperProvider.getIfAvailable();
        if (mapper == null || file == null || file.getId() == null) {
            return;
        }
        Runnable writeOp = () -> {
            String riskLevel = resolveRiskLevel(outcome.confirmedCount(), outcome.filteredCount());
            String findingsJson = objectMapper.writeValueAsString(outcome.findings());
            LocalDateTime now = LocalDateTime.now();

            FileDocumentMeta existing = mapper.selectOneById(file.getId());
            if (existing == null) {
                FileDocumentMeta meta = new FileDocumentMeta();
                meta.setFileId(file.getId());
                meta.setWorkspaceId(file.getWorkspaceId() != null ? file.getWorkspaceId() : "default");
                meta.setContentMd5(file.getContentMd5());
                meta.setDlpRiskLevel(riskLevel);
                meta.setDlpFindingsJson(findingsJson);
                meta.setDlpScannedAt(now);
                meta.setCreateTime(now);
                meta.setUpdateTime(now);
                mapper.insertSelective(meta);
            } else {
                existing.setContentMd5(file.getContentMd5());
                existing.setDlpRiskLevel(riskLevel);
                existing.setDlpFindingsJson(findingsJson);
                existing.setDlpScannedAt(now);
                existing.setUpdateTime(now);
                mapper.update(existing);
            }
        };
        try {
            // 独立 REQUIRES_NEW 事务落盘安全审计记录，避免 createShare 抛出 422 拦截异常时联动回滚 DLP 审计明细
            PlatformTransactionManager txManager = transactionManagerProvider.getIfAvailable();
            if (txManager != null) {
                TransactionTemplate txTemplate = new TransactionTemplate(txManager);
                txTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
                txTemplate.executeWithoutResult(status -> writeOp.run());
            } else {
                writeOp.run();
            }
        } catch (Exception ex) {
            log.debug("[DlpScanner] Failed to persist file_document_meta for fileId={}: {}", file.getId(), ex.getMessage());
        }
    }

    public static boolean isValidChineseIdCard(String idCard) {
        if (idCard == null || idCard.length() != 18) {
            return false;
        }
        int sum = 0;
        for (int i = 0; i < 17; i++) {
            char ch = idCard.charAt(i);
            if (ch < '0' || ch > '9') {
                return false;
            }
            sum += (ch - '0') * ID_CARD_WEIGHTS[i];
        }
        char expected = ID_CARD_CHECKSUMS[sum % 11];
        return Character.toUpperCase(idCard.charAt(17)) == expected;
    }

    private static boolean isTokenBoundaryBefore(String text, int start) {
        if (start <= 0) {
            return true;
        }
        char prev = text.charAt(start - 1);
        return !(Character.isLetterOrDigit(prev) || prev == '_');
    }

    private static String extractTokenFrom(String text, int start, int maxLen) {
        int end = start;
        int limit = Math.min(text.length(), start + maxLen);
        while (end < limit) {
            char ch = text.charAt(end);
            if (Character.isWhitespace(ch) || ch == '"' || ch == '\'' || ch == ',' || ch == ';' || ch == ')' || ch == ']' || ch == '}') {
                break;
            }
            end++;
        }
        return text.substring(start, end);
    }

    private static String extractContextWindow(String text, int start, int end) {
        int from = Math.max(0, start - CONTEXT_RADIUS);
        int to = Math.min(text.length(), end + CONTEXT_RADIUS);
        return text.substring(from, to).replace('\r', ' ').replace('\n', ' ');
    }

    private static byte[] readUpTo(InputStream in, int maxBytes) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(8192, maxBytes));
        byte[] buf = new byte[8192];
        int remaining = maxBytes;
        while (remaining > 0) {
            int n = in.read(buf, 0, Math.min(buf.length, remaining));
            if (n < 0) {
                break;
            }
            out.write(buf, 0, n);
            remaining -= n;
        }
        return out.toByteArray();
    }

    private static boolean looksLikeBinary(byte[] bytes) {
        int checkLen = Math.min(bytes.length, 1024);
        int nullBytes = 0;
        for (int i = 0; i < checkLen; i++) {
            if (bytes[i] == 0) {
                nullBytes++;
                if (nullBytes > 2) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean containsAnyIgnoreCase(String text, List<String> hints) {
        String lower = text.toLowerCase(Locale.ROOT);
        for (String hint : hints) {
            if (lower.contains(hint)) {
                return true;
            }
        }
        return false;
    }

    private static String resolveRiskLevel(int confirmed, int filtered) {
        if (confirmed > 0) {
            return "BLOCKED";
        }
        if (filtered > 0) {
            return "LOW";
        }
        return "NONE";
    }

    private record FileScanOutcome(
            int layer1Candidates,
            int confirmedCount,
            int filteredCount,
            List<DlpScanResultVO.DlpFindingItem> findings
    ) {
    }
}
