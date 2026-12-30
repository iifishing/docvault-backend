package com.xddcodec.fs.file.dlp;

import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Deterministic, zero-latency Layer-2 heuristic context disambiguator.
 * <p>
 * Filters out documentation examples (e.g., AWS official {@code AKIAIOSFODNN7EXAMPLE},
 * {@code sk-your_api_key_here}, {@code .env.example} templates, {@code placeholder}/{@code mock}/{@code dummy}
 * tokens, repetitive dummy sequences) while preserving high recall on genuine production credentials.
 */
@Component
public class HeuristicDlpDisambiguator implements DlpContextDisambiguator {

    private static final Set<String> KNOWN_PUBLIC_EXAMPLES = Set.of(
            "akiaiosfodnn7example",
            "wjalrxutnfemi/k7mdeng/bpxrficyexamplekey",
            "akia0000000000000000",
            "akia1111111111111111",
            "akia1234567890123456",
            "ltai5texample00000000000",
            "ltai0000000000000000"
    );

    private static final List<String> TOKEN_PLACEHOLDER_MARKERS = List.of(
            "example", "sample", "placeholder", "your_", "your-", "my_key", "my-key",
            "dummy", "fake", "mock", "test_key", "test-key", "demo", "changeme",
            "replace_me", "replace-me", "replace_with", "insert_", "enter_", "put_your",
            "xxxx", "yyyy", "zzzz", "000000", "111111", "12345678", "abcdefg",
            "****", "<your", "${", "{{", "todo", "redacted", "masked", "sandbox"
    );

    private static final List<String> CONTEXT_EXAMPLE_MARKERS = List.of(
            "示例", "样例", "占位", "演示", "测试用", "模板", "假数据", "仅作参考", "请替换",
            "example", "sample", "placeholder", "template", "dummy", "mock", "fake",
            "for illustration", "for testing", "do not use in prod", "replace with your",
            "documentation", "demo only", "tutorial", "unit test"
    );

    private static final List<String> DOC_OR_TEMPLATE_FILE_MARKERS = List.of(
            ".example", ".sample", ".template", ".dist", "readme", "example", "sample", "mock", "fixture", "demo"
    );

    private static final Pattern REPEATED_CHAR_PATTERN = Pattern.compile("(.)\\1{5,}");
    private static final Pattern TEMPLATE_BRACKET_PATTERN = Pattern.compile(".*(<[A-Za-z0-9_\\-]+>|\\$\\{[^}]+\\}|\\{\\{[^}]+\\}\\}).*");

    @Override
    public DisambiguationDecision evaluate(DlpCandidate candidate) {
        String raw = candidate.rawValue() == null ? "" : candidate.rawValue().trim();
        String rawLower = raw.toLowerCase(Locale.ROOT);
        String ctxLower = candidate.contextWindow() == null ? "" : candidate.contextWindow().toLowerCase(Locale.ROOT);
        String fileLower = candidate.fileName() == null ? "" : candidate.fileName().toLowerCase(Locale.ROOT);

        // 1. Exact known public documentation example credentials
        if (KNOWN_PUBLIC_EXAMPLES.contains(rawLower)) {
            return new DisambiguationDecision(false, 0.99, "HEURISTIC",
                    "命中公开官方文档示例凭据白名单（如 AWS/Alibaba 官方示例 Key）");
        }

        // 2. Template variable syntax like ${DB_PASS}, {{SECRET}}, <YOUR_TOKEN>
        if (TEMPLATE_BRACKET_PATTERN.matcher(raw).matches()) {
            return new DisambiguationDecision(false, 0.97, "HEURISTIC",
                    "命中配置占位模板变量语法（${...} / {{...}} / <...>）");
        }

        // 3. Placeholder keywords directly inside the candidate token
        for (String marker : TOKEN_PLACEHOLDER_MARKERS) {
            if (rawLower.contains(marker)) {
                return new DisambiguationDecision(false, 0.95, "HEURISTIC",
                        "候选凭据本身包含占位/示例词（" + marker + "）");
            }
        }

        // 4. Trivial repetitive characters (e.g. sk-aaaaaaaaaaaaaaa / 11111111111)
        if (REPEATED_CHAR_PATTERN.matcher(raw).find()) {
            return new DisambiguationDecision(false, 0.94, "HEURISTIC",
                    "候选凭据包含连续重复占位字符");
        }

        // 5. Connection string with dummy/localhost password
        if ("CONNECTION_STRING".equals(candidate.ruleType())) {
            if (rawLower.contains("localhost") || rawLower.contains("127.0.0.1")) {
                if (containsAny(rawLower, List.of("root:root@", "user:pass@", "username:password@", "test:test@", "admin:admin@", ":password@", ":changeme@", ":your_password@"))) {
                    return new DisambiguationDecision(false, 0.92, "HEURISTIC",
                            "本地开发默认占位连接串（localhost + 默认/示例口令）");
                }
            }
            if (containsAny(ctxLower, CONTEXT_EXAMPLE_MARKERS) && isDocOrTemplateFile(fileLower)) {
                return new DisambiguationDecision(false, 0.88, "HEURISTIC",
                        "示例模板文档中的演示连接串");
            }
            return new DisambiguationDecision(true, 0.93, "HEURISTIC",
                    "包含非占位凭据的数据库连接串");
        }

        // 6. PEM private key block: only allow if explicitly marked placeholder/ellipses
        if ("PRIVATE_KEY".equals(candidate.ruleType())) {
            if (ctxLower.contains("...") || ctxLower.contains("example") || ctxLower.contains("placeholder") || ctxLower.contains("示例")) {
                return new DisambiguationDecision(false, 0.86, "HEURISTIC",
                        "文档示例私钥片段（含省略号或示例说明）");
            }
            return new DisambiguationDecision(true, 0.98, "HEURISTIC",
                    "检测到真实 PEM 私钥内容块");
        }

        // 7. PII (Chinese ID Card / Mobile Phone): filter out explicit mock/sample doc lines
        if ("PII_ID_CARD".equals(candidate.ruleType()) || "PII_PHONE".equals(candidate.ruleType())) {
            if (containsAny(ctxLower, CONTEXT_EXAMPLE_MARKERS) || rawLower.endsWith("0000") || rawLower.endsWith("1234")) {
                return new DisambiguationDecision(false, 0.90, "HEURISTIC",
                        "上下文标明为脱敏/测试示例隐私号段");
            }
            return new DisambiguationDecision(true, 0.91, "HEURISTIC",
                    "命中真实格式隐私信息且上下文无示例标记");
        }

        // 8. Prefix-matched secrets & High-Entropy secrets: evaluate context + entropy + filename
        boolean hasExampleContext = containsAny(ctxLower, CONTEXT_EXAMPLE_MARKERS);
        boolean isTemplateFile = isDocOrTemplateFile(fileLower);

        if (hasExampleContext && (isTemplateFile || candidate.entropy() < 4.55d)) {
            return new DisambiguationDecision(false, 0.88, "HEURISTIC",
                    "上下文明确标注为文档示例/测试占位符");
        }

        // Prefix keys with abnormally low character entropy (e.g. sk-ababababababab)
        if ("PREFIX_SECRET".equals(candidate.ruleType()) && candidate.entropy() < 2.8d) {
            return new DisambiguationDecision(false, 0.87, "HEURISTIC",
                    String.format(Locale.ROOT, "前缀命中但信息熵过低（H=%.2f），判定为非真实随机密钥", candidate.entropy()));
        }

        // High-entropy fallback: require assignment/secret context if it's in a doc file
        if ("HIGH_ENTROPY".equals(candidate.ruleType()) && hasExampleContext) {
            return new DisambiguationDecision(false, 0.85, "HEURISTIC",
                    "高熵字符串出现在示例/模板语境中，判定为误报");
        }

        return new DisambiguationDecision(true, 0.92, "HEURISTIC",
                String.format(Locale.ROOT, "确认为高危真实敏感信息（rule=%s, H=%.2f）", candidate.ruleName(), candidate.entropy()));
    }

    private static boolean isDocOrTemplateFile(String fileLower) {
        return containsAny(fileLower, DOC_OR_TEMPLATE_FILE_MARKERS);
    }

    private static boolean containsAny(String haystack, List<String> needles) {
        if (haystack == null || haystack.isEmpty()) {
            return false;
        }
        for (String needle : needles) {
            if (haystack.contains(needle)) {
                return true;
            }
        }
        return false;
    }
}
