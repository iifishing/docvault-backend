package com.xddcodec.fs.file.pipeline.dedup;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 64 位 SimHash 文档指纹计算与 4×16-bit 鸽巢分桶工具。
 * <p>
 * 原理说明：
 * <ul>
 *     <li>对中英文混合正文提取带 TF 权重的特征词元（英文词元 + 中文 2-gram / 3-gram，剔除停用词与空白），
 *     用 64 位 FNV-1a + SplitMix64 哈希做符号加权投影生成 64 位指纹；</li>
 *     <li>将 64 位指纹均匀切分为 4 段 16-bit（{@code band0..band3}）：依据鸽巢原理（Pigeonhole Principle），
 *     任意两个海明距离 {@code <= 3} 的 64 位指纹，在这 4 段 16-bit 中必有至少 1 段精确相等，
 *     可借由倒排哈希桶或 MySQL 4 列 B+Tree 索引实现毫秒级粗筛。</li>
 * </ul>
 */
public final class SimHash64Calculator {

    private static final Pattern ASCII_WORD_PATTERN = Pattern.compile("[a-z0-9_]{2,}");

    private static final Set<String> STOP_WORDS = Set.of(
            "the", "and", "for", "that", "this", "with", "from", "are", "was", "were", "have", "has",
            "not", "but", "you", "your", "can", "will", "all", "one", "two", "use", "using"
    );

    private SimHash64Calculator() {
    }

    public static long compute(String text) {
        if (text == null || text.isBlank()) {
            return 0L;
        }
        Map<String, Integer> termFreq = extractTermFrequencies(text);
        if (termFreq.isEmpty()) {
            return 0L;
        }

        double[] bitWeights = new double[64];
        for (Map.Entry<String, Integer> entry : termFreq.entrySet()) {
            long hash = hash64(entry.getKey());
            // 对数阻尼 TF 权重，防止单个高频词淹没整体文档指纹
            double weight = 1.0d + Math.log(entry.getValue());
            for (int bit = 0; bit < 64; bit++) {
                if (((hash >>> bit) & 1L) == 1L) {
                    bitWeights[bit] += weight;
                } else {
                    bitWeights[bit] -= weight;
                }
            }
        }

        long fingerprint = 0L;
        for (int bit = 0; bit < 64; bit++) {
            if (bitWeights[bit] >= 0.0d) {
                fingerprint |= (1L << bit);
            }
        }
        return fingerprint;
    }

    public static int hammingDistance(long hashA, long hashB) {
        return Long.bitCount(hashA ^ hashB);
    }

    /**
     * 将 64 位指纹拆分为 4 段无符号 16-bit 桶键：[band0(高16位), band1, band2, band3(低16位)]。
     */
    public static int[] extractBands(long simhash) {
        return new int[]{
                (int) ((simhash >>> 48) & 0xFFFFL),
                (int) ((simhash >>> 32) & 0xFFFFL),
                (int) ((simhash >>> 16) & 0xFFFFL),
                (int) (simhash & 0xFFFFL)
        };
    }

    public static String toHexString(Long simhash) {
        if (simhash == null) {
            return null;
        }
        return String.format("%016x", simhash);
    }

    private static Map<String, Integer> extractTermFrequencies(String text) {
        Map<String, Integer> freq = new HashMap<>(256);
        String lower = text.toLowerCase(Locale.ROOT);

        Matcher m = ASCII_WORD_PATTERN.matcher(lower);
        while (m.find()) {
            String word = m.group();
            if (!STOP_WORDS.contains(word)) {
                freq.merge("e:" + word, 1, Integer::sum);
            }
        }

        StringBuilder hanRun = new StringBuilder();
        for (int i = 0; i < lower.length(); i++) {
            char ch = lower.charAt(i);
            if (Character.UnicodeScript.of(ch) == Character.UnicodeScript.HAN) {
                hanRun.append(ch);
            } else {
                addHanNgrams(freq, hanRun);
            }
        }
        addHanNgrams(freq, hanRun);
        return freq;
    }

    private static void addHanNgrams(Map<String, Integer> freq, StringBuilder hanRun) {
        if (hanRun.isEmpty()) {
            return;
        }
        String run = hanRun.toString();
        hanRun.setLength(0);
        if (run.length() == 1) {
            freq.merge("c1:" + run, 1, Integer::sum);
            return;
        }
        for (int i = 0; i < run.length() - 1; i++) {
            freq.merge("c2:" + run.substring(i, i + 2), 1, Integer::sum);
        }
    }

    private static long hash64(String token) {
        long h = 0xcbf29ce484222325L;
        for (int i = 0; i < token.length(); i++) {
            h ^= token.charAt(i);
            h *= 0x100000001b3L;
        }
        h = (h ^ (h >>> 30)) * 0xbf58476d1ce4e5b9L;
        h = (h ^ (h >>> 27)) * 0x94d049bb133111ebL;
        return h ^ (h >>> 31);
    }
}
