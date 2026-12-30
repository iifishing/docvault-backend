package com.xddcodec.fs.file.dlp;

import java.util.HashMap;
import java.util.Map;

/**
 * Computes Shannon Information Entropy H(X) = -sum(p_i * log2(p_i)) for candidate secret tokens.
 */
public final class ShannonEntropyCalculator {

    private static final double LOG2 = Math.log(2.0d);

    private ShannonEntropyCalculator() {
    }

    public static double calculate(String text) {
        if (text == null || text.isEmpty()) {
            return 0.0d;
        }
        Map<Character, Integer> freq = new HashMap<>();
        int len = text.length();
        for (int i = 0; i < len; i++) {
            char ch = text.charAt(i);
            freq.merge(ch, 1, Integer::sum);
        }
        double entropy = 0.0d;
        for (int count : freq.values()) {
            double p = (double) count / len;
            entropy -= p * (Math.log(p) / LOG2);
        }
        return entropy;
    }

    /**
     * Masks a sensitive value so raw secrets are never written to logs, HTTP errors, or DB tables.
     */
    public static String maskSecret(String raw) {
        if (raw == null || raw.isBlank()) {
            return "****";
        }
        String trimmed = raw.trim();
        int len = trimmed.length();
        if (len <= 8) {
            return "****";
        }
        if (len <= 14) {
            return trimmed.substring(0, 3) + "****" + trimmed.substring(len - 2);
        }
        return trimmed.substring(0, 4) + "****" + trimmed.substring(len - 4);
    }
}
