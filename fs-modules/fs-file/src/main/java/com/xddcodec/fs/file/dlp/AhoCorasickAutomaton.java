package com.xddcodec.fs.file.dlp;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Queue;

/**
 * Immutable, lock-free Aho-Corasick multi-pattern string matcher.
 * <p>
 * Built offline when Nacos governance rules reload and published atomically via
 * {@link java.util.concurrent.atomic.AtomicReference}. Supports O(N + Z) single-pass
 * scanning across arbitrarily many blocked secret prefixes or sensitive keywords.
 */
public final class AhoCorasickAutomaton {

    public record Match(int start, int end, String pattern) {
    }

    private static final class Node {
        final Map<Character, Node> children = new HashMap<>();
        Node fail;
        final List<String> outputs = new ArrayList<>();
    }

    private final Node root;
    private final boolean ignoreCase;
    private final int patternCount;

    private AhoCorasickAutomaton(Node root, boolean ignoreCase, int patternCount) {
        this.root = root;
        this.ignoreCase = ignoreCase;
        this.patternCount = patternCount;
    }

    public static AhoCorasickAutomaton build(Collection<String> patterns, boolean ignoreCase) {
        Node root = new Node();
        int count = 0;

        if (patterns != null) {
            for (String raw : patterns) {
                if (raw == null || raw.isEmpty()) {
                    continue;
                }
                String normalized = ignoreCase ? raw.toLowerCase(Locale.ROOT) : raw;
                Node curr = root;
                for (int i = 0; i < normalized.length(); i++) {
                    char ch = normalized.charAt(i);
                    curr = curr.children.computeIfAbsent(ch, k -> new Node());
                }
                if (!curr.outputs.contains(raw)) {
                    curr.outputs.add(raw);
                    count++;
                }
            }
        }

        // BFS to construct failure transitions and propagate dictionary-suffix outputs
        Queue<Node> queue = new ArrayDeque<>();
        root.fail = root;
        for (Node child : root.children.values()) {
            child.fail = root;
            queue.add(child);
        }

        while (!queue.isEmpty()) {
            Node current = queue.poll();
            for (Map.Entry<Character, Node> entry : current.children.entrySet()) {
                char ch = entry.getKey();
                Node child = entry.getValue();

                Node fallback = current.fail;
                while (fallback != root && !fallback.children.containsKey(ch)) {
                    fallback = fallback.fail;
                }
                Node target = fallback.children.get(ch);
                child.fail = (target != null && target != child) ? target : root;

                if (!child.fail.outputs.isEmpty()) {
                    child.outputs.addAll(child.fail.outputs);
                }
                queue.add(child);
            }
        }

        return new AhoCorasickAutomaton(root, ignoreCase, count);
    }

    public int patternCount() {
        return patternCount;
    }

    public boolean isEmpty() {
        return patternCount == 0;
    }

    /**
     * Scans {@code text} in O(text.length() + matches) time without allocating intermediate substrings.
     */
    public List<Match> search(String text) {
        if (text == null || text.isEmpty() || patternCount == 0) {
            return Collections.emptyList();
        }
        List<Match> matches = new ArrayList<>();
        Node state = root;

        for (int i = 0; i < text.length(); i++) {
            char ch = ignoreCase ? Character.toLowerCase(text.charAt(i)) : text.charAt(i);
            while (state != root && !state.children.containsKey(ch)) {
                state = state.fail;
            }
            Node next = state.children.get(ch);
            state = (next != null) ? next : root;

            if (!state.outputs.isEmpty()) {
                for (String pattern : state.outputs) {
                    int end = i + 1;
                    int start = end - pattern.length();
                    matches.add(new Match(start, end, pattern));
                }
            }
        }
        return matches;
    }
}
