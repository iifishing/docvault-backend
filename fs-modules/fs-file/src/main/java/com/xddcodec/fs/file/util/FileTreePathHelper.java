package com.xddcodec.fs.file.util;

import cn.hutool.core.util.StrUtil;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Pure helper utilities for Materialized Path ({@code file_info.tree_path}) construction and parsing.
 * <p>
 * Format invariant: {@code /{rootId}/{childId}/.../{selfId}/}
 */
public final class FileTreePathHelper {

    public static final String ROOT_PLACEHOLDER = "/";

    private FileTreePathHelper() {
    }

    /**
     * Builds a node's {@code tree_path} from its parent's {@code tree_path} (null/root if top-level) and its own {@code id}.
     */
    public static String buildTreePath(String parentTreePath, String selfId) {
        if (StrUtil.isBlank(selfId)) {
            throw new IllegalArgumentException("selfId must not be blank when building tree_path");
        }
        if (StrUtil.isBlank(parentTreePath) || ROOT_PLACEHOLDER.equals(parentTreePath.trim())) {
            return "/" + selfId.trim() + "/";
        }
        String normalizedParent = normalizePrefix(parentTreePath);
        return normalizedParent + selfId.trim() + "/";
    }

    /**
     * Ensures a tree_path begins and ends with {@code /}.
     */
    public static String normalizePrefix(String treePath) {
        if (StrUtil.isBlank(treePath) || ROOT_PLACEHOLDER.equals(treePath.trim())) {
            return ROOT_PLACEHOLDER;
        }
        String p = treePath.trim();
        if (!p.startsWith("/")) {
            p = "/" + p;
        }
        if (!p.endsWith("/")) {
            p = p + "/";
        }
        return p;
    }

    /**
     * Returns true if {@code treePath} has not been populated yet (null, blank, or placeholder {@code "/"}).
     */
    public static boolean isUninitialized(String treePath) {
        return StrUtil.isBlank(treePath) || ROOT_PLACEHOLDER.equals(treePath.trim());
    }

    /**
     * Extracts ordered node IDs from root to self: {@code /a/b/c/} -> {@code ["a", "b", "c"]}.
     */
    public static List<String> extractPathIds(String treePath) {
        if (isUninitialized(treePath)) {
            return Collections.emptyList();
        }
        String[] parts = treePath.split("/");
        List<String> ids = new ArrayList<>(parts.length);
        for (String part : parts) {
            if (!part.isEmpty()) {
                ids.add(part);
            }
        }
        return Collections.unmodifiableList(ids);
    }

    /**
     * Extracts strict ancestor IDs (excluding {@code selfId} at the tail): {@code /a/b/c/} -> {@code ["a", "b"]}.
     */
    public static List<String> extractStrictAncestorIds(String treePath) {
        List<String> all = extractPathIds(treePath);
        if (all.size() <= 1) {
            return Collections.emptyList();
        }
        return all.subList(0, all.size() - 1);
    }

    /**
     * Returns true if {@code candidateDescendantTreePath} is equal to or inside {@code ancestorTreePath}.
     */
    public static boolean isSameOrDescendant(String ancestorTreePath, String candidateDescendantTreePath) {
        if (isUninitialized(ancestorTreePath) || isUninitialized(candidateDescendantTreePath)) {
            return false;
        }
        String ancestorPrefix = normalizePrefix(ancestorTreePath);
        String candidatePrefix = normalizePrefix(candidateDescendantTreePath);
        return candidatePrefix.startsWith(ancestorPrefix);
    }
}
