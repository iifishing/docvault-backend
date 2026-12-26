package com.xddcodec.fs.file.util;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class FileTreePathHelperTest {

    @Test
    void buildTreePathShouldFormatRootAndNestedNodesCorrectly() {
        assertEquals("/root1/", FileTreePathHelper.buildTreePath(null, "root1"));
        assertEquals("/root1/", FileTreePathHelper.buildTreePath("/", "root1"));
        assertEquals("/root1/child2/", FileTreePathHelper.buildTreePath("/root1/", "child2"));
        assertEquals("/root1/child2/leaf3/", FileTreePathHelper.buildTreePath("root1/child2", "leaf3"));
    }

    @Test
    void extractPathIdsAndStrictAncestorsShouldPreserveOrder() {
        String path = "/a/b/c/d/";
        assertEquals(List.of("a", "b", "c", "d"), FileTreePathHelper.extractPathIds(path));
        assertEquals(List.of("a", "b", "c"), FileTreePathHelper.extractStrictAncestorIds(path));
        assertEquals(List.of(), FileTreePathHelper.extractStrictAncestorIds("/onlyRoot/"));
        assertTrue(FileTreePathHelper.isUninitialized(null));
        assertTrue(FileTreePathHelper.isUninitialized("/"));
        assertFalse(FileTreePathHelper.isUninitialized("/a/"));
    }

    @Test
    void isSameOrDescendantShouldDetectCyclesAndAvoidSiblingPrefixCollision() {
        String source = "/abc/";
        String self = "/abc/";
        String deepChild = "/abc/def/ghi/";
        String siblingWithSamePrefix = "/abcd/xyz/";

        assertTrue(FileTreePathHelper.isSameOrDescendant(source, self));
        assertTrue(FileTreePathHelper.isSameOrDescendant(source, deepChild));
        assertFalse(FileTreePathHelper.isSameOrDescendant(source, siblingWithSamePrefix));
        assertFalse(FileTreePathHelper.isSameOrDescendant(deepChild, source));
    }
}
