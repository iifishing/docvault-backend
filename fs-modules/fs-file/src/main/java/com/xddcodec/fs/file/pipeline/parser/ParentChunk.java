package com.xddcodec.fs.file.pipeline.parser;

/**
 * 父块（Parent Chunk）：完整章节或完整表格/代码块，用于上下文回填（落盘 ES docvault_parent_chunks）。
 */
public record ParentChunk(
        String parentId,
        String fileId,
        String workspaceId,
        String treePath,
        boolean isDeleted,
        String fileName,
        String sectionTitle,
        int pageStart,
        int pageEnd,
        boolean hasTable,
        int tokenCount,
        String content
) {
}
