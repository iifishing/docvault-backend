package com.xddcodec.fs.file.pipeline.parser;

/**
 * 子块（Child Chunk）：约 200-token 高精度检索块，携带精确页码、ACL tree_path 与 256 维稠密向量（落盘 ES docvault_child_chunks）。
 */
public record ChildChunk(
        String chunkId,
        String parentId,
        String fileId,
        String workspaceId,
        String collectionId,
        String submissionId,
        String treePath,
        boolean isDeleted,
        String fileName,
        String suffix,
        String sectionTitle,
        int pageNo,
        int chunkIndex,
        int tokenCount,
        String contentMd5,
        String content,
        float[] embedding
) {
    public ChildChunk withEmbedding(float[] vector) {
        return new ChildChunk(
                chunkId, parentId, fileId, workspaceId, collectionId, submissionId,
                treePath, isDeleted, fileName, suffix, sectionTitle, pageNo,
                chunkIndex, tokenCount, contentMd5, content, vector
        );
    }
}
