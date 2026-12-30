package com.xddcodec.fs.file.pipeline.parser;

/**
 * 解析后的最小语义结构块（段落 / Markdown 表格 / 围栏代码块）。
 */
public record ParsedBlock(
        String sectionTitle,
        int pageNo,
        BlockType blockType,
        boolean atomic,
        String content
) {
    public enum BlockType {
        PARAGRAPH,
        TABLE,
        CODE
    }
}
