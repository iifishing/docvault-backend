package com.xddcodec.fs.file.pipeline.parser;

import java.util.List;

/**
 * 多格式解析输出的结构化文档模型。
 */
public record ParsedDocument(
        boolean supported,
        String format,
        int pageCount,
        String fullText,
        List<String> headings,
        List<ParsedBlock> blocks
) {
    public static ParsedDocument skipped(String format) {
        return new ParsedDocument(false, format, 0, "", List.of(), List.of());
    }
}
