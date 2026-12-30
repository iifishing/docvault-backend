package com.xddcodec.fs.file.pipeline.outbox;

/**
 * 文档异步解析状态机常量。
 */
public final class DocumentParseStatus {

    private DocumentParseStatus() {
    }

    public static final String NONE = "NONE";
    public static final String UPLOADED = "UPLOADED";
    public static final String PARSING = "PARSING";
    public static final String INDEXED = "INDEXED";
    public static final String FAILED = "FAILED";
    public static final String SKIPPED = "SKIPPED";
}
