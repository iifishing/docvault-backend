package com.xddcodec.fs.file.pipeline.ai;

import java.util.List;

/**
 * 文档静默 AI 自动编目服务接口（结构化输出摘要、标签、文档分类与规范文件名建议）。
 */
public interface DocumentCatalogingService {

    CatalogResult catalog(CatalogRequest request);

    record CatalogRequest(
            String fileName,
            String suffix,
            String submitterName,
            List<String> headings,
            String previewText
    ) {
    }

    record CatalogResult(
            String summary,
            List<String> aiTags,
            String docType,
            String suggestedName,
            String source
    ) {
    }
}
