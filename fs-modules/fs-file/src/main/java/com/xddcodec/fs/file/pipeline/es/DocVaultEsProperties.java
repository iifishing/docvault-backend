package com.xddcodec.fs.file.pipeline.es;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * Elasticsearch 8 索引与连接配置（M4 写入 + M5 混合检索与权限下推共享）。
 */
@Data
@Component
@ConfigurationProperties(prefix = "docvault.es")
public class DocVaultEsProperties {

    private boolean enabled = true;

    private String baseUrl = "http://127.0.0.1:19200";

    private String childIndex = "docvault_child_chunks";

    private String parentIndex = "docvault_parent_chunks";

    private int vectorDims = 256;

    private int timeoutMs = 5000;
}
