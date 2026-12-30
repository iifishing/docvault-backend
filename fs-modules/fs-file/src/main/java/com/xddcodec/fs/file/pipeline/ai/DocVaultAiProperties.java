package com.xddcodec.fs.file.pipeline.ai;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * M4/M5 双模 AI（OpenAI-Compatible Embedding & Structured Output）配置。
 */
@Data
@Component
@ConfigurationProperties(prefix = "docvault.ai")
public class DocVaultAiProperties {

    private boolean enabled = false;

    private String baseUrl = "https://api.openai.com/v1";

    private String apiKey = "";

    private String chatModel = "gpt-4o-mini";

    private String embeddingModel = "text-embedding-3-small";

    private int embeddingDims = 256;

    private int timeoutMs = 6000;
}
