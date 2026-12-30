package com.xddcodec.fs.file.dlp;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * Optional OpenAI-compatible lightweight LLM settings for Layer-2 DLP context disambiguation.
 */
@Data
@Component
@ConfigurationProperties(prefix = "docvault.dlp.llm")
public class DlpLlmProperties {

    private boolean enabled = false;

    private String baseUrl = "https://api.openai.com/v1";

    private String apiKey = "";

    private String model = "gpt-4o-mini";

    private int timeoutMs = 2500;
}
