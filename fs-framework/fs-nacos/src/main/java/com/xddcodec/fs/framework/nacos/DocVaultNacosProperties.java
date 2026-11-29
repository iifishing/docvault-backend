package com.xddcodec.fs.framework.nacos;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Connection settings for Nacos dynamic governance configuration.
 */
@Data
@ConfigurationProperties(prefix = "docvault.nacos")
public class DocVaultNacosProperties {

    /**
     * Whether remote Nacos connection and hot-reload listener are enabled.
     * When false or unreachable, local default governance snapshot remains active.
     */
    private boolean enabled = true;

    /**
     * Nacos server address (host:port).
     */
    private String serverAddr = "127.0.0.1:18848";

    /**
     * Nacos tenant namespace ID (empty string means public namespace).
     */
    private String namespace = "";

    /**
     * Optional Nacos username when auth is enabled.
     */
    private String username = "";

    /**
     * Optional Nacos password when auth is enabled.
     */
    private String password = "";

    /**
     * Governance configuration DataId.
     */
    private String dataId = "docvault-governance.yaml";

    /**
     * Governance configuration Group.
     */
    private String group = "DOCVAULT_GROUP";

    /**
     * Timeout in milliseconds for initial Nacos config fetch/publish.
     */
    private long timeoutMs = 5000L;

    /**
     * Automatically seed the baseline YAML to Nacos on startup if absent.
     */
    private boolean seedDefaultIfAbsent = true;
}
