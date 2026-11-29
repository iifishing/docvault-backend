package com.xddcodec.fs.framework.nacos;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;

/**
 * Spring Boot 4.x auto-configuration registering {@link DocVaultDynamicConfigManager}.
 */
@AutoConfiguration
@EnableConfigurationProperties(DocVaultNacosProperties.class)
public class NacosGovernanceAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public DocVaultDynamicConfigManager docVaultDynamicConfigManager(
            DocVaultNacosProperties nacosProperties,
            ApplicationEventPublisher eventPublisher
    ) {
        return new DocVaultDynamicConfigManager(nacosProperties, eventPublisher);
    }
}
