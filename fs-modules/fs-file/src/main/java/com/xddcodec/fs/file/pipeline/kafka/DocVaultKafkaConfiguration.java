package com.xddcodec.fs.file.pipeline.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;

/**
 * M4 Kafka Topic 自动初始化与批量消费容器配置。
 */
@Configuration
@ConditionalOnProperty(prefix = "docvault.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
public class DocVaultKafkaConfiguration {

    @Bean
    public NewTopic documentEventsTopic(DocVaultKafkaProperties props) {
        return TopicBuilder.name(props.getDocumentEventsTopic())
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic documentDltTopic(DocVaultKafkaProperties props) {
        return TopicBuilder.name(props.getDocumentDltTopic())
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic collectionDedupTopic(DocVaultKafkaProperties props) {
        return TopicBuilder.name(props.getCollectionDedupTopic())
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic shareTelemetryTopic(DocVaultKafkaProperties props) {
        return TopicBuilder.name(props.getShareTelemetryTopic())
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean("telemetryBatchKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, String> telemetryBatchKafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory
    ) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setBatchListener(true);
        factory.setConcurrency(1);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.getContainerProperties().setMissingTopicsFatal(false);
        return factory;
    }
}
