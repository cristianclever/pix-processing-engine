package com.fintech.pix.infrastructure.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {

    @Value("${app.kafka.topics.pix-requested}")
    private String pixRequestedTopic;

    @Value("${app.kafka.topics.pix-requested-retry}")
    private String pixRequestedRetryTopic;

    @Value("${app.kafka.topics.pix-requested-dlq}")
    private String pixRequestedDlqTopic;

    @Bean
    public NewTopic pixRequestedTopic() {
        return TopicBuilder.name(pixRequestedTopic)
                .partitions(6) // 6 partições garantem que possamos escalar até 6 réplicas/threads de consumidores em paralelo
                .replicas(1)   // 1 réplica para o ambiente de testes local (cluster de broker único)
                .build();
    }

    @Bean
    public NewTopic pixRequestedRetryTopic() {
        return TopicBuilder.name(pixRequestedRetryTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic pixRequestedDlqTopic() {
        return TopicBuilder.name(pixRequestedDlqTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
