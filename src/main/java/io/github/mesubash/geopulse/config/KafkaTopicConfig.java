package io.github.mesubash.geopulse.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    public static final String LOCATIONS_TOPIC = "geo.locations";

    @Bean
    NewTopic locationsTopic() {
        return TopicBuilder.name(LOCATIONS_TOPIC)
                .partitions(6)
                .replicas(1)   //single broker -> max 1 replica
                .build();
    }
}
