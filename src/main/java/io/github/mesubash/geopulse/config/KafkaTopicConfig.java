package io.github.mesubash.geopulse.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    public static final String LOCATIONS_TOPIC = "geo.locations";
    public static final String DRIVER_LATEST_TOPIC = "driver-latest";

    @Bean
    NewTopic locationsTopic() {
        return TopicBuilder.name(LOCATIONS_TOPIC)
                .partitions(6)
                .replicas(1)   //single broker -> max 1 replica
                .build();
    }

    /**
     * Compacted: the log cleaner keeps only the LAST record per key -> one row per driver,
     * forever, like a table. Small numbers below only so compaction is visible within a minute.
     */
    @Bean
    NewTopic driverLatestTopic() {
        return TopicBuilder.name(DRIVER_LATEST_TOPIC)
                .partitions(6)
                .replicas(1)
                .compact()                                                         // cleanup.policy=compact
                .config(TopicConfig.SEGMENT_MS_CONFIG, "10000")                    // roll a segment every 10 s (only closed segments get compacted)
                .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.01")      // compact as soon as 1% is duplicates
                .config(TopicConfig.DELETE_RETENTION_MS_CONFIG, "1000")            // tombstones (null value) vanish after 1 s
                .build();
    }
}
