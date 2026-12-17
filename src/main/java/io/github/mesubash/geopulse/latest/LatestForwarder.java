package io.github.mesubash.geopulse.latest;

import io.github.mesubash.geopulse.event.LocationEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import static io.github.mesubash.geopulse.config.KafkaTopicConfig.DRIVER_LATEST_TOPIC;
import static io.github.mesubash.geopulse.config.KafkaTopicConfig.LOCATIONS_TOPIC;

/** geo.locations (full history) -> driver-latest (compacted: latest position per driver). */
@Component
class LatestForwarder {

    private final KafkaTemplate<String, LocationEvent> kafka;

    LatestForwarder(KafkaTemplate<String, LocationEvent> kafka) {
        this.kafka = kafka;
    }

    @KafkaListener(topics = LOCATIONS_TOPIC, groupId = "latest-svc")
    void forward(LocationEvent e) {
        kafka.send(DRIVER_LATEST_TOPIC, e.driverId(), e); // same key -> compaction keeps only the newest
    }
}
