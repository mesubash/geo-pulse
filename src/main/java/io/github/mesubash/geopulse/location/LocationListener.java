package io.github.mesubash.geopulse.location;

import io.github.mesubash.geopulse.event.LocationEvent;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import static io.github.mesubash.geopulse.config.KafkaTopicConfig.LOCATIONS_TOPIC;

/**
 * Same job as the old hand-written poll loop, but Spring's listener container now owns:
 * the KafkaConsumer, the poll thread(s), deserialization, offset commits (ack-mode), rebalance
 * handling and shutdown. We only write the per-record logic.
 */
@Component
class LocationListener {

    static final String GEO_KEY = "drivers:geo"; // sorted set: member = driverId, score = geohash

    private final StringRedisTemplate redis;

    LocationListener(StringRedisTemplate redis) {
        this.redis = redis;
    }

    // concurrency = consumer threads in THIS instance; 3 threads x 2 partitions each
    @KafkaListener(topics = LOCATIONS_TOPIC, groupId = "location-svc", concurrency = "${geo.location.concurrency}")
    void onLocation(LocationEvent e) {
        if (Math.abs(e.lat()) > 85.05 || Math.abs(e.lon()) > 180) { // Redis GEO valid range
            throw new IllegalArgumentException("invalid coordinates for " + e.driverId());
        }
        // GEOADD overwrites the member -> idempotent, at-least-once duplicates are harmless
        redis.opsForGeo().add(GEO_KEY, new Point(e.lon(), e.lat()), e.driverId()); // x = lon, y = lat
    }
}
