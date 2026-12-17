package io.github.mesubash.geopulse.fanout;

import io.github.mesubash.geopulse.event.LocationEvent;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import static io.github.mesubash.geopulse.config.KafkaTopicConfig.LOCATIONS_TOPIC;

/**
 * Second consumer group on the SAME topic: gets every event too, with its own offsets,
 * independent of location-svc. A slow map never slows down the Redis GEO writer.
 */
@Component
class FanoutListener {

    static final String CHANNEL = "drivers:updates";

    private final StringRedisTemplate redis;
    private final JsonMapper json;

    FanoutListener(StringRedisTemplate redis, JsonMapper json) {
        this.redis = redis;
        this.json = json;
    }

    // Kafka partitions are split across instances, but browsers can be connected to ANY instance.
    // Redis Pub/Sub re-broadcasts every event to every instance -> each instance pushes to its own sockets.
    // latest: a NEW group starts at the end of the log -> a live map never replays history
    @KafkaListener(topics = LOCATIONS_TOPIC, groupId = "fanout-svc", properties = "auto.offset.reset=latest")
    void onLocation(LocationEvent e) {
        redis.convertAndSend(CHANNEL, json.writeValueAsString(e));
    }
}
