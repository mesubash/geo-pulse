package io.github.mesubash.geopulse;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** End to end on real Kafka + Redis (Testcontainers): simulator -> Kafka -> listeners. */
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT) // WebSocket needs a real server
class GeoPulseApplicationTests {

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    KafkaTemplate<Object, Object> kafka;

    @Autowired
    KafkaConnectionDetails connection;

    @Test
    void simulatedDriversReachRedisGeo() {
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(redis.opsForZSet().size("drivers:geo")).isEqualTo(50L));

        var position = redis.opsForGeo().position("drivers:geo", "driver-0").getFirst();
        assertThat(position.getY()).isBetween(27.6, 27.8); // lat around Kathmandu
        assertThat(position.getX()).isBetween(85.2, 85.4); // lon
    }

    @Test
    void poisonRecordGoesToDeadLetterTopic() {
        // a JSON string, not a LocationEvent object -> deserialization fails in every listener group
        kafka.send("geo.locations", "poison-test", "not a location");

        try (var dlt = new KafkaConsumer<>(Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, connection.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlt-test",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"),
                new StringDeserializer(), new StringDeserializer())) {
            dlt.subscribe(List.of("geo.locations.DLT"));
            List<String> keys = new ArrayList<>();
            await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
                dlt.poll(Duration.ofMillis(500)).forEach(r -> keys.add(r.key()));
                assertThat(keys).contains("poison-test");
            });
        }
    }
}
