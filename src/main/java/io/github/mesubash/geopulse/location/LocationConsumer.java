package io.github.mesubash.geopulse.location;


import io.github.mesubash.geopulse.event.LocationEvent;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static io.github.mesubash.geopulse.config.KafkaTopicConfig.LOCATIONS_TOPIC;

@Component
public class LocationConsumer {
    private static final Logger log = LoggerFactory.getLogger(LocationConsumer.class);

    private final KafkaConsumer<String, LocationEvent> consumer;
    private final Thread pollThread = Thread.ofPlatform().name("location-consumer").unstarted(this::pollLoop);

    private final int crashAfter; // 0 = never; N = kill the JVM while processing the N-th record
    private int processed;

    static final String GEO_KEY = "drivers:geo"; // one sorted set, member = driverId, score = geohash

    private final StringRedisTemplate redis;

    LocationConsumer(KafkaProperties kafkaProperties, StringRedisTemplate redis,
                     @Value("${geo.consumer.crash-after}") int crashAfter){
        this.redis = redis;
        this.crashAfter = crashAfter;
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "location-svc",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,      // we decide when an offset is "done"
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",  // new group -> start from the beginning
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100,
                ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300_000,
                ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000,     // no heartbeat for 10s -> member declared dead
                ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic",      // client-side assignment (KIP-848 "consumer" = broker-side)
                // incremental rebalance: only moved partitions are revoked, the rest keep consuming
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName()
        );
        // deserializers passed as objects -> target type known, no type headers needed
        this.consumer = new KafkaConsumer<>(config,
                new StringDeserializer(),
                new JacksonJsonDeserializer<>(LocationEvent.class));
    }
    @PostConstruct
    void start() {
        pollThread.start();
    }

    @PreDestroy
    void stop() throws InterruptedException {
        consumer.wakeup();   // the ONLY thread-safe KafkaConsumer method -> makes poll() throw WakeupException
        pollThread.join();
    }

    private void pollLoop() {
        try {
            consumer.subscribe(List.of(LOCATIONS_TOPIC), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    log.info("REVOKED  {}", partitions); // last chance to commit for these partitions
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    log.info("ASSIGNED {} -> now own {}", partitions, consumer.assignment());
                }
            });
            while (true) {
                ConsumerRecords<String, LocationEvent> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) continue;

                for (TopicPartition tp : records.partitions()) {
                    var batch = records.records(tp);
                    for (ConsumerRecord<String, LocationEvent> record : batch) {
                        process(record);
                    }
                    log.info("{} offsets {}..{} ({} records)",
                            tp, batch.getFirst().offset(), batch.getLast().offset(), batch.size());
                }

                try {
                    consumer.commitSync(); // commit AFTER processing -> at-least-once
                } catch (RebalanceInProgressException e) {
                    // cooperative rebalance running: next poll() completes it; uncommitted records come back
                    log.warn("commit skipped, rebalance in progress");
                }
            }
        } catch (WakeupException e) {
            log.info("shutting down consumer");
        } finally {
            consumer.close(); // leaves the group cleanly -> fast rebalance for others
        }
    }

    // GEOADD overwrites the driver's member -> idempotent, so at-least-once duplicates are harmless
    private void process(ConsumerRecord<String, LocationEvent> record) {
        LocationEvent e = record.value();
        redis.opsForGeo().add(GEO_KEY, new Point(e.lon(), e.lat()), e.driverId()); // x = lon, y = lat
        processed++;
        if (crashAfter > 0 && processed == crashAfter) {
            log.warn("CRASH while processing {}-{}@{} -> this poll's offsets were never committed",
                    record.topic(), record.partition(), record.offset());
            Runtime.getRuntime().halt(1); // like kill -9: no finally, no close(), no commit
        }
    }


}
