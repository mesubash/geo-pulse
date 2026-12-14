package io.github.mesubash.geopulse.location;


import io.github.mesubash.geopulse.event.LocationEvent;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static io.github.mesubash.geopulse.config.KafkaTopicConfig.LOCATIONS_TOPIC;

@Component
public class LocationConsumer {
    private static final Logger log = LoggerFactory.getLogger(LocationConsumer.class);

    private final KafkaConsumer<String, LocationEvent> consumer;
    private final Thread pollThread = Thread.ofPlatform().name("location-consumer").unstarted(this::pollLoop);

    LocationConsumer(KafkaProperties kafkaProperties){
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "location-svc",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,      // we decide when an offset is "done"
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",  // new group -> start from the beginning
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100,
                ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300_000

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
            consumer.subscribe(List.of(LOCATIONS_TOPIC));
            while (true) {
                ConsumerRecords<String, LocationEvent> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) continue;

                for (TopicPartition tp : records.partitions()) {
                    var batch = records.records(tp);
                    // "processing" for now = logging; Redis comes in step 5
                    log.info("{} offsets {}..{} ({} records)",
                            tp, batch.getFirst().offset(), batch.getLast().offset(), batch.size());
                }

                consumer.commitSync(); // commit AFTER processing -> at-least-once
            }
        } catch (WakeupException e) {
            log.info("shutting down consumer");
        } finally {
            consumer.close(); // leaves the group cleanly -> fast rebalance for others
        }
    }


}
