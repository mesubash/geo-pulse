package io.github.mesubash.geopulse.latest;

import io.github.mesubash.geopulse.event.LocationEvent;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static io.github.mesubash.geopulse.config.KafkaTopicConfig.DRIVER_LATEST_TOPIC;
import static io.github.mesubash.geopulse.config.KafkaTopicConfig.LOCATIONS_TOPIC;

/**
 * Exactly-once consume -> transform -> produce, written with the plain clients so every step is visible:
 * <pre>
 *   poll geo.locations
 *   beginTransaction
 *     send each record to driver-latest
 *     sendOffsetsToTransaction(consumed offsets)   <- the consumer offsets are part of the SAME transaction
 *   commitTransaction                             <- output + offsets become visible together, or not at all
 * </pre>
 * A crash before commit = the broker aborts the open transaction: output hidden from read_committed
 * consumers AND offsets not committed -> records reprocessed once, never visible twice.
 */
@Component
class TransactionalLatestForwarder {

    private static final Logger log = LoggerFactory.getLogger(TransactionalLatestForwarder.class);

    private final KafkaConsumer<String, LocationEvent> consumer;
    private final KafkaProducer<String, LocationEvent> producer;
    private final int abortEvery; // 0 = never; N = abort every N-th transaction (experiment)
    private final Thread thread = Thread.ofPlatform().name("latest-forwarder").unstarted(this::loop);
    private long transactions;

    TransactionalLatestForwarder(KafkaConnectionDetails kafka,
                                 @Value("${server.port:8080}") int port,
                                 @Value("${geo.latest.abort-every}") int abortEvery) {
        this.abortEvery = abortEvery;
        this.consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "latest-svc",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,         // offsets go through the transaction
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed", // never read another producer's aborted data
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500),
                new StringDeserializer(), new JacksonJsonDeserializer<>(LocationEvent.class));

        var valueSerializer = new JacksonJsonSerializer<LocationEvent>();
        valueSerializer.setAddTypeInfo(false);
        this.producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                // stable per instance: after a restart the broker fences the old "zombie" with the same id
                ProducerConfig.TRANSACTIONAL_ID_CONFIG, "geo-latest-" + port,
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,          // required by transactions
                ProducerConfig.ACKS_CONFIG, "all"),
                new StringSerializer(), valueSerializer);
    }

    @PostConstruct
    void start() {
        thread.start();
    }

    @PreDestroy
    void stop() throws InterruptedException {
        consumer.wakeup();
        thread.join();
    }

    private void loop() {
        try {
            producer.initTransactions(); // registers transactional.id, aborts anything a previous incarnation left open
            consumer.subscribe(List.of(LOCATIONS_TOPIC));
            while (true) {
                ConsumerRecords<String, LocationEvent> records;
                try {
                    records = consumer.poll(Duration.ofSeconds(1));
                } catch (RecordDeserializationException e) {
                    // no ErrorHandlingDeserializer here: skip the poison record ourselves
                    log.warn("skipping undeserializable record {}@{}", e.topicPartition(), e.offset());
                    consumer.seek(e.topicPartition(), e.offset() + 1);
                    continue;
                }
                if (!records.isEmpty()) forwardInTransaction(records);
            }
        } catch (WakeupException e) {
            log.info("shutting down forwarder");
        } catch (ProducerFencedException e) {
            log.error("fenced: another instance took over transactional.id, stopping", e); // fatal, cannot abort
        } finally {
            consumer.close();
            producer.close();
        }
    }

    private void forwardInTransaction(ConsumerRecords<String, LocationEvent> records) {
        producer.beginTransaction();
        try {
            Map<TopicPartition, OffsetAndMetadata> next = new HashMap<>();
            for (TopicPartition tp : records.partitions()) {
                var batch = records.records(tp);
                batch.forEach(r -> producer.send(new ProducerRecord<>(DRIVER_LATEST_TOPIC, r.key(), r.value())));
                next.put(tp, new OffsetAndMetadata(batch.getLast().offset() + 1)); // next offset to read
            }
            if (abortEvery > 0 && ++transactions % abortEvery == 0) {
                // flush first: records still in the client buffer would just be dropped on abort;
                // flushed ones are really in the log -> only isolation.level decides who sees them
                producer.flush();
                throw new KafkaException("simulated failure after send, before commit");
            }
            producer.sendOffsetsToTransaction(next, consumer.groupMetadata()); // groupMetadata -> zombie fencing (EOS v2)
            producer.commitTransaction();
        } catch (ProducerFencedException e) {
            throw e;
        } catch (KafkaException e) {
            log.warn("ABORT transaction ({} records): {}", records.count(), e.getMessage());
            producer.abortTransaction();
            rewindToCommitted(); // offsets were not committed -> re-read the same records next poll
        }
    }

    private void rewindToCommitted() {
        var committed = consumer.committed(consumer.assignment());
        for (TopicPartition tp : consumer.assignment()) {
            OffsetAndMetadata c = committed.get(tp);
            if (c != null) consumer.seek(tp, c.offset());
            else consumer.seekToBeginning(List.of(tp));
        }
    }
}
