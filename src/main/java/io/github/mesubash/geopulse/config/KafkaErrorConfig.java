package io.github.mesubash.geopulse.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.LinkedHashMap;
import java.util.Map;

import static io.github.mesubash.geopulse.config.KafkaTopicConfig.LOCATIONS_TOPIC;

@Configuration
class KafkaErrorConfig {

    static final String LOCATIONS_DLT = LOCATIONS_TOPIC + ".DLT";

    @Bean
    NewTopic locationsDlt() {
        return TopicBuilder.name(LOCATIONS_DLT).partitions(6).replicas(1).build(); // same partition count as source
    }

    /**
     * Boot hands this bean to every @KafkaListener container.
     * - deserialization failures (bad JSON): never retried, straight to the DLT
     * - IllegalArgumentException (invalid data): marked not retryable, straight to the DLT
     * - anything else (e.g. Redis down): 2 retries 1 s apart, then the DLT
     * After the record is in the DLT its offset is committed, so the partition is not blocked.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaOperations<Object, Object> kafkaTemplate, KafkaConnectionDetails kafka) {
        // a bad-JSON record arrives as raw byte[]: send those bytes unchanged, not re-encoded as JSON
        // ponytail: this producer is not a bean (a ProducerFactory bean would replace Boot's); it lives as long as the app
        var bytesTemplate = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
                Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()),
                new StringSerializer(), new ByteArraySerializer()));

        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>(); // order matters: first match wins
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, kafkaTemplate);

        var recoverer = new DeadLetterPublishingRecoverer(templates,
                (record, ex) -> new TopicPartition(LOCATIONS_DLT, record.partition())); // keep partition -> keep per-key order

        var handler = new DefaultErrorHandler(recoverer, new FixedBackOff(1_000, 2));
        handler.addNotRetryableExceptions(IllegalArgumentException.class);
        return handler;
    }
}
