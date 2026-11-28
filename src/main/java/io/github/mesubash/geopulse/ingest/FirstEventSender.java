package io.github.mesubash.geopulse.ingest;

import io.github.mesubash.geopulse.event.LocationEvent;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

import static io.github.mesubash.geopulse.config.KafkaTopicConfig.LOCATIONS_TOPIC;

@Component
class FirstEventSender implements ApplicationRunner {
    private static final Logger log = LoggerFactory.getLogger(FirstEventSender.class);

    private final KafkaTemplate<String, LocationEvent> kafka;

    FirstEventSender(KafkaTemplate<String, LocationEvent> kafka){
        this.kafka = kafka;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        for (String driverId : List.of("d1","d2","d3", "d1", "d1")){
            var event = new LocationEvent(driverId, 27.7172, 85.3240, 30.0, Instant.now());
            // .get(0 blocks until the broker acks -? synchronous send (slow, ubt easy to observe)
            SendResult<String, LocationEvent> result = kafka.send(LOCATIONS_TOPIC, driverId, event).get();

            RecordMetadata md = result.getRecordMetadata();
            log.info("sent key={} -> partition={} offset={}", driverId, md.partition(), md.offset());

        }
    }
}
