package io.github.mesubash.geopulse.simulator;

import io.github.mesubash.geopulse.event.LocationEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Random;

import static io.github.mesubash.geopulse.config.KafkaTopicConfig.LOCATIONS_TOPIC;
@Component
@ConditionalOnProperty(name = "geo.simulator.enabled", havingValue = "true") // only one instance should produce
public class DriverSimulator {
    private static final Logger log = LoggerFactory.getLogger(DriverSimulator.class);
    private static final double BASE_LAT = 27.7172; // Kathmandu
    private static final double BASE_LON = 85.3240;

    private final KafkaTemplate<String, LocationEvent> kafka;
    private final double[][] positions; //position[i] = {lat,lon} of driver-i;
    private final Random random = new Random();

    DriverSimulator(KafkaTemplate<String, LocationEvent> kafka,
                    @Value("${geo.simulator.drivers}") int drivers){
        this.kafka = kafka;
        this.positions = new double[drivers][];

        for ( int i = 0; i < drivers; i++){
            positions[i] = new double[]{BASE_LAT + jitter(0.02), BASE_LON + jitter(0.02) };
        }
    }

    @Scheduled(fixedRateString = "${geo.simulator.interval-ms}")
    void tick() {
        for (int i = 0; i < positions.length; i++) {
            positions[i][0] += jitter(0.0005); // ~50 m step
            positions[i][1] += jitter(0.0005);

            String driverId = "driver-" + i;
            var event = new LocationEvent(driverId, positions[i][0], positions[i][1],
                    20 + random.nextDouble() * 40, Instant.now());

            // async: no .get() -> records pile into per-partition batches
            kafka.send(LOCATIONS_TOPIC, driverId, event).whenComplete((result, ex) -> {
                if (ex != null) log.error("send failed for {}", driverId, ex);
            });
        }
        logBatchMetrics();
    }

    // shows what linger.ms / batch.size actually do
    private void logBatchMetrics(){
        kafka.metrics().forEach((name, metric) -> {
            if (name.group().equals("producer-metrics")
            && (name.name().equals("records-per-request-avg") || name.name().equals("batch-size-avg"))){
                log.info("{} = {}", name.name(), metric.metricValue());

            }
        });

    }

    private double jitter(double max){
        return (random.nextDouble() * 2 -1 ) * max;
    }

}
