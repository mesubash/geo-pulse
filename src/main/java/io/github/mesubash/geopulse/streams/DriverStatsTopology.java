package io.github.mesubash.geopulse.streams;

import io.github.mesubash.geopulse.event.LocationEvent;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;

import java.time.Duration;

import static io.github.mesubash.geopulse.config.KafkaTopicConfig.DRIVER_SPEED_TOPIC;
import static io.github.mesubash.geopulse.config.KafkaTopicConfig.LOCATIONS_TOPIC;

@Configuration
@EnableKafkaStreams // Boot builds the StreamsBuilder from spring.kafka.streams.* and starts KafkaStreams
class DriverStatsTopology {

    static final String DRIVERS_PER_ZONE_STORE = "drivers-per-zone";

    @Bean
    KStream<String, LocationEvent> driverStats(StreamsBuilder builder) {
        var eventSerde = new JacksonJsonSerde<>(LocationEvent.class).noTypeInfo().ignoreTypeHeaders();

        KStream<String, LocationEvent> locations =
                builder.stream(LOCATIONS_TOPIC, Consumed.with(Serdes.String(), eventSerde));

        // 1) STATELESS -> WINDOWED: max speed per driver per 1-minute tumbling window.
        //    Key is already driverId, so groupByKey needs no repartition topic.
        locations
                .mapValues(LocationEvent::speedKm)
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Double()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1))) // window by event time
                .reduce(Math::max, Materialized.<String, Double, WindowStore<Bytes, byte[]>>as("max-speed-per-minute"))
                .toStream((window, max) -> window.key() + "@" + window.window().startTime())
                .to(DRIVER_SPEED_TOPIC, Produced.with(Serdes.String(), Serdes.Double()));

        // 2) TABLE AGGREGATION: how many drivers are in each ~1 km grid zone right now.
        //    toTable = latest event per driver. groupBy(zone) re-keys -> Streams creates a repartition topic.
        //    When a driver moves zone, the KTable sends "-1 old zone, +1 new zone" -> counts stay correct.
        locations
                .toTable(Materialized.with(Serdes.String(), eventSerde))
                .groupBy((driverId, e) -> KeyValue.pair(zoneOf(e), driverId), Grouped.with(Serdes.String(), Serdes.String()))
                .count(Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as(DRIVERS_PER_ZONE_STORE));

        return locations;
    }

    // 0.01 deg grid cell (~1.1 km); floor keeps cell boundaries consistent
    static String zoneOf(LocationEvent e) {
        return "%.2f,%.2f".formatted(Math.floor(e.lat() * 100) / 100, Math.floor(e.lon() * 100) / 100);
    }
}
