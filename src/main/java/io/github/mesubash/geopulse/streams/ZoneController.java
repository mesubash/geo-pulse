package io.github.mesubash.geopulse.streams;

import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.TreeMap;

/** Interactive query: read the Streams state store directly, no extra database. */
@RestController
class ZoneController {

    private final StreamsBuilderFactoryBean streams;

    ZoneController(StreamsBuilderFactoryBean streams) {
        this.streams = streams;
    }

    // ponytail: local store only -> with several instances each one answers for its own partitions;
    // a full answer needs KafkaStreams.metadataForAllStreamsClients() + forwarding to the other instances
    @GetMapping("/zones")
    Map<String, Long> driversPerZone() {
        var store = streams.getKafkaStreams().store(StoreQueryParameters.fromNameAndType(
                DriverStatsTopology.DRIVERS_PER_ZONE_STORE, QueryableStoreTypes.<String, Long>keyValueStore()));
        Map<String, Long> zones = new TreeMap<>();
        try (var all = store.all()) {
            all.forEachRemaining(kv -> {
                if (kv.value > 0) zones.put(kv.key, kv.value);
            });
        }
        return zones;
    }
}
