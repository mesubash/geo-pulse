package io.github.mesubash.geopulse.event;

import java.time.Instant;

public record LocationEvent (
    String driverId,
    double lat,
    double lon,
    double speedKm,
    Instant timestamp
){}
