# geo-pulse

Real-time driver location streaming (Uber-like) built to learn **Apache Kafka** in depth.

Drivers publish GPS updates → Kafka → Redis GEO (latest position) → WebSocket → live map for riders.

## Stack
Java 25 · Spring Boot 4 · Apache Kafka (KRaft) · Redis · WebSocket · Docker Compose

## Status
Work in progress — built incrementally, one Kafka concept at a time.
