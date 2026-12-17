# geo-pulse

Real-time driver location streaming (Uber-like), built to learn **Apache Kafka** in depth.

Simulated drivers publish GPS updates → Kafka → Redis GEO (latest position) → WebSocket → live map,
plus a compacted "latest position" topic fed by an exactly-once pipeline, and Kafka Streams analytics.

![Live map: 50 simulated drivers streaming through Kafka](docs/demo.gif)

## Stack
Java 25 · Spring Boot 4.2 · Apache Kafka 4.1 (KRaft, single broker) · Kafka Streams · Redis 7.4 ·
WebSocket + Leaflet · Docker Compose · Testcontainers

## Architecture

```mermaid
flowchart LR
    SIM[DriverSimulator<br/>50 drivers / 3 s] -->|key = driverId| LOC[(geo.locations<br/>6 partitions)]

    LOC -->|group location-svc<br/>@KafkaListener x3| GEO[(Redis GEO<br/>drivers:geo)]
    LOC -->|group fanout-svc| PUB{{Redis Pub/Sub<br/>drivers:updates}}
    PUB --> WS[WebSocket /ws/drivers] --> MAP[Leaflet map<br/>index.html]

    LOC -->|group latest-svc<br/>transactional| LATEST[(driver-latest<br/>compacted)]
    LOC -->|Kafka Streams<br/>geo-pulse-streams| SPEED[(geo.driver-speed)]
    LOC -.->|Kafka Streams| ZONES[state store<br/>drivers-per-zone] --> API[GET /zones]

    LOC -.->|poison / invalid| DLT[(geo.locations.DLT)]
```

| Topic | Partitions | Policy | Written by |
|---|---|---|---|
| `geo.locations` | 6 | delete | simulator (idempotent producer) |
| `geo.locations.DLT` | 6 | delete | `DefaultErrorHandler` → `DeadLetterPublishingRecoverer` |
| `driver-latest` | 6 | **compact** | transactional forwarder (exactly-once) |
| `geo.driver-speed` | 6 | delete | Kafka Streams (1-min windowed max speed) |

| Consumer group | Code | Commit style |
|---|---|---|
| `location-svc` | `location/LocationListener` | container, `ack-mode: batch` (at-least-once) |
| `fanout-svc` | `fanout/FanoutListener` | container, starts at `latest` |
| `latest-svc` | `latest/TransactionalLatestForwarder` | offsets inside the producer transaction |
| `geo-pulse-streams` | `streams/DriverStatsTopology` | Kafka Streams, `at_least_once` |

## Run

```bash
./mvnw spring-boot:run          # starts Kafka, Kafka UI, Redis via compose.yaml, then the app
```

| URL | What |
|---|---|
| http://localhost:8080 | live map |
| http://localhost:8081 | Kafka UI (topics, messages, consumer groups, lag) |
| http://localhost:8080/zones | drivers per ~1 km zone (Kafka Streams interactive query) |
| http://localhost:8080/actuator/metrics/kafka.consumer.fetch.manager.records.lag.max | consumer lag |

More instances of the same jar (consumers only):

```bash
java -jar target/geo-pulse-0.0.1-SNAPSHOT.jar --server.port=8082 --geo.simulator.enabled=false
```

Experiment switches (`application.yaml` → `geo.*`):

| Property | Effect |
|---|---|
| `geo.simulator.drivers` / `interval-ms` | load |
| `geo.location.concurrency` | listener threads per instance |
| `geo.location.delay-ms` | slow consumer → lag |
| `geo.latest.abort-every` | abort every N-th transaction |

Tests (real Kafka + Redis in Testcontainers): `./mvnw test`

## Kafka design decisions

- **Key = `driverId`.** Same key → same partition → per-driver ordering. Ordering is only per partition, never topic-wide.
- **6 partitions** = max 6 active consumers per group. Partitions can be added later but that remaps keys, so chosen up front.
- **Producer:** `acks=all`, `enable.idempotence=true`, `max.in.flight=5`, `linger.ms=20`. Idempotence removes duplicates from *retries*, not from an app that re-sends after a restart (new producer id).
- **At-least-once + idempotent processing.** Commit after processing; `GEOADD` overwrites, so redelivered records are harmless.
- **Explicit topic creation** (`NewTopic` beans, broker auto-create off), so a typo can't create a topic.
- **Cooperative-sticky assignor** (classic protocol): only moved partitions stop during a rebalance.
- **Two groups on one topic** (`location-svc`, `fanout-svc`): each has its own offsets, so a slow map never slows the GEO writer.
- **Redis Pub/Sub between Kafka and WebSockets:** partitions are split across instances, but a browser can be on any instance.
- **Error handling:** `ErrorHandlingDeserializer` turns a poison pill into an error-handler event instead of an endless `poll()` failure. Invalid data is not retried; transient errors are retried twice, then dead-lettered with the original bytes and exception headers.
- **Exactly-once** only where output is a Kafka topic (`driver-latest`): consume → produce → `sendOffsetsToTransaction` → commit, with `read_committed` readers.

## Experiment results (measured on this laptop)

| Step | Experiment | Result |
|---|---|---|
| 2 | key → partition | `d1` always on p1; consumer output grouped by partition, not send order |
| 3 | batching, 50 drivers, `linger.ms=20` | `records-per-request-avg = 50` (a whole tick in 1 request), `batch-size-avg ≈ 1.4 KB` — `linger.ms` decides, 16 KB `batch.size` never fills |
| 4 | key spread | 50 keys over 6 partitions is uneven: p1 ≈ 13 records/tick, p3 ≈ 5 |
| 5 | `Runtime.halt()` mid-batch | restart resumed from the last commit: 19 records processed twice, 0 lost |
| 6 | 3 instances, cooperative-sticky | 2-phase rebalance, unaffected partitions kept consuming. Found: `commitSync()` throws `RebalanceInProgressException` during a cooperative rebalance — must be caught |
| 7 | `@KafkaListener` concurrency 3 | 3 consumer threads × 2 partitions |
| 8 | new group `fanout-svc` | with `earliest` it replayed 1143 historic events to the map in 7 s → switched to `latest` |
| 9 | bad JSON + lat=999 | both in DLT without retries, original bytes kept; groups not blocked |
| 10 | compaction (`segment.ms=10s`) | 7851 records written → 201 kept on disk (51 keys + active segments) |
| 11 | abort every 2nd transaction | live: `read_uncommitted` 800 records, `read_committed` 400 — each driver exactly once per tick. Abort without `flush()` drops buffered records client-side, so nothing aborted reaches the log |
| 12 | 100 ms/record, 1 thread | lag +130 / 15 s. With `max.poll.records=100` (10 s per poll) scaling out caused a **rebalance storm** (`UNKNOWN_MEMBER_ID` from SyncGroup). With `max.poll.records=10`, 3 instances drained lag at ≈ 14 records/s |
| 13 | Kafka Streams | 42 zones / 51 drivers via `/zones`; changelog + repartition topics created automatically; poison record skipped by `LogAndContinueExceptionHandler` |

## Project layout

```
io.github.mesubash.geopulse
├── event/      LocationEvent record
├── simulator/  fake drivers → producer
├── config/     topics, error handler + DLT
├── location/   location-svc → Redis GEO
├── fanout/     fanout-svc → Redis Pub/Sub → WebSocket
├── latest/     transactional forwarder → driver-latest
└── streams/    Kafka Streams topology + /zones
```

## License
[MIT](LICENSE)
