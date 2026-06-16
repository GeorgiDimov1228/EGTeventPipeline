# EGT Event Pipeline

Two Go services over Apache Kafka. **Service A** ingests events over HTTP and publishes to
Kafka; **Service B** consumes them, stores them in PostgreSQL, and serves them back over gRPC.
Runs with one `docker compose up`.

```
                POST /events  ->  202 / 400      produce (async)
   ┌────────┐                    ┌───────────┐                ┌─────────┐
   │ client │ ─────────────────▶ │ Service A │ ─────────────▶ │  Kafka  │
   └────────┘                    └───────────┘                └─────────┘
       │                                                           │
       │ gRPC                                                      │ consume
       │ GetEvent / ListEvents         ┌───────────────────────────┘
       │                               ▼
       │                         ┌───────────┐  insert        ┌──────────┐
       └───────────────────────▶ │ Service B │ ─────────────▶ │ Postgres │
                                 │ consumer  │ ◀───────────── │    16    │
                                 └───────────┘   query        └──────────┘
```

**Flow:** client → `POST /events` → Service A validates and produces to Kafka (async) →
Service B consumes, writes to Postgres (sync) → client reads back via gRPC.

### Architecture (rendered)

```mermaid
flowchart LR
    C([Client])
    A["Service A<br/>HTTP ingest + producer"]
    K{{"Kafka 3.7<br/>topic: events"}}
    B["Service B<br/>consumer + gRPC API"]
    P[("PostgreSQL 16")]

    C -->|"POST /events"| A
    A -->|"202 / 400"| C
    A -->|"produce (async)"| K
    K -->|"consume"| B
    B -->|"INSERT (sync)"| P
    C -->|"gRPC GetEvent / ListEvents"| B
    B -->|"SELECT"| P
```

### Request flow over time

```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant A as Service A
    participant K as Kafka
    participant B as Service B
    participant P as Postgres

    note over C,P: Write path (ingest)
    C->>A: POST /events (5-field JSON)
    A->>A: validate — all fields required
    alt invalid
        A-->>C: 400 Bad Request + reason
    else valid
        A-)K: produce to topic "events" (async)
        A-->>C: 202 Accepted
    end
    K-)B: consume
    B->>P: INSERT (sync, ON CONFLICT DO NOTHING)
    note over B,P: ingested_at = now() (set by Postgres)

    note over C,P: Read path (query)
    C->>B: gRPC GetEvent / ListEvents
    B->>P: SELECT
    P-->>B: rows
    B-->>C: Event(s)
```

## Event schema

Payload is a **[CloudEvents](https://cloudevents.io)-style envelope**: a generic wrapper around
any domain event. Five client-supplied fields below; the server adds `ingested_at`.

| field         | JSON type     | DB column                | required rule                |
|---------------|---------------|--------------------------|------------------------------|
| `event_id`    | string (UUID) | `UUID PRIMARY KEY`       | valid UUID                   |
| `event_type`  | string        | `TEXT NOT NULL`          | non-empty                    |
| `source`      | string        | `TEXT NOT NULL`          | non-empty                    |
| `payload`     | JSON object   | `JSONB NOT NULL`         | valid, non-empty JSON        |
| `occurred_at` | string        | `TIMESTAMPTZ NOT NULL`   | RFC3339 timestamp            |
| `ingested_at` | —             | `TIMESTAMPTZ DEFAULT now()` | server-assigned on write  |

Example body:

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "user.signup",
  "source": "auth-service",
  "payload": { "email": "player@example.com", "plan": "vip" },
  "occurred_at": "2026-05-27T10:00:00Z"
}
```

## Tech stack

| Component        | Choice                                  |
|------------------|-----------------------------------------|
| Language         | Go 1.25 (spec: 1.23+; pinned by `go.mod`/deps) |
| Messaging        | Apache Kafka 3.7 in KRaft mode          |
| Kafka client     | `github.com/segmentio/kafka-go`         |
| Database         | PostgreSQL 16                           |
| DB driver        | `github.com/jackc/pgx/v5` (+ `pgxpool`) |
| RPC              | `google.golang.org/grpc`                |
| Migrations       | `golang-migrate` (`migrate/migrate` image) |

## Quick start

Needs Docker (with Compose). No local Go — the services build inside the image.

```bash
docker compose up --build
```

Brings up Kafka (KRaft) and Postgres 16, runs two one-shot jobs — `kafka-init` (creates the
`events` topic and warms the group coordinator) and `migrate` (applies the DB schema) — then both
services. Ports:

| Service     | Port    | Purpose                       |
|-------------|---------|-------------------------------|
| Service A   | `8080`  | HTTP `POST /events`           |
| Service A   | `50051` | gRPC health                   |
| Service B   | `50052` | gRPC `GetEvent` / `ListEvents`|
| Postgres    | `5432`  | database                      |
| Kafka       | `9094`  | host-side broker listener     |

## Trying it out

### 1. Ingest an event — HTTP (curl)

```bash
curl -i -X POST localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{
    "event_id": "550e8400-e29b-41d4-a716-446655440000",
    "event_type": "user.signup",
    "source": "auth-service",
    "payload": { "email": "player@example.com", "plan": "vip" },
    "occurred_at": "2026-05-27T10:00:00Z"
  }'
# -> HTTP/1.1 202 Accepted
```

A missing/invalid field returns `400` with the reason, e.g. `event_id is required and must be a valid UUID`.

### 2. Read it back — gRPC ([grpcurl](https://github.com/fullstorydev/grpcurl))

gRPC reflection is on, so no `.proto` files needed:

```bash
# single record by id
grpcurl -plaintext -d '{"event_id":"550e8400-e29b-41d4-a716-446655440000"}' \
  localhost:50052 event.v1.EventService/GetEvent

# all records
grpcurl -plaintext -d '{}' localhost:50052 event.v1.EventService/ListEvents

# health checks (Service A on 50051, Service B on 50052)
grpcurl -plaintext localhost:50051 grpc.health.v1.Health/Check   # -> {"status":"SERVING"}
```

`payload` comes back as a JSON string inside the gRPC `Event` message.

### 3. Bruno collection (preferred)

The `bruno/` folder *is* the collection (plain-text `.bru` files) — no import/upload step:

- **Bruno app:** *Open Collection* → select the `bruno/` folder.
- **CLI (headless):** `npm i -g @usebruno/cli`, then `cd bruno && bru run` (services must be up).

Holds **Create Event** (→ 202) and **Invalid Event (400)**. The curl + grpcurl commands above
cover the same calls for a pure-CLI workflow, so Bruno is optional.

## Project layout

```
EGTeventPipeline/
├── docker-compose.yml             # one command: Kafka(KRaft) + Postgres + migrate + both services
├── Dockerfile                     # one multi-stage build; ARG SERVICE picks which binary
├── .dockerignore                  # keeps the build context lean
├── go.mod / go.sum                # module + dependency lock
│
├── proto/
│   ├── event.proto                # gRPC contract: EventService { GetEvent, ListEvents }
│   └── eventpb/                    # generated Go (committed, so no protoc needed to build)
│       ├── event.pb.go            #   messages
│       └── event_grpc.pb.go       #   client/server stubs
│
├── migrations/
│   ├── 000001_init.up.sql         # CREATE TABLE events
│   └── 000001_init.down.sql       # DROP TABLE events (rollback)
│
├── internal/                      # shared by both services so they can't drift
│   ├── event/
│   │   ├── event.go               #   Event envelope + Validate()  (one source of truth)
│   │   └── event_test.go          #   validation unit tests
│   ├── config/
│   │   └── config.go              #   env-var loader + shared defaults (topic, brokers)
│   └── grpcutil/
│       └── grpcutil.go            #   gRPC server bootstrap: health + reflection
│
├── cmd/service-a/
│   ├── main.go                    # HTTP POST /events + async Kafka producer + gRPC health
│   └── main_test.go               # tests: 202 on valid / 400 on invalid (Kafka faked)
│
├── cmd/service-b/
│   ├── main.go                    # Kafka consumer -> Postgres insert + gRPC GetEvent/ListEvents
│   └── main_test.go               # tests: scanEvent row -> proto mapping (DB faked)
│
└── bruno/                         # example API calls (Create Event -> 202, Invalid Event -> 400)
    ├── bruno.json
    ├── Create Event.bru
    └── Invalid Event.bru
```

- **`cmd/`** — the two runnable services (two `main` packages).
- **`internal/`** — shared code both services reuse so they can't drift: `event` (envelope +
  validation), `config` (env loader + defaults), `grpcutil` (gRPC health/reflection bootstrap).
- **`proto/`** — the gRPC API contract + generated code.
- **`migrations/`** — the database schema.
- **`docker-compose.yml` + `Dockerfile`** — how it all boots locally.
- **`bruno/`** — example requests for the reviewer.

## Design decisions & trade-offs

- **Async producer + `202 Accepted`.** Service A enqueues to Kafka via `kafka-go` async mode and
  returns immediately; delivery happens in the background (errors go to a completion callback).
  `202` means *accepted for processing*, not *durably stored* — the right semantic for
  fire-and-forget ingestion. A stronger guarantee needs a synchronous ack or transactional outbox
  (see *Improvements*).
- **Manual offset commit + idempotent insert = at-least-once.** Service B fetches a message, writes
  it, *then* commits the offset. A crash between write and commit means redelivery, which is safe:
  `event_id` is the primary key and the insert uses `ON CONFLICT (event_id) DO NOTHING`.
- **Log-and-continue.** Per the spec, a message that fails to parse or insert is logged and skipped
  (offset still committed) so one poison message can't wedge the pipeline. Production would route
  these to a dead-letter topic.
- **Event time vs. ingestion time.** `occurred_at` (client) and `ingested_at` (server) stay
  separate — the distinction that matters for late/out-of-order events in any streaming system.
- **Partition key = `source`.** Events from one source land on the same partition, preserving their
  relative order.
- **Standard gRPC health service.** Service A's health endpoint is the off-the-shelf
  `grpc.health.v1.Health` — no custom proto, and tools/orchestrators already understand it.
- **gRPC reflection on both servers** so `grpcurl` works without shipping `.proto` files.
- **Explicit `::uuid` / `::jsonb` casts** in the SQL so behaviour never depends on driver type
  inference; `JSONB` (not `TEXT`) lets Postgres validate and index the payload.
- **Shared `internal/` packages** give the producer and consumer one validation path (`event`) and
  one copy each of the config loader (`config`) and gRPC bootstrap (`grpcutil`).
- **Graceful shutdown.** Both services trap `SIGINT`/`SIGTERM`: Service A drains the HTTP server and
  `GracefulStop`s gRPC; Service B cancels the consumer loop, waits for the in-flight message, then
  closes the gRPC server, Kafka reader, and Postgres pool.
- **`kafka-init` one-shot.** On a cold start the broker reports healthy a beat before its group
  coordinator is ready; a consumer that connects that early gets `COORDINATOR_NOT_AVAILABLE` and
  kafka-go does not recover. The init job creates the topic and warms the coordinator (joins a
  throwaway group) so Service B joins cleanly on the very first `docker compose up`.

## Concurrency & shutdown

Each service runs several goroutines over a few shared resources, so two things matter: what is
actually shared, and how the process stops cleanly.

**Goroutines.** Service A: the HTTP server (one goroutine per request) and the gRPC server.
Service B: the gRPC server (one goroutine per RPC) plus a single consumer goroutine.

**No mutexes needed.** The only cross-goroutine resources are already concurrency-safe:

- `pgxpool.Pool` — shared by the consumer (inserts) and every gRPC handler; a *pool* leases a
  connection per call and locks internally, so concurrent use is safe by design.
- `kafka.Writer` — shared by all in-flight HTTP requests; documented safe for concurrent use.

We keep no shared *mutable* state of our own (the gRPC server struct only carries the pool, set
once at startup), so there is nothing to guard. A mutex would only serialise work the pool exists
to parallelise.

**Shutdown is signal-driven.** `signal.NotifyContext(SIGINT, SIGTERM)` returns a context cancelled
when the process is asked to stop (`docker stop` / Kubernetes send `SIGTERM`; Ctrl-C sends
`SIGINT`). That one context does double duty: `<-ctx.Done()` is the "begin shutdown" trigger in
`main`, and the same `ctx` is passed into `reader.FetchMessage(ctx)` so the blocking Kafka read
unblocks instead of hanging. The *graceful* part is the ordered cleanup that follows — drain the
HTTP server (`Shutdown`), `GracefulStop` the gRPC server, then close the Kafka reader/writer and DB
pool.

**One channel, for ordering — not locking.** Service B waits on a `done` channel so the deferred
`pool.Close()` runs only *after* the consumer goroutine has exited; otherwise shutdown could close
the pool mid-`INSERT`. (A `sync.WaitGroup` would be equivalent.)

## Running the unit tests

```bash
go test ./...
```

Covered — the dependency-free core logic (no Kafka/DB needed):

- `internal/event` — envelope validation, table-driven (shared by both services).
- `cmd/service-a` — the ingest handler returns **202** and publishes on valid input, **400** with
  no publish on invalid input (Kafka faked via a small `publisher` interface).
- `cmd/service-b` — `scanEvent` maps a DB row to the proto message (RFC3339 timestamps, payload
  passthrough), faking the row via the `scannable` interface.

The DB queries and the Kafka consume loop are exercised by the end-to-end `docker compose` run;
automating them would use an integration harness such as [testcontainers](https://testcontainers.com/)
(noted under *Improvements*).

## Local development (without Docker)

Start just the infra, then run the services against the host-side Kafka listener:

```bash
docker compose up -d kafka postgres migrate
go run ./cmd/service-a   # defaults to KAFKA_BROKERS=localhost:9094, :8080 / :50051
go run ./cmd/service-b   # defaults to localhost:9094 + localhost:5432, :50052
```

All config is via env vars (`HTTP_ADDR`, `GRPC_ADDR`, `KAFKA_BROKERS`, `KAFKA_TOPIC`,
`KAFKA_GROUP`, `DATABASE_URL`) with sensible local defaults.

### Regenerating gRPC code

The generated files in `proto/eventpb/` are committed, so this is only needed if you edit the proto:

```bash
protoc --proto_path=proto \
  --go_out=proto/eventpb --go_opt=paths=source_relative \
  --go-grpc_out=proto/eventpb --go-grpc_opt=paths=source_relative \
  event.proto
```

## Possible improvements

Out of scope for the task, but the natural next steps: dead-letter topic for failed messages,
transactional outbox (or synchronous produce) for stronger delivery guarantees, pagination on
`ListEvents`, retries/backoff on transient DB errors, integration tests with testcontainers
(real Kafka + Postgres), and Prometheus metrics + structured logging.
