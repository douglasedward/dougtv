# dougtv

A live-streaming platform: RTMP ingest, an adaptive transcode ladder, WebSocket chat at scale, and realtime viewer analytics — built polyglot on an event spine, with the observability to actually see it working under load.

---

## The system

Everything follows one path: a broadcaster goes live, and that single event propagates through media, the event bus, the edge, and analytics.

```mermaid
flowchart LR
    OBS([Broadcaster / OBS])
    VIEW([Viewer / browser])

    subgraph edge["Edge — Go"]
        ING[ingest<br/>RTMP]
        WSG[ws-gateway<br/>WebSocket fanout]
    end

    subgraph media["Media — Go"]
        TR[transcoder<br/>ffmpeg ladder]
    end

    subgraph rt["Realtime"]
        CHAT[chat + presence<br/>Go]
        MOD[moderation<br/>Python]
    end

    subgraph ctl["Control plane — NestJS"]
        CTRL[control<br/>10 modules]
    end

    subgraph an["Analytics — Go"]
        AING[analytics/ingest]
    end

    BUS{{NATS JetStream}}
    PG[(Postgres)]
    RD[(Redis)]
    CH[(ClickHouse)]
    S3[(SeaweedFS / S3)]

    OBS -->|RTMP| ING
    ING -.->|validate key · fail closed| CTRL
    ING -->|raw| TR
    ING -->|stream.started| BUS
    TR -->|HLS renditions| S3
    S3 -->|playback| VIEW

    VIEW <-->|WebSocket| WSG
    WSG <--> CHAT
    CHAT -.->|classify · 25ms · fail open| MOD
    CHAT --> RD
    WSG -->|viewer.joined| BUS
    CHAT -->|chat.message_sent| BUS

    BUS --> CTRL
    BUS --> AING
    AING --> CH
    CTRL --> PG
    CH -->|live dashboards| VIEW
```

Solid arrows are asynchronous or data-plane; dashed arrows are synchronous RPC, each annotated with its failure direction.

---

## Services

Seven services. A separate process must earn its existence with a distinct scaling profile, a distinct runtime, or a hard problem worth isolating — domain tidiness does not qualify.

### Depth tier — Go

| Service            | Scales with    | The hard problem it owns                                                                                   |
| ------------------ | -------------- | ---------------------------------------------------------------------------------------------------------- |
| `edge/ingest`      | Broadcasters   | RTMP connection lifecycle, stream-key auth, publishing `stream.started` exactly once under reconnect churn |
| `edge/ws-gateway`  | Viewers        | Backpressure on slow clients, fanout, graceful drain of 10k connections on redeploy                        |
| `realtime/chat`    | Message rate   | Ordering, rate limiting, the moderation hop, fanout back to the gateway. Absorbs presence                  |
| `media/transcoder` | CPU            | ffmpeg ladder orchestration, HLS segmenting, job failure and retry. Absorbs thumbnails                     |
| `analytics/ingest` | Event firehose | Batching, at-least-once dedup, high-cardinality writes                                                     |

### Breadth tier — NestJS

`services/control` is one application containing ten modules: `identity`, `channel`, `catalog`, `stream-session`, `recording`, `billing`, `notifications`, `webhooks`, `jobs`, `analytics-api`.

Domain boundaries are preserved as **lint-enforced module boundaries** — a module is reachable only through its public `index.ts`. That discipline is what keeps extraction cheap if one of them ever earns its own process.

### ML tier — Python

`services/ml/moderation` — FastAPI. The one place Python earns its runtime, and the source of the system's most instructive constraint: a synchronous inference call sitting in the chat hot path, which must never be able to take chat down.

### Frontend

`apps/web` — Next.js, with route groups for the viewer experience and the broadcaster studio.

---

## Design decisions

### Service count is allocated by learning per hour

The original design had 22 services. Ten were byte-identical NestJS applications differing only in name and port; two of those pointed at the same Postgres database.

Because this project has no users, operational cost was never the binding constraint — "too much ops" was the wrong objection. The real ones: the tenth CRUD service teaches nothing the second did; shared-database microservices carry every cost of the split and none of the benefit; and empty services read as generated scaffold rather than applied judgment.

Collapsing the control tier also _fixed_ the shared database — with one writer, one Postgres is simply correct.

### Protobuf is the single schema source

Both synchronous contracts (gRPC) and asynchronous ones (events) are generated from `packages/proto`, targeting Go and TypeScript. The earlier design defined events as TypeScript interfaces, which the Go services — the ones publishing most of those events — could not use at all.

`buf lint` and `buf breaking` run in CI, so a breaking schema change fails at PR time.

### Every event carries an envelope

```proto
message EventEnvelope {
  string event_id     = 1;  // UUID — the consumer's dedup key
  string type         = 2;  // "dougtv.stream.v1.started"
  string source       = 3;  // "edge/ingest"
  google.protobuf.Timestamp occurred_at = 4;
  string subject      = 5;  // partition key, usually channel_id
  string traceparent  = 6;  // W3C — carries the trace across the async gap
  uint32 schema_version = 7;
  google.protobuf.Any payload = 8;
}
```

Two fields do the heavy lifting. `event_id` makes at-least-once delivery survivable — consumers dedup on it, and that is the entire idempotency story. `traceparent` keeps traces alive across the bus; without it a trace dies at the publish call and end-to-end debugging becomes guesswork.

Subjects follow `dougtv.<domain>.<version>.<event>`, across three streams with deliberately different retention: `STREAM_LIFECYCLE` (long, replayable, an audit trail), `CHAT` (hours), `VIEWER` (short, hard-limited — the firehose, where some loss beats falling over).

### One writer per store

| Store       | Writer                    | Role                                                                                  |
| ----------- | ------------------------- | ------------------------------------------------------------------------------------- |
| Postgres    | `control`                 | System of record, schema per module, no cross-module joins                            |
| Redis       | `chat`, `ws-gateway`      | Ephemeral only — presence counters, rate limits, session routing. Never authoritative |
| ClickHouse  | `analytics/ingest`        | Append-only analytics, read by the `analytics-api` module                             |
| S3 origin   | `transcoder`, `recording` | HLS segments, recordings, thumbnails                                                  |
| Meilisearch | `catalog`, via events     | Derived index — never written directly                                                |

### Synchronous calls declare their failure direction

gRPC is used only where the caller genuinely cannot proceed without an answer. Everything else goes on the bus. Each sync dependency gets a timeout, a breaker, and a stated direction:

| Call                                     | Budget | On failure                                        |
| ---------------------------------------- | ------ | ------------------------------------------------- |
| `ingest → control` — validate stream key | 200ms  | **Fail closed** — no answer, no stream            |
| `chat → moderation` — classify message   | 25ms   | **Fail open** — deliver and flag for async review |
| `ws-gateway → chat` — presence count     | 50ms   | **Fail open** — serve stale from Redis            |

Getting this right per dependency is most of what designing for partial failure actually means.

### No unbounded queues

Every buffer — WebSocket send buffers, fanout channels, transcode job queues, ClickHouse batch buffers — declares a capacity and a documented policy for what happens when it fills. A slow WebSocket client is disconnected with a reason rather than allowed to degrade the other 9,999. Unbounded Go channels turn a slow consumer into an OOM kill twenty minutes later, and they hide the backpressure decision that is the point of the exercise.

### Observability is a component, not a cross-cutting afterthought

Backpressure, consumer lag, and partial failure are invisible until instrumented. The stack — OTel Collector → Tempo, Prometheus, Loki, with Grafana over the top — is treated as a first-class part of the system, alongside `tools/loadgen`, a Go harness that simulates viewers and **is deliberately able to misbehave**: slow readers that stop draining their socket, abrupt disconnects, reconnect storms, duplicate sends. A harness that only simulates well-behaved clients reports that everything is fine right up until real clients prove otherwise.

Every service emits RED metrics, propagates trace context across both gRPC and NATS, and logs with `trace_id` attached. Domain metrics are chosen to make lessons visible — `ws_send_buffer_depth` is the backpressure lesson expressed as a gauge, and NATS consumer lag sits on the front page of every dashboard because it identifies which component is losing the race before anything visibly breaks.

---

## Repository layout

```
apps/web                          Next.js — viewer + broadcaster studio
services/
  control                         NestJS — ten modules
  edge/{ingest,ws-gateway}        Go
  realtime/chat                   Go
  media/transcoder                Go
  analytics/ingest                Go
  ml/moderation                   Python / FastAPI
packages/
  go/{telemetry,health,shutdown}  Shared Go libraries
  proto                           Protobuf — the single schema source
tools/loadgen                     Go — load harness
infra/
  k3d, k8s, observability         Cluster, manifests, Helm values, dashboards
  compose                         Local dependencies
docs/
  adr, superpowers/{specs,plans}  Decisions, architecture spec, phase plans
```

Every Go service follows the same shape: `cmd/<name>/main.go` wires telemetry, health, and graceful shutdown; `internal/config` is pure env parsing; `internal/server` builds the handler tree and owns no process lifecycle.

---

## Roadmap

Phases follow the live-stream path, because that is the dependency order. **Every phase exits on a measurement, not a feature** — "chat works" is a feature checkpoint and teaches nothing; "10k connections, p99 published, and a writeup of what broke first" is a learning checkpoint.

| Phase                  | Capability                                           | Exit criterion                                                            | Status  |
| ---------------------- | ---------------------------------------------------- | ------------------------------------------------------------------------- | ------- |
| 0 · Foundation         | Cluster, observability, CI, instrumentation template | A Go service deploys via CI and its traces are queryable in Tempo         | ✅ Done |
| 1 · Media pipeline     | RTMP → transcode ladder → HLS → playback             | OBS to browser at three renditions, glass-to-glass latency measured       | ⬜ Next |
| 2 · Event spine        | JetStream, envelope, idempotent consumers, DLQ       | Consumer killed mid-stream and replayed with zero duplicate side effects  | ⬜      |
| 3 · Edge concurrency   | `ws-gateway` + `chat` under real load                | 10k connections sustained, p99 published, postmortem of the first failure | ⬜      |
| 4 · Realtime analytics | Events → ClickHouse → live dashboards                | Sub-second viewer graph while 10k simulated viewers drive it              | ⬜      |

Each phase closes with a deliberate chaos exercise — kill a pod mid-load, partition NATS, hang moderation — and ships a Grafana dashboard as an artifact.

**Current status: Phase 0 complete.** The deploy-and-observe loop works end to end — `make cluster-up && make observability && make deploy && make smoke` takes a bare machine to a k3d cluster serving an instrumented Go service whose traces are queryable in Tempo, asserted automatically rather than eyeballed.

What exists today is `services/control` (the ten-module NestJS app), `services/edge/ws-gateway` (the Go pilot service and the instrumentation template every later Go service is generated from), the shared `packages/go` libraries, and the protobuf contracts. Services marked Phase 1–4 above deliberately **do not exist yet** — each is created in the phase that builds it, because empty scaffolds teach nothing and read as unapplied judgment.

---

## Documentation

- [Architecture spec](docs/superpowers/specs/2026-08-06-dougtv-architecture-reframe-design.md) — the full design: topology, contracts, data ownership, observability, error handling, testing
- [Phase 0 plan](docs/superpowers/plans/2026-08-06-phase-0-foundation.md) — 16 TDD tasks
- [ADR-0001](docs/adr/0001-architecture-reframe.md) — why 22 services became 7, and the criteria for splitting one back out
- [CLAUDE.md](CLAUDE.md) — repository conventions and current-state guidance

## Running it

Prerequisites: Docker, Go 1.26, Node 22, pnpm 9, and `brew install k3d kubectl helm`. `buf` is a workspace devDependency, so `pnpm install` provides it — nothing to install by hand. On macOS the Docker daemon can come from Colima — `colima start --cpu 4 --memory 6`; the observability stack needs roughly 3 GB inside the VM.

```bash
pnpm install
cp .env.example .env
```

`make` is the entry point:

```bash
make test           # go test -race + pnpm test
make lint           # pnpm lint + go vet
make cluster-up     # local k3d cluster (k3s in Docker — k3s has no macOS build)
make observability  # OTel Collector, Tempo, Loki, Prometheus, Grafana
make deploy         # build, import and deploy ws-gateway
make smoke          # assert traces reach Tempo — the Phase 0 exit criterion
make cluster-down
```

Grafana — dashboards, and Explore → Tempo to open a trace:

```bash
kubectl -n observability port-forward svc/kube-prometheus-stack-grafana 3001:80
# http://localhost:3001 — admin / dougtv
```

Local dependencies for Phase 1 onward (Postgres, Redis, NATS, ClickHouse, Meilisearch):

```bash
docker compose -f infra/compose/docker-compose.infra.yml \
               -f infra/compose/docker-compose.dev.yml up
```

## Stack

Go 1.26 · NestJS 11 / Node 26 · Python 3.14 / FastAPI · Next.js 15 · pnpm workspaces + Turborepo · protobuf / buf · NATS JetStream · Postgres · Redis · ClickHouse · SeaweedFS (S3) · Meilisearch · k3s (k3d locally) · OpenTelemetry · Tempo · Prometheus · Loki · Grafana

## Broadcast to it locally

```bash
make infra-up                 # Postgres in Compose
make migrate                  # create the schemas
make seed                     # prints a stream key — it is shown once and only its hash is stored

make run-control              # terminal 1
make run-ingest               # terminal 2
```

Point OBS at `rtmp://localhost:1935/live` with the printed key as the stream
key, or publish with ffmpeg:

```bash
ffmpeg -re -f lavfi -i testsrc=size=1280x720:rate=30 \
       -c:v libx264 -preset ultrafast -g 60 \
       -f flv rtmp://localhost:1935/live/<STREAM_KEY>
```

`STREAM_KEY=<key> make stream-test` asserts the whole path: the publish is
accepted, a session row is opened and closed with a reason, and an unknown key
is refused.

Video is accepted and discarded in Phase 1a — the transcode ladder and player
arrive in Phase 1b.
