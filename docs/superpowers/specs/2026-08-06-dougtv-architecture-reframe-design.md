# dougtv Architecture Reframe — Design

**Date:** 2026-08-06
**Status:** Approved
**Supersedes:** the 22-service topology in commit `bbd6139`

## Context

dougtv is a live-streaming platform built as a combined **learning vehicle and portfolio piece**. There are no real users and none are planned. The author works on it at 50+ hrs/week and has stated that **depth matters more than breadth or completion**.

The initial scaffold defined 22 deployable services across three runtimes (Go, NestJS, Python), plus 3 frontends, with Docker Swarm as the deploy target. Every service was a hello-world.

### Why the original topology was rejected

Because there are no users, operational cost is not the binding constraint — so "22 services is too much ops" was the wrong objection. The real problems were:

1. **Zero marginal learning across the CRUD tier.** Ten byte-identical NestJS services (`identity`, `channel`, `catalog`, `billing`, `stream-session`, `recording`, `notifications`, `job-scheduler`, `webhook-receiver`, `admin-api`) differed only in name and port. The tenth teaches nothing the second didn't.
2. **Shared-database microservices.** `identity` and `channel` were both pointed at the same logical Postgres database, giving every cost of the split and none of the benefit.
3. **Empty services are portfolio liabilities.** Breadth of unimplemented directories reads to a reviewer as generated scaffold with no judgment applied. Depth in one hot path reads as competence.
4. **Nothing could generate load or show what was happening.** No load harness, no tracing, no metrics. Backpressure, consumer lag, and partial failure are invisible until instrumented — and they are precisely what the author wants to learn.

### Allocation principle

**A separate process must earn its existence with a distinct scaling profile, a distinct runtime, or a hard problem worth isolating.** Domain tidiness does not qualify. Service count is allocated by learning-per-hour: collapse where marginal learning is zero, expand where hard problems live.

---

## 1. Service topology

Target: **7 services + 1 frontend + 1 load harness**, down from 22 + 3.

### 1.1 Depth tier — Go (5 services)

| Service                     | Scaling axis              | Hard problem it exists to teach                                                                 |
| --------------------------- | ------------------------- | ----------------------------------------------------------------------------------------------- |
| `services/edge/ingest`      | Broadcasters              | RTMP lifecycle, stream-key auth, publishing `stream.started` exactly once under reconnect churn |
| `services/edge/ws-gateway`  | Viewers (10k connections) | Backpressure on slow clients, fanout, graceful drain on redeploy                                |
| `services/realtime/chat`    | Message rate              | Ordering, rate limiting, the moderation hop, fanout to gateway                                  |
| `services/media/transcoder` | CPU / distinct hardware   | ffmpeg ladder orchestration, HLS segmenting, job failure and retry                              |
| `services/analytics/ingest` | Event firehose            | Batching, at-least-once dedup, high-cardinality ingest                                          |

### 1.2 Breadth tier — NestJS (1 service)

`services/control` — a single NestJS application containing ten modules: `identity`, `channel`, `catalog`, `stream-session`, `recording`, `billing`, `notifications`, `webhooks`, `jobs`, `analytics-api`.

Domain boundaries are preserved as module boundaries and enforced with module-level import rules (lint-enforced), not network calls. This keeps future extraction cheap while removing distributed transactions from the problem set.

### 1.3 ML tier — Python (1 service)

`services/ml/moderation` — FastAPI. The one place Python earns its runtime. Deliberately retained because it creates an instructive problem: a synchronous inference call sitting in the chat hot path. `recommendation` becomes a module here in a later phase, not now.

### 1.4 Frontend

`apps/web` — one Next.js application with route groups for viewer and broadcaster studio. Split out when auth or deploy cadence actually diverges.

### 1.5 New components

- `tools/loadgen` — Go load harness (see §4).
- `infra/observability/` — OTel Collector, Prometheus, Tempo, Loki, Grafana manifests (see §4).

### 1.6 Collapse mapping

| Original                                                                                                                                                                                                                                      | Disposition                                                                                                                                      |
| --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `control/identity`, `control/channel`, `control/catalog`, `control/billing`, `control/analytics-api`, `media/stream-session`, `media/recording`, `realtime/notifications`, `cross/job-scheduler`, `cross/webhook-receiver`, `cross/admin/api` | → modules inside `services/control`                                                                                                              |
| `realtime/presence`                                                                                                                                                                                                                           | → merged into `realtime/chat` (a Redis counter plus heartbeat does not warrant a process, and a separate process adds a hop to the hottest path) |
| `media/thumbnail`                                                                                                                                                                                                                             | → merged into `media/transcoder` (an ffmpeg call against a source the transcoder already holds open; Python buys nothing)                        |
| `control/recommendation`                                                                                                                                                                                                                      | → deferred; later becomes a module in `services/ml`                                                                                              |
| `cross/admin/web`                                                                                                                                                                                                                             | → deferred entirely                                                                                                                              |
| `apps/broadcaster-studio`                                                                                                                                                                                                                     | → route group inside `apps/web`                                                                                                                  |
| `realtime/moderation`                                                                                                                                                                                                                         | → **moved** to `services/ml/moderation`, then deepened                                                                                           |
| `edge/ingest`, `edge/ws-gateway`, `realtime/chat`, `media/transcoder`, `control/analytics-ingest`                                                                                                                                             | → retained in place and deepened                                                                                                                 |

Note on path collision: `services/control/` currently holds sub-service directories. After the collapse it becomes a single NestJS application root (`services/control/src/modules/<name>/`), so the existing `services/control/analytics-ingest` Go service moves to `services/analytics/ingest` to avoid nesting a Go service inside a Node package.

### 1.7 Orchestration

**Docker Swarm is replaced by k3s.** At 7 services the operational burden is comparable, but learning-per-hour is materially higher and the observability ecosystem being adopted in §4 is Kubernetes-first. Docker Compose remains for local dependency startup.

---

## 2. Phase sequencing

**Every phase exits on a measurement, not a feature.** "Chat works" is a feature checkpoint and teaches nothing; "10k connections, p99 fanout under 50ms, and a writeup of what broke first" is a learning checkpoint. Phases follow the live-stream path because that is the dependency order.

Estimates assume ~50 hrs/week and are indicative, not commitments.

### Phase 0 — Foundation (~1 week)

Collapse the topology per §1. Fix the scaffold defects listed in §7. Stand up a local k3s cluster, the full observability stack, and CI on every push. Establish the per-service instrumentation template so every later service inherits it.

**Exit criterion:** a hello-world Go service deploys to k3s through CI and its traces appear in Tempo.

### Phase 1 — Media pipeline (~3–4 weeks)

`ingest` accepts RTMP with stream-key auth → `transcoder` runs the ffmpeg ladder → HLS segments to MinIO → player in `apps/web`. Minimal `identity`, `channel`, and `stream-session` modules in `control`.

**Exit criterion:** OBS pushes to the server, video plays in a browser at three quality levels, and glass-to-glass latency is measured and documented.

### Phase 2 — Event spine (~2–3 weeks)

NATS JetStream implemented properly: versioned envelope, durable streams, consumer groups, idempotent consumers, DLQ. `stream.started`/`stream.ended` flowing, `control` reacting, `recording` and thumbnail generation riding the same bus.

**Exit criterion:** a consumer is killed mid-stream, restarted, and replays from the stream with zero duplicate side effects demonstrated.

### Phase 3 — Edge concurrency (~4–6 weeks, deliberately uncapped)

The centerpiece. `ws-gateway` plus `chat`, driven hard by `loadgen`. Backpressure on slow clients, fanout strategy, connection draining on redeploy, and the moderation gRPC hop with a hard timeout and fail-open behavior.

**Exit criterion:** 10k simulated viewers sustained, p99 latency published, a graph showing where degradation begins, and a written postmortem of the first failure.

### Phase 4 — Realtime analytics (~3 weeks)

Viewer events → `analytics-ingest` → ClickHouse → `analytics-api` module → live dashboard in `apps/web`. High-cardinality ingest, windowed aggregation, sub-second queries.

**Exit criterion:** a live concurrent-viewer graph updating in under one second while loadgen drives 10k viewers.

### Cross-phase

`loadgen` gains a traffic profile each phase, and each new service ships its own instrumentation. Neither is a phase of its own.

### Decomposition into implementation plans

This document specifies a multi-month program, which is larger than a single implementation plan should cover. **Each phase gets its own implementation plan**, written immediately before that phase begins so it can incorporate what the previous phase's exit measurements revealed.

This spec is the stable reference across all five plans. The first plan to write is **Phase 0**, whose scope is fully determined by §1 (topology collapse), §1.7 (k3s), §4.1–4.2 (observability stack and instrumentation template), §6 (CI shape), and §7 (defect list). Phases 1–4 are specified here at the level of intent and exit criteria only; their detailed task breakdowns are deliberately deferred.

---

## 3. Contracts, events, and data ownership

### 3.1 Single schema source

Protobuf is the single source of truth for **both** synchronous (gRPC) and asynchronous (event) contracts. The hand-written TypeScript interfaces in `packages/events/src/` are deleted; `@dougtv/events` becomes a generated package.

Required changes to `packages/proto/`:

- Add `buf.yaml` with lint rules and breaking-change configuration.
- Fix `buf.gen.yaml` — the TypeScript plugin reference `buf.build/protocolbuffers/ts` is invalid; use `buf.build/bufbuild/es`.
- Wire `buf breaking` into CI against the main branch.

### 3.2 Event envelope

Every published event is wrapped:

```proto
message EventEnvelope {
  string event_id     = 1;  // UUID — consumer dedup key
  string type         = 2;  // "dougtv.stream.v1.started"
  string source       = 3;  // "edge/ingest"
  google.protobuf.Timestamp occurred_at = 4;
  string subject      = 5;  // partition key, usually channel_id
  string traceparent  = 6;  // W3C trace context across the async boundary
  uint32 schema_version = 7;
  google.protobuf.Any payload = 8;
}
```

`event_id` is what makes at-least-once delivery survivable — it is the idempotency key consumers dedup on. `traceparent` is what keeps traces alive across the bus; without it traces terminate at the publish call and end-to-end debugging becomes guesswork.

Payloads use `Any` rather than one stream per concrete type, keeping consumer handling uniform.

### 3.3 Subjects and streams

Naming: `dougtv.<domain>.<version>.<event>` — e.g. `dougtv.stream.v1.started`, `dougtv.chat.v1.message_sent`, `dougtv.viewer.v1.joined`.

| Stream             | Subjects             | Storage           | Retention | Rationale                                           |
| ------------------ | -------------------- | ----------------- | --------- | --------------------------------------------------- |
| `STREAM_LIFECYCLE` | `dougtv.stream.v1.*` | File              | Long      | Low volume, replay matters, serves as audit trail   |
| `CHAT`             | `dougtv.chat.v1.*`   | File              | Hours     | High volume, replay is nice-to-have                 |
| `VIEWER`           | `dougtv.viewer.v1.*` | File, hard limits | Short     | Firehose; some loss acceptable, falling over is not |

All consumers are durable pull consumers with explicit ack, `max_deliver`, and a per-stream DLQ subject.

### 3.4 Data ownership

**Exactly one writer per store.**

| Store       | Writer                            | Readers                | Role                                                                                  |
| ----------- | --------------------------------- | ---------------------- | ------------------------------------------------------------------------------------- |
| Postgres    | `control`                         | `control`              | System of record; schema per module                                                   |
| Redis       | `chat`, `ws-gateway`              | same                   | Ephemeral only — presence counters, rate limits, session routing. Never authoritative |
| ClickHouse  | `analytics-ingest`                | `analytics-api` module | Append-only analytics                                                                 |
| MinIO / S3  | `transcoder`, `control.recording` | `apps/web`             | HLS segments, recordings, thumbnails                                                  |
| Meilisearch | `control.catalog` via events      | `control.catalog`      | Derived index; never written directly by other components                             |

Within the `control` Postgres database: **schema per module, no cross-schema foreign keys, no cross-module joins.** This discipline is what keeps a later extraction cheap rather than a rewrite. Collapsing the control tier is what makes a single shared database correct rather than an antipattern — there is now one writer.

### 3.5 Synchronous vs. asynchronous

gRPC is used only where the caller cannot proceed without an answer. Everything else goes on the bus. Every synchronous dependency declares a timeout, a circuit breaker, and a failure direction:

| Call                                     | Budget | On failure                                                                                         |
| ---------------------------------------- | ------ | -------------------------------------------------------------------------------------------------- |
| `ingest → control` stream-key validation | 200 ms | **Fail closed** — reject the stream                                                                |
| `chat → ml/moderation` classify          | 25 ms  | **Fail open** — deliver the message, flag for async review. A slow model must never take chat down |
| `ws-gateway → chat` presence count       | 50 ms  | **Fail open** — serve stale value from Redis                                                       |

---

## 4. Observability and load harness

Everything else in this project is buildable blind. Backpressure, consumer lag, and partial failure are not — they are invisible until instrumented, and they are the stated learning targets.

### 4.1 Stack

OTel Collector as a k3s DaemonSet, exporting to Tempo (traces), Prometheus (metrics), and Loki (logs), with Grafana over the top. Manifests live in `infra/observability/`.

Services export to the Collector rather than directly to backends, so backends can be swapped without touching service code and resource attributes stay uniform.

### 4.2 Instrumentation contract

Mandatory for every service, templated in Phase 0:

- RED metrics (rate, errors, duration) on every ingress.
- Traces with `traceparent` propagated across both gRPC and NATS (via the §3.2 envelope field).
- Structured logs carrying `trace_id`, enabling log-to-trace pivot in Grafana.

Domain metrics per service — these encode the lessons as observable values:

| Service            | Metrics                                                                                                     |
| ------------------ | ----------------------------------------------------------------------------------------------------------- |
| `ws-gateway`       | `ws_connections_active`, `ws_send_buffer_depth`, `ws_slow_client_drops_total`, `ws_fanout_duration_seconds` |
| `chat`             | `chat_messages_total`, `chat_moderation_timeout_total`, `chat_fanout_lag_seconds`                           |
| `ingest`           | `ingest_active_streams`, `ingest_key_validation_duration_seconds`                                           |
| `transcoder`       | `transcode_queue_depth`, `transcode_job_duration_seconds`, `ffmpeg_failures_total`                          |
| `analytics-ingest` | `clickhouse_batch_size`, `clickhouse_insert_duration_seconds`, `nats_consumer_lag`                          |

`ws_send_buffer_depth` is the Phase 3 lesson made visible — backpressure cannot be learned without a gauge on the buffer.

**NATS consumer lag appears on the front page of every dashboard.** In an event-driven system it is the most informative single signal available: it identifies which component is losing the race before anything visibly breaks.

### 4.3 `tools/loadgen`

One Go binary with a traffic profile per phase:

| Profile     | Phase | Simulates                                                       |
| ----------- | ----- | --------------------------------------------------------------- |
| `hls`       | 1     | Segment/playlist pulls; measures startup time and rebuffer rate |
| `lifecycle` | 2     | Stream start/stop churn, reconnect storms                       |
| `viewers`   | 3     | WS connect, subscribe, chat at rate                             |
| `firehose`  | 4     | High-cardinality join/leave/heartbeat                           |

**Requirement: loadgen must be able to misbehave.** Configurable slow readers that stop draining their socket, abrupt disconnects without close frames, reconnect storms, duplicate sends, and connect-but-never-speak clients. A harness that simulates only well-behaved clients reports that everything is fine right up until real clients prove otherwise. The percentage-of-slow-readers knob is the primary Phase 3 instrument.

loadgen emits its own OTel traces so client-observed latency and server-side spans can be correlated in one view.

### 4.4 Chaos exercise per phase

Every phase closes with a deliberate failure exercise: kill a pod mid-load, partition NATS, hang moderation for 30 seconds, fill the segment disk. Observe, write down what broke and why, fix one thing. Once the observability stack exists this costs roughly an hour and is the highest learning-per-hour activity in the project.

### 4.5 Dashboards as artifacts

One Grafana dashboard per phase, committed as JSON under `infra/observability/dashboards/`. These double as portfolio material — evidence that the system actually ran under load is more persuasive than an architecture diagram.

---

## 5. Error handling

**Governing principle: no unbounded queues, anywhere.** Every buffer — WS send buffers, fanout channels, transcode job queues, ClickHouse batch buffers — has a declared capacity and a documented policy for what happens when it fills. Unbounded Go channels convert a slow consumer into an OOM kill twenty minutes later, and they hide the backpressure decision that is the point of the exercise.

| Failure class      | Policy                                                                                                                               |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------ |
| Synchronous RPC    | Timeout, circuit breaker, declared failure direction per §3.5                                                                        |
| Event consumption  | Backoff retry, `max_deliver`, then DLQ subject. Poison messages leave the stream rather than blocking the consumer                   |
| Duplicate delivery | Dedup on `event_id` — Postgres unique constraint in `control`, Redis `SETNX` with TTL on hot paths                                   |
| Long-running jobs  | Explicit state machine in Postgres, retriable vs. terminal classification, reaper for orphans left by pod death                      |
| Buffer full        | Explicit per-queue drop policy. A slow WS client is disconnected with a reason after threshold rather than degrading the other 9,999 |
| Shutdown           | SIGTERM → stop accepting → drain with deadline → force. `preStop` hook plus a real `terminationGracePeriod` in k3s                   |

Draining 10k WebSocket connections gracefully on redeploy is a genuinely hard problem and an explicit Phase 3 deliverable.

---

## 6. Testing

**Integration tests against real infrastructure are preferred over unit tests against mocks.** A mocked NATS encodes what the author believes JetStream does; discovering that some of those beliefs are wrong is the point of the project. Testcontainers is used for Postgres, NATS, Redis, and ClickHouse. No infrastructure mocks.

| Layer       | Scope                                                                                                                                           | Runs          |
| ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------- | ------------- |
| Unit        | Table-driven Go tests for pure logic: envelope handling, dedup, ladder selection, rate limiting. Test-first where behavior is subtle            | Every PR      |
| Contract    | `buf breaking` plus consumer-side tests compiled against generated types, so schema changes break the build loudly                              | Every PR      |
| Integration | Testcontainers with real dependencies, per service                                                                                              | Merge to main |
| E2E         | One per phase, in-cluster, automating that phase's demo path. Phase 1: push RTMP, assert three renditions land in MinIO and the playlist parses | Merge to main |
| Load        | loadgen against the deployed cluster with threshold assertions and p99 tracked over time                                                        | Nightly       |

**Deliberately not covered:** the `control` CRUD modules. Coverage there is busywork.

### CI shape

- **Pull request:** lint, unit tests, `buf breaking`, image builds.
- **Merge to main:** integration tests, deploy to k3s, E2E.
- **Nightly:** loadgen run against the cluster with threshold checks.

---

## 7. Phase 0 defect list

Defects in commit `bbd6139` that must be fixed before or during Phase 0:

1. **All four Go Dockerfiles fail to build** — they `COPY go.mod go.sum ./` and no `go.sum` exists in the repository.
2. **All NestJS images fail at runtime** — the Dockerfiles copy only `services/<x>/node_modules`, which under pnpm contains symlinks into the root `.pnpm` store that is never copied. Resolve with `pnpm deploy`, `node-linker=hoisted`, or copying the root store.
3. **`infra/compose/docker-compose.yml` is deleted rather than fixed.** It is the production-like stack, superseded by k3s per §1.7, and it is broken anyway (it declares `depends_on: condition: service_healthy` for postgres and redis while their healthchecks exist only in `docker-compose.infra.yml`). `docker-compose.infra.yml` and `docker-compose.dev.yml` are retained for local dependency startup. `infra/swarm/` is deleted.
4. **`pnpm lint` fails in twelve packages** — all declare `"lint": "eslint src"` with no eslint dependency and no eslint config anywhere in the repository.
5. **No `.dockerignore`** — combined with `COPY . .` in the Go builds, every image build ships `node_modules` and `.next` into the build context.
6. **Tailwind is inert in `apps/web`** — `tailwind.config.ts` exists but there is no `postcss.config`, no `globals.css`, and no stylesheet import in `layout.tsx`.
7. **`buf.gen.yaml` references a nonexistent plugin** — `buf.build/protocolbuffers/ts`; and no `buf.yaml` exists, so there is no lint or breaking-change checking.
8. **NestJS services declare `"test": "jest"` with no jest configuration** — this fails rather than no-ops once CI exists.
9. **No README, no CI, no ADRs, no `.env.example`, no migration tooling, no health or readiness endpoints.**

---

## 8. Decision log

| Decision                                              | Rationale                                                                                                      |
| ----------------------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| 22 services → 7                                       | Service count allocated by learning-per-hour, not domain tidiness                                              |
| Ten NestJS services → one modular app                 | Zero marginal learning past the second CRUD service; module boundaries preserve future extraction              |
| `presence` → merged into `chat`                       | A Redis counter plus heartbeat does not warrant a process; separation adds a hop to the hottest path           |
| `thumbnail` → merged into `transcoder`                | ffmpeg call against an already-open source; Python provides no benefit                                         |
| `moderation` retained in Python                       | The one place Python earns its runtime, and it creates an instructive sync-in-hot-path problem                 |
| Docker Swarm → k3s                                    | Comparable burden at 7 services, materially higher learning-per-hour, Kubernetes-first observability ecosystem |
| Proto as single schema source                         | Go services currently cannot consume TypeScript-defined event types                                            |
| `Any` payloads in envelope                            | Keeps consumer handling uniform; one stream per concrete type was the considered alternative                   |
| Load harness and observability treated as first-class | The stated learning targets are invisible without them                                                         |
| Exit criteria are measurements                        | Feature checkpoints do not produce learning                                                                    |

---

## 9. Out of scope

Deferred until after Phase 4, and explicitly not designed here: `admin/web`, the `recommendation` module, multi-region, CDN integration, real payment processing in `billing`, mobile clients, and any production hardening beyond what the phase exit criteria require.
