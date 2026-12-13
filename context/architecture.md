# Architecture Context

Authoritative for intent: `docs/superpowers/specs/2026-08-06-dougtv-architecture-reframe-design.md`
(target architecture) and `docs/superpowers/specs/2026-08-20-phase-1-media-pipeline-design.md`
(Phase 1). This file is the working summary; where they disagree, the spec wins
and this file is fixed.

## Stack

| Layer         | Technology                                               | Role                                                           |
| ------------- | -------------------------------------------------------- | -------------------------------------------------------------- |
| Depth tier    | Go 1.26                                                  | Every hot-path service; where the hours go                     |
| Breadth tier  | NestJS 11 on Node 22, Drizzle                            | `services/control`: one app, ten modules, sole Postgres writer |
| ML tier       | Python / FastAPI                                         | `services/ml/moderation` only _(Phase 3)_                      |
| Frontend      | Next.js 15, React 19, Tailwind 3                         | `apps/web`: viewer and broadcaster studio                      |
| Contracts     | Protobuf + buf v2 (`packages/proto`)                     | Single schema source for gRPC and events                       |
| Messaging     | NATS JetStream                                           | Event spine _(Phase 2)_                                        |
| Storage       | Postgres, SeaweedFS (S3), Redis, ClickHouse, Meilisearch | See Storage Model                                              |
| Media         | ffmpeg (libx264 + aac), hls.js                           | Transcode ladder and playback _(Phase 1b)_                     |
| Orchestration | k3d (k3s in Docker) + kustomize; Compose for local deps  | k3s, not Swarm. k3s has no macOS build, hence k3d              |
| Observability | OTel Collector, Prometheus, Tempo, Loki, Grafana (Helm)  | Instrumentation is a first-class deliverable                   |
| Build         | pnpm 9.15.0 workspaces, Turborepo, Make                  | `Makefile` is the entry point                                  |

## System Boundaries

**Service count is allocated by learning-per-hour, not domain tidiness.** A
separate process must earn its existence with a distinct scaling profile, a
distinct runtime, or a hard problem worth isolating. Target: 7 services + 1
frontend + 1 load harness. Services are created in the phase that builds them,
never scaffolded ahead. A missing directory is deliberate.

| Path                                             | Owns                                                                     | Exists           |
| ------------------------------------------------ | ------------------------------------------------------------------------ | ---------------- |
| `services/edge/ingest`                           | RTMP lifecycle, stream-key auth, the bounded frame pipeline              | ✅ 1a            |
| `services/edge/ws-gateway`                       | 10k viewer connections, backpressure, drain. Instrumentation template    | ✅ 0 (skeleton)  |
| `services/control`                               | All CRUD, as ten modules; sole Postgres writer; gRPC `StreamService`     | ✅               |
| `services/media/transcoder`                      | ffmpeg ladder, HLS segmenting, S3 upload; absorbs `thumbnail`            | ✅ 1b (skeleton) |
| `services/realtime/chat`                         | Ordering, rate limits, moderation hop, fanout; absorbs `presence`        | 3                |
| `services/analytics/ingest`                      | Batching, at-least-once dedup into ClickHouse                            | 4                |
| `services/ml/moderation`                         | Synchronous classification in the chat hot path                          | 3                |
| `apps/web`                                       | Player and studio, as route groups in one Next.js app                    | ✅ (skeleton)    |
| `tools/loadgen`                                  | Go load harness                                                          | 3                |
| `packages/go/{telemetry,health,shutdown,envcfg}` | Shared Go runtime primitives                                             | ✅               |
| `packages/go/flv`                                | FLV tag encoding, sequence-header cache; shared by `ingest`/`transcoder` | ✅ 1b            |
| `packages/proto`                                 | `.proto` sources and committed generated Go/TS code                      | ✅               |
| `infra/{compose,k3d,k8s,observability}`          | Local deps, cluster, manifests, Helm values                              | ✅               |

**`control` is one app, not ten services.** The tenth CRUD service teaches
nothing the second did, and two of them already shared a database. Boundaries
survive as lint-enforced module boundaries (`eslint-plugin-boundaries`):
cross-module imports go through a module's `index.ts`. Do not suggest
re-splitting without a measurement. Today `channel`, `stream-session` and
`identity` hold real code; the other seven are 5-line stubs.

## Storage Model

**Exactly one writer per store.**

| Store       | Writer                            | Holds                                                                                                                    |
| ----------- | --------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| Postgres    | `control`                         | System of record. Schema per module, no cross-schema foreign keys (a test fails the build on one), no cross-module joins |
| S3 origin   | `transcoder`, `control.recording` | HLS segments, recordings, thumbnails; read by `apps/web`                                                                 |
| Redis       | `chat`, `ws-gateway`              | Ephemeral only: presence, rate limits, routing. Never authoritative                                                      |
| ClickHouse  | `analytics/ingest`                | Append-only analytics; read by the `analytics-api` module                                                                |
| Meilisearch | `control.catalog`, via events     | Derived index; never written directly                                                                                    |

`stream_session.renditions` already exists and is `[]` until Phase 1b writes
it on `EndSession`.

## Auth and Access Model

- **Broadcasters authenticate with a stream key**: a 32-byte random bearer
  token, stored as a **SHA-256** hash, never a password KDF. It has no dictionary
  to attack, and argon2 would spend most of ingest's 200 ms budget on every
  publish. Password hashing arrives with passwords.
- `ingest → control` `ValidateStreamKey` **fails closed** at 200 ms behind a
  circuit breaker. `StartSession`/`EndSession` fail **open**: losing a session
  row is better than dropping a live broadcast.
- `make seed` creates a channel and prints its key once; only the hash is
  stored.
- Viewer identity and user accounts do not exist yet. `identity` is a stub.

## Contracts

- **Protobuf is the single schema source** for gRPC and events. Hand-written
  contract types are a bug.
- Today: `dougtv.stream.v1` (ingest ↔ control). `chat`, `moderation`,
  `presence` and `common/envelope` protos exist ahead of their phases.
  Phase 1b adds `dougtv.media.v1.IngestMedia`, a client-streaming RPC.
- Events (Phase 2) are wrapped in `EventEnvelope`: `event_id` is the
  consumer dedup key, and `traceparent` carries traces across the bus.
  Subjects are `dougtv.<domain>.<version>.<event>`.
- gRPC is used only where the caller cannot proceed without an answer;
  everything else goes on the bus.

## Invariants

1. **No unbounded queues.** Every buffer declares a capacity and a documented
   policy for when it fills.
2. **One writer per store** (table above).
3. **Every synchronous dependency declares a timeout, a breaker, and a failure
   direction:**

   | Call                         | Budget                               | Direction                                |
   | ---------------------------- | ------------------------------------ | ---------------------------------------- |
   | `ingest → control` key check | 200 ms                               | fail closed                              |
   | `ingest → transcoder` media  | 1 retry in `TRANSCODER_RETRY_WINDOW` | fail closed: end the RTMP session _(1b)_ |
   | `chat → moderation` classify | 25 ms                                | fail open                                |
   | `ws-gateway → chat` presence | 50 ms                                | fail open, serve stale                   |

4. **Liveness never depends on anything external.** Readiness may.
5. **Every service** initialises telemetry, exposes `/healthz` and `/readyz`,
   and registers the graceful-shutdown sequence (see `code-standards.md`).
6. **Migrations run as a Kubernetes `Job` before rollout, never an init
   container.** N replicas would race the same migration.
7. **Every gRPC client calls `cc.Connect()` at startup.** `grpc.NewClient`
   dials lazily, and without this the first publish after every rollout was
   rejected.
8. **All containers run non-root with a numeric `USER`** (`65532:65532`). The
   kubelet cannot resolve a name under `runAsNonRoot: true`, and every pod fails
   with `CreateContainerConfigError`.
