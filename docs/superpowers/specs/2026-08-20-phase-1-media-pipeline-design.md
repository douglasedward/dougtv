# Phase 1 — Media Pipeline: Design

**Status:** approved, not yet planned
**Parent spec:** `docs/superpowers/specs/2026-08-06-dougtv-architecture-reframe-design.md`
**Supersedes nothing.** This document details Phase 1, which the parent spec defines only at the level of intent and exit criteria.

---

## Context

Phase 0 delivered the foundation: the collapsed topology, one instrumented Go service, the shared `telemetry`/`health`/`shutdown` packages, a k3d cluster, the observability stack, and CI. Nothing in the repository moves video.

Phase 1 builds the live path — `ingest` → `transcoder` → HLS → player — and creates the first Postgres schema, which brings migration tooling with it.

The parent spec's exit criterion stands unchanged: **OBS pushes to the server, video plays in a browser at three quality levels, and glass-to-glass latency is measured and documented.**

### Decisions taken before this document

Five decisions were settled in brainstorming and are recorded here because each one closes off alternatives that would otherwise look reasonable to a future reader.

| Decision                        | Chosen                                                                                 | Rejected, and why                                                                                                                                                                                        |
| ------------------------------- | -------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| RTMP depth                      | **Hand-rolled from the specification** — handshake, chunk stream, AMF0, FLV reassembly | A library (`yutopp/go-rtmp`) would have solved the wire and left the lifecycle work; an off-the-shelf server (SRS, nginx-rtmp) would have handed the depth tier's first service to someone else's binary |
| `ingest` → `transcoder` handoff | **Client-streaming gRPC with a bounded buffer**                                        | An in-process ffmpeg subprocess would leave `transcoder` unbuilt with no later phase to house it; an object-store handoff would put a storage round trip in the latency path                             |
| `control` scope                 | **Seeded channel, real session lifecycle, no login**                                   | Full auth is CRUD the parent spec says teaches nothing after the second instance; static-config keys would leave the fail-closed hop unexercised                                                         |
| Persistence                     | **Drizzle ORM + drizzle-kit**                                                          | TypeORM's entity decorators make cross-module relations trivial to write by accident; hand-written SQL repositories cost the most code per table                                                         |
| Delivery                        | **`transcoder` writes HLS directly to MinIO**                                          | A local-disk origin service is not in the seven-service topology and earns nothing on a single node; proxying through Next.js taxes every latency reading                                                |

**Consequence:** hand-rolled RTMP and a real cross-service media stream are each substantial bodies of work. Phase 1 is therefore decomposed into **two implementation plans**, each with its own measured exit. This amends the parent spec's one-plan-per-phase convention, deliberately and only for this phase. See §9.

---

## 1. Topology and data flow

```
OBS ──RTMP/1935──> ingest ──gRPC stream──> transcoder ──PUT──> MinIO
                      │                        │                 │
                      │ ValidateStreamKey      │ ffmpeg ladder   │ GET
                      │ 200ms, fail CLOSED     │ 1080p/720p/480p │
                      ▼                        ▼                 ▼
                   control ◄─ session start/end ──          apps/web
                      │                                     (hls.js)
                      ▼
                  Postgres — schema per module
```

Three deployables change or appear, plus one new piece of infrastructure.

| Component    | Path                         | Status                                             |
| ------------ | ---------------------------- | -------------------------------------------------- |
| `ingest`     | `services/edge/ingest`       | New — Go                                           |
| `transcoder` | `services/media/transcoder`  | New — Go                                           |
| `control`    | `services/control`           | Extended — gains gRPC, Drizzle, three real modules |
| `apps/web`   | `apps/web`                   | Extended — player route                            |
| MinIO        | `infra/compose`, `infra/k8s` | New infrastructure                                 |

Two hops carry the phase's learning weight, and both are firsts for this codebase:

- **`ingest → control`** is the first synchronous dependency with a declared timeout and a **fail-closed** direction.
- **`ingest → transcoder`** is the first bounded cross-service buffer, and the first place where application-level backpressure sits on top of HTTP/2 flow control.

Everything else in the phase is plumbing around those two.

---

## 2. `ingest`

### 2.1 Layout

```
services/edge/ingest/
  cmd/ingest/main.go        the Phase 0 template, unchanged in shape
  internal/config/          env config, validated, no I/O
  internal/rtmp/
    handshake.go            C0/C1/C2, simple and digest
    chunk.go                chunk stream assembly, type 0–3 headers
    amf0.go                 AMF0 decode: connect, releaseStream, publish, …
    message.go              message dispatch, FLV tag reassembly
    conn.go                 per-connection read loop
  internal/session/         publish lifecycle state machine
  internal/auth/            control gRPC client, fail closed
  internal/pipeline/        bounded buffer, transcoder client
```

`main.go` follows the Phase 0 shutdown sequence exactly: telemetry first, health registry, listener registered last so it drains first. The RTMP listener registers a teardown hook alongside the HTTP health server.

### 2.2 Scope of the hand-roll

**In scope:** server-side publish. The C0/C1/C2 handshake (simple and digest variants), chunk stream assembly across type 0–3 headers, AMF0 command decoding, and reassembly of audio/video messages into FLV tags.

**Out of scope:** the playback path (no `play` command), RTMPE/RTMPS, AMF3, and any chunk-stream multiplexing beyond what real encoders emit.

The target is **"OBS and `ffmpeg -f flv` both publish reliably"**, not specification completeness. That boundary is what keeps the hand-roll bounded.

### 2.3 Protocol details that are not optional

Two are called out because omitting them produces failures that look intermittent and cost a day to diagnose:

- **Chunk size negotiation.** OBS sends `Set Chunk Size` (typically 4096) early. A decoder that assumes the 128-byte default will misparse every subsequent message.
- **Window acknowledgement.** The server must send `Window Acknowledgement Size` and `Set Peer Bandwidth` during `connect`, and must then send `Acknowledgement` messages as bytes arrive. A server that never acknowledges works until the client's unacknowledged window fills, then stalls — reliably around the ninety-second mark, with no error on either side.

Both get their own task and their own test.

### 2.4 Session state machine

```
handshaking ──> connected ──> publishing ──> draining ──> closed
```

Stream-key validation happens on the `publish` command, **before the first media message is accepted**. A `connected` session that never publishes hits an idle timeout. A `publishing` session that stops sending hits a read deadline. Both are configuration, both are metered, and both close the session with a recorded `end_reason`.

On SIGTERM the session enters `draining`: it stops accepting new publishers, lets in-flight sessions end, and closes.

### 2.5 Backpressure

One bounded channel sits between the RTMP read loop and the transcoder client. Per the repository rule, it declares a capacity and a policy.

**Policy on full:** drop frames until the next keyframe, increment `ingest_frames_dropped_total`, and log once per drop burst rather than once per frame.

**The read loop is never blocked.** Blocking it would stall the TCP receive window and corrupt the publisher's sense of timing, converting a downstream slowdown into an upstream encoding problem. Dropping to a keyframe boundary keeps the output decodable.

Sophisticated backpressure — adaptive strategies, per-client policy, load shedding — is **Phase 3's** work. Phase 1 establishes the seam and one honest policy.

### 2.6 Auth hop

`ValidateStreamKey` over gRPC to `control`. Budget **200 ms**. On timeout, error, or an unreachable `control`: **reject the publish**. A stream that cannot be authorised does not get transcoded.

---

## 3. `transcoder`

### 3.1 The ladder

**One ffmpeg process per session, not three.** Decode once, then `split` → `scale` → encode three renditions in a single invocation. Three processes would decode the same input three times.

| Rendition | Resolution | Video bitrate | Audio    |
| --------- | ---------- | ------------- | -------- |
| 1080p     | 1920×1080  | 4.5 Mbps      | AAC 128k |
| 720p      | 1280×720   | 2.5 Mbps      | AAC 128k |
| 480p      | 854×480    | 1.0 Mbps      | AAC 96k  |

H.264, 2-second segments, keyframe interval pinned to the segment duration so variants are switchable without artefacts.

### 3.2 Writing to MinIO

ffmpeg's HLS muxer cannot sign S3 requests, and proxying it would hide the upload from instrumentation. So:

1. ffmpeg writes segments and playlists to a per-session temp directory, with `-hls_flags +program_date_time`.
2. A Go uploader watches that directory and PUTs to MinIO.

This keeps the upload inside a span the service owns, which §6 depends on.

**Upload ordering is a correctness rule:** the segment is uploaded **before** the playlist that references it. Reversing the order makes the player 404 on the newest segment — an intermittent-looking bug with a wholly deterministic cause.

### 3.3 Supervising ffmpeg

ffmpeg's dangerous failure is not crashing. It is **wedging**: holding the pipe open, producing no output, and never exiting.

The supervisor therefore watches **output, not liveness**. No new segment within roughly three segment durations means: kill the process, restart it, and emit `EXT-X-DISCONTINUITY` into the playlist so the player handles the timeline break. Restarts are bounded with backoff; exceeding the restart budget ends the session rather than flapping indefinitely.

### 3.4 Failure direction, `ingest → transcoder`

If the gRPC stream breaks, `ingest` retries once within a short window. If that fails, it **terminates the RTMP session**. OBS surfaces the disconnect and reconnects under its own policy.

This is deliberate. Buffering live video through a transcoder outage accumulates frames nobody will watch, and delivering them late is worse than not delivering them. Documented as **fail closed**, consistent with the key-validation hop.

### 3.5 Per-stream isolation

One wedged encoder must not affect another stream. Each session gets its own process, temp directory, supervisor goroutine, and metric labels.

---

## 4. `control`

### 4.1 Schema per module

```
identity.users            id, handle, created_at
channel.channels          id, user_id, slug, stream_key_hash, created_at
stream_session.sessions   id, channel_id, started_at, ended_at,
                          renditions, end_reason
```

**A rejected publish creates no row.** The `sessions` table records sessions that actually began; a failed key validation never started one. Rejections are metered as `ingest_publish_rejected_total{reason}` and logged. Persisting failed attempts is an audit feature, and audit belongs with the phase that adds authentication.

Each module declares its own `pgSchema` in its own directory, so the `eslint-plugin-boundaries` configuration already in the repository governs the data boundary as well as the code boundary.

**`channel.channels.user_id` carries no foreign key.** Cross-schema foreign keys are what turn a later extraction into a rewrite. Rather than trusting review to catch one, Phase 1 ships a test that queries `information_schema.table_constraints` and fails if any foreign key crosses a schema boundary.

### 4.2 Stream keys are hashed with SHA-256, deliberately not argon2

A stream key is a 32-byte random bearer token, not a human-chosen password. There is no dictionary to attack, so a slow KDF buys no security and would consume most of the 200 ms validation budget on every publish. Password hashing arrives with passwords, in whatever phase adds login.

### 4.3 Contracts

Two new proto packages, since protobuf remains the single schema source:

- **`dougtv/stream/v1`** — `ValidateStreamKey`, `StartSession`, `EndSession`
- **`dougtv/media/v1`** — the `ingest → transcoder` media RPC. **Client-streaming**: `ingest` is the gRPC client and sends the frame stream; `transcoder` returns a single summary on completion. HTTP/2 flow control therefore provides a transport-level backpressure signal underneath the application-level bounded buffer of §2.5 — how those two interact is a Phase 1 finding worth recording. Promote to bidirectional only if `transcoder` turns out to need an in-band signal back to `ingest`; do not design for that speculatively.

### 4.4 Runtime shape

`control` becomes a NestJS **hybrid application**: HTTP for health and the future REST surface, a gRPC microservice on a second port for `ingest`.

**`control` also gains OpenTelemetry initialisation, which it does not have today.** Phase 0 built the instrumentation template in Go and left the Node service uninstrumented; the repository convention says every service initialises telemetry, so Phase 1 closes that gap rather than widening it. `control` consequently owns `POST /api/v1/playback-metrics`, the endpoint the browser player reports to in §6 — it is the only tier with an HTTP surface the player can reach, and it now has a metrics pipeline to record into.

Readiness gains a Postgres check. **Liveness does not** — a database blip must never cause the kubelet to restart otherwise-healthy pods.

### 4.5 Migrations

`drizzle-kit generate` produces SQL that is reviewed and committed. It is applied by `pnpm --filter @dougtv/control db:migrate`.

In-cluster, migrations run as a Kubernetes **`Job` before rollout** — never as an init container, because N replicas racing the same migration is a bad time.

A seeding CLI creates a user, a channel, and prints the stream key once. That is what gets pasted into OBS.

---

## 5. Delivery and player

`transcoder` writes a master playlist with three variants plus per-rendition media playlists and segments into a MinIO bucket. `apps/web` gains a player route using **hls.js**, pointed at the bucket, with a quality selector exposing the three renditions and ABR left on by default.

**Plain HLS, not LL-HLS.** Two-second segments and a three-segment playlist put glass-to-glass in the 6–10 second range. Low-latency HLS with partial segments is a phase of its own. The exit criterion requires latency to be _measured and documented_, not minimised — an honest 8 seconds with a breakdown accounting for every second is worth more than a fragile 3.

MinIO needs a CORS configuration and a publicly readable bucket for the player to fetch directly. Both are committed as configuration, not applied by hand.

---

## 6. Measuring the exit criterion

Three mechanisms, answering three different questions. All three ship.

**Continuous — the published number.** `transcoder` stamps `EXT-X-PROGRAM-DATE-TIME` on every segment. The player computes `now − PDT(currentTime)` and reports it to a metrics endpoint, making latency a live Grafana series with p50 and p99 that can be watched degrading under load.

**Calibration — proving the series honest.** Once per phase: point OBS at a millisecond clock, capture source and player in a single screenshot, and confirm the automated series matches observed reality. Spans and stamps can both be wrong in the same direction; a photograph cannot.

**Breakdown — locating the time.** Spans per stage — `rtmp.receive`, `pipeline.forward`, `encode`, `package`, `upload` — plus the player's buffer depth. The published Phase 1 result is a **breakdown, not a single figure**.

This is what makes the delivery decision in §Context defensible: if the MinIO PUT turns out to dominate, that is a documented finding with a named remedy (an origin service becomes justified, in a later phase, with a measurement behind it) rather than an unexamined design flaw.

---

## 7. Testing

| Layer                 | Approach                                                                                                                                                                                                                           |
| --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| RTMP decoding         | Byte fixtures captured once from real OBS and `ffmpeg -f flv` sessions, driven through table tests. Converts encoder compatibility from a manual ritual into `go test`.                                                            |
| `control` persistence | testcontainers against real Postgres. No mocked database.                                                                                                                                                                          |
| Upload path           | testcontainers against real MinIO. The interesting failures are real ones.                                                                                                                                                         |
| Schema discipline     | `information_schema` assertion that no foreign key crosses a schema boundary (§4.1).                                                                                                                                               |
| End to end            | `make stream-test`: ffmpeg publishes a synthetic `lavfi` timecode source to `ingest`; the test asserts segments land in MinIO, the master playlist parses, and all three variants are present. Runs without OBS, so CI can run it. |

---

## 8. Observability, infrastructure, and chaos

### 8.1 Metrics

`rtmp_sessions_active`, `ingest_frames_dropped_total`, `ingest_publish_rejected_total{reason}`, `encoder_restarts_total`, `segment_upload_duration_seconds`, `playback_latency_seconds`. A Phase 1 Grafana dashboard is committed alongside the Phase 0 one, per the parent spec's "dashboards as artifacts".

### 8.2 Infrastructure changes

- **MinIO** added to `infra/compose/docker-compose.infra.yml` and to `infra/k8s`.
- **TCP/1935 exposure.** Phase 0 only ever exposed HTTP. Both `infra/k3d/cluster.yaml` and the `ingest` Service need a TCP port mapping for RTMP. This is a real task, not a footnote.
- **`deploy-smoke`** extends to cover the new services.

### 8.3 Development loop

Go services run **natively on the host** (`go run`) against Postgres and MinIO in Compose; `apps/web` runs under `pnpm dev`. Kubernetes manifests are kept correct and proven by CI on a runner with headroom.

This is forced by measurement, not preference: the 6 GB Colima VM was recorded hitting load average 64 on 4 CPUs during a single Go build alongside the observability stack. Three concurrent x264 encoders are the heaviest workload this project will run. Latency measured on a saturated VM would describe the hypervisor, not the pipeline — and latency is the exit criterion.

### 8.4 Chaos exercise

The parent spec requires one per phase. Phase 1's:

1. Kill `transcoder` mid-stream — assert `ingest` retries once, then terminates the session with the recorded `end_reason`.
2. Kill ffmpeg directly — assert the supervisor restarts it and the playlist carries `EXT-X-DISCONTINUITY`.
3. Take `control` offline during a publish attempt — assert fail-closed rejection inside the 200 ms budget.

---

## 9. Decomposition into two plans

| Plan                            | Scope                                                                                                        | Exit measurement                                                                                                                                                                              |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **1a — Ingest and control**     | Drizzle, migrations, the three modules, the gRPC hop, hand-rolled RTMP, session lifecycle, TCP/1935 exposure | OBS publishes and holds a stable session; a wrong key is rejected in under 200 ms with the rejection metered and logged; the drop counter is observable under a deliberately stalled consumer |
| **1b — Transcode and delivery** | `transcoder`, the ffmpeg ladder, MinIO, the hls.js player, latency instrumentation, the chaos exercise       | The parent spec's criterion: OBS to browser at three renditions, glass-to-glass measured, with a per-stage breakdown                                                                          |

1a is a usable artifact on its own — a working RTMP server with authenticated, recorded sessions — and it de-risks 1b by proving the phase's largest unknown before any ffmpeg work begins.

---

## 10. Out of scope for Phase 1

Named explicitly so their absence reads as a decision rather than an omission.

- **Authentication and login.** No passwords, no JWT, no login UI. §Context.
- **Low-latency HLS.** No partial segments, no blocking playlist reload. §5.
- **Recording and VOD.** `control.recording` stays empty; Phase 2 gives it an event to react to.
- **Thumbnails.** Merged into `transcoder` by the parent spec, but not built here.
- **NATS and event publishing.** `stream.started` / `stream.ended` are Phase 2. Phase 1 writes session rows directly.
- **Adaptive backpressure.** One documented policy only. Phase 3. §2.5.
- **`tools/loadgen`.** Gains a traffic profile per phase, but is not built here.
- **Multi-node transcoding, GPU encoding, per-stream scheduling.** No measurement yet justifies any of them.
