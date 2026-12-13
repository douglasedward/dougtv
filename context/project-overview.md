# dougtv

## Overview

dougtv is a live-streaming platform built as a **learning vehicle and portfolio
piece**. It has no real users and none are planned. It gets ~50 hrs/week, and
depth is prioritised over breadth or completion. That goal drives every
architectural decision: advice that optimises for shipping speed or
operational simplicity will be wrong here. Operational cost is not the binding
constraint; learning-per-hour is.

The hard problems it exists to teach are the ones a real streaming platform
hides: a hand-rolled RTMP ingest, a supervised transcode ladder, backpressure
on 10k WebSocket connections, at-least-once event delivery with idempotent
consumers, and partial failure across synchronous dependencies. They are made
visible through tracing, metrics and a load harness.

## Goals

1. Build the live-stream hot path in Go deeply enough that each hard problem
   is solved by hand, not delegated to a library.
2. Make every phase end on a **measurement**, not a feature: a published
   number, a chaos exercise, and a written account of what broke first.
3. Leave a repository that reads as applied judgment — every service, buffer
   and dependency justified — rather than generated scaffold.

## Core User Flow

1. A broadcaster publishes from OBS (or ffmpeg) over RTMP to `ingest` on
   port 1935 with a stream key.
2. `ingest` validates the key against `control` over gRPC (fail closed,
   200 ms budget) and opens a stream session.
3. Frames pass through a bounded pipeline to `transcoder`, which runs one
   ffmpeg ladder producing three renditions as HLS in an S3 origin (SeaweedFS). _(Phase 1b)_
4. A viewer opens `apps/web`, which plays the stream with hls.js and reports
   measured latency back to `control`. _(Phase 1b)_
5. Stream lifecycle travels as events on NATS JetStream. _(Phase 2)_
6. Viewers chat through `ws-gateway` and `chat`, with a moderation hop.
   _(Phase 3)_
7. Viewer events land in ClickHouse and drive a live dashboard. _(Phase 4)_

## Features

### Media path

- Hand-rolled RTMP: handshake, chunk-stream demux, AMF0 commands, ack window.
  **Built (Phase 1a).**
- Stream-key auth: SHA-256 hashed keys, fail-closed validation with a
  circuit breaker. **Built (Phase 1a).**
- Bounded frame pipeline that drops to the next keyframe rather than block
  the read loop. **Built (Phase 1a).**
- Transcode ladder → HLS → S3 origin → browser player, with per-stage latency.
  _(Phase 1b)_

### Platform

- Event spine: NATS JetStream, a protobuf envelope, idempotent consumers.
  _(Phase 2)_
- Realtime: `ws-gateway` + `chat` at 10k connections, `ml/moderation` in the
  hot path. _(Phase 3)_
- Analytics: events → ClickHouse → sub-second viewer dashboard. _(Phase 4)_
- Observability throughout: OTel → Prometheus, Tempo, Loki, Grafana.
  **Built (Phase 0).**

## Scope

### In Scope

- The five Go depth-tier services, the one `control` app, `ml/moderation`,
  `apps/web`, and `tools/loadgen`.
- k3d/k3s deployment, CI, and the observability stack.
- A chaos exercise and a results document per phase.

### Out of Scope

Deferred until after Phase 4 and not designed: `admin/web`, the
`recommendation` module, multi-region, CDN integration, real payment
processing in `billing`, mobile clients, and production hardening beyond what
the exit criteria require. Low-latency HLS and ABR switching logic are also
deferred; the player uses hls.js's default selection.

## Success Criteria

Each phase's exit criterion (full table in `progress-tracker.md`):

1. **0:** a Go service deploys via CI and its traces are queryable in Tempo. ✅
2. **1a:** a publisher holds a session; a bad key is refused in under 200 ms. ✅
3. **1b:** OBS to browser at three renditions, latency measured.
4. **2:** a consumer is killed and replayed with zero duplicate effects.
5. **3:** 10k connections, published p99, and a postmortem of the first
   degradation.
6. **4:** a sub-second viewer graph under 10k simulated viewers.
