# Progress Tracker

Update this file after every meaningful implementation change.

## Current Phase

- **Phase 1b: transcode ladder → HLS → MinIO → player.** In progress —
  Tasks 1–17 done, Task 18 (CI) underway.

| Phase | Scope                                                   | Exit criterion                                           | Status               |
| ----- | ------------------------------------------------------- | -------------------------------------------------------- | -------------------- |
| 0     | Topology collapse, defect fixes, k3d, observability, CI | Go service deploys via CI, traces queryable in Tempo     | ✅ Done (2026-08-19) |
| 1a    | RTMP ingest + control persistence and gRPC              | Publisher holds a session; bad key refused <200ms        | ✅ Done (2026-08-20) |
| 1b    | Transcode ladder → HLS → MinIO → player                 | OBS to browser at three renditions, latency measured     | 🟨 In progress       |
| 2     | NATS JetStream spine, envelope, idempotent consumers    | Consumer killed and replayed with zero duplicate effects | ⬜                   |
| 3     | `ws-gateway` + `chat` under load; moderation hop        | 10k connections, published p99, degradation postmortem   | ⬜                   |
| 4     | Events → ClickHouse → live dashboard                    | Sub-second viewer graph under 10k simulated viewers      | ⬜                   |

## Current Goal

- Execute `docs/superpowers/plans/2026-08-20-phase-1b-transcode-and-delivery.md`
  (21 tasks). Tasks 1–17 are done; Task 18 is next.

## Completed

- **Phase 0:** 22 services collapsed to `control` + `ws-gateway`; nine
  scaffold defects fixed; k3d cluster, Helm observability stack, CI.
  `make smoke` asserts traces reach Tempo.
- **Phase 1a:** hand-rolled RTMP in `ingest`; `control` persistence and gRPC
  `StreamService`; fail-closed key validation (p99 11.6 ms against 200 ms);
  deploy of both to k3d; CI integration tests and an end-to-end publish
  assertion. Results: `docs/phase-1a-results.md`.
- **1b preparation (2026-09-18):** the plan was checked against the code (no
  commits since it was written, so no drift), its five spec deviations were
  signed off, and it was committed. The `context/` files were filled in.
- **1b Task 1 (2026-09-18):** `dougtv.media.v1` (`IngestMedia`, client-
  streaming) added; `EndSessionRequest.renditions` added to
  `dougtv.stream.v1`. Generated and verified: `buf lint`, `buf generate`,
  `go build ./packages/proto/...`.
- **1b Task 2 (2026-09-18):** MinIO added to Compose and to
  `infra/k8s/base`, bucket `dougtv-hls` with anonymous `download` and
  CORS open — verified locally (upload, anonymous `curl`, CORS header).
  `kubectl kustomize infra/k8s/base` validated, not deployed. Two
  deviations, both scoped to this task only: MinIO images pulled from
  `quay.io/minio/*` (Docker Hub withdrew them — see CLAUDE.md's Tooling
  traps), and ClickHouse's host-side Compose port moved 9000 → 9004 to
  free 9000 for MinIO's S3 API (nothing uses ClickHouse's port yet).
- **1b Task 3 (2026-09-18):** `packages/go/flv` — tag encoding
  (`FileHeader`, `Tag`/`AppendTag`) and the sequence-header `Cache`
  (`IsKeyframe`, `IsAVCSequenceHeader`, `IsAACSequenceHeader`). Built
  test-first per the plan. `ingest`'s `pipeline.IsKeyframe` now delegates
  to it. `go test ./packages/go/flv/... ./services/edge/ingest/... -race`
  and `make lint`/`make test` pass.
- **1b Task 4 (2026-09-18):** `services/media/transcoder` skeleton — config
  (test-first, same validation shape as `ingest`'s), OTel metrics, and
  `main.go` on the Phase 0 template (telemetry → health → gRPC → HTTP,
  drain-then-teardown). Proved live: `/healthz` and `/readyz` answered,
  SIGTERM drained and logged `stopped cleanly` after `DRAIN_DELAY`. The
  gRPC server has no service registered yet — Task 10.
- **1b Task 5 (2026-09-18):** `internal/encoder` — `DefaultLadder`
  (1080p/720p/480p) and `Args`, the one-process ffmpeg invocation that
  decodes once and splits three ways. Built test-first, then proved
  against real ffmpeg 9.0.1: `testsrc` → master playlist naming all
  three variants, `EXT-X-PROGRAM-DATE-TIME` present, `.ts` segments per
  rendition.
- **1b Task 6 (2026-09-18):** `internal/encoder`'s `Supervisor` —
  restarts ffmpeg on stalled _output_ (spec §3.3), not on liveness;
  bounded restart budget; prelude replay on restart; `Write` blocks
  through to the process so backpressure reaches ingest's pipeline
  rather than buffering here. `FFmpegStarter` wraps the real binary.
  `go test ./services/media/transcoder/internal/encoder/... -race
-count=5` is clean.
- **1b Task 7 (2026-09-18):** `internal/store` — the MinIO uploader
  (`ContentType`, `CacheControl`: `no-cache` for playlists, hard
  `max-age` for segments). Verified against real MinIO via
  testcontainers (`quay.io/minio/minio`, same reason as Task 2).
  Along the way, `testcontainers-go` transitively bumped `otelhttp` to
  v0.69.0, which removed `WithRouteTag`; `telemetry.Route` now uses the
  `Labeler` otelhttp puts in the request context instead — see
  `packages/go/telemetry/http.go`. `make test`, `make lint`, and
  `make test-int` (control's 22 + Go's `-tags integration`, MinIO
  included) all pass.
- **1b Task 8 (2026-09-18):** `internal/publisher` — uploads ffmpeg's
  output directory in the correctness order (spec §3.2): segments, then
  the media playlists naming them, then the master. Skips `.tmp` files
  mid-write; a version fingerprint (mtime+size) makes segments upload
  once and playlists reupload on every rewrite. `Progress()` counts
  files on disk, not uploads, so a MinIO outage isn't mistaken for a
  wedged encoder by the Task 6 supervisor.
- **1b Task 9 (2026-09-18):** `internal/session` ties the ladder,
  supervisor and publisher together per stream (spec §3.5 isolation):
  per-session directory, `Prelude()` (FLV file header + cached sequence
  headers — a bare header-less replay makes a restarted ffmpeg exit
  immediately), `NextSegmentNumber` for restart continuity, and
  `Close()`'s summary (renditions, frames, restarts, playback URL) —
  the shape `IngestMediaResponse` and `EndSessionRequest.renditions`
  need in Task 10/13.
- **1b Task 10 (2026-09-18):** `internal/server` implements
  `MediaServiceServer.IngestMedia` — enforces open-then-frames
  (`FailedPrecondition`/`InvalidArgument` on violation), maps the wire
  `FrameKind` enum to `flv.TagType`, and closes the session (summary →
  `IngestMediaResponse`) on both a clean EOF and a write failure.
  `main.go` is now fully wired: MinIO uploader, `session.New` behind
  `NewStream`, `RegisterMediaServiceServer`. Proved live: `/readyz`
  answers `ok` with the real gRPC service registered, SIGTERM drains
  cleanly.
- **1b Task 11 (2026-09-18):** `transcoder`'s Dockerfile (Alpine +
  ffmpeg, per deviation 1), `infra/k8s/services/transcoder`, `ingest`'s
  deployment pointed at it, and `run-transcoder`/`deploy-transcoder`
  make targets. `deploy-control` now also waits on MinIO and its
  init Job. Both new kustomizations validated with `kubectl kustomize`.
  **The image itself is unverified** — see Open Questions.
- **1b Task 12 (2026-09-18):** `ingest/internal/transcoder.Sink`
  implements `pipeline.Sink` — spec §3.4's failure direction: one
  retry inside `TRANSCODER_RETRY_WINDOW` replaying cached sequence
  headers into the fresh stream (a new transcoder session means a new
  ffmpeg), then `ErrDownstream` on a second break. Two new metrics,
  `ingest_downstream_reconnects`/`_failures`. Not yet wired into
  `main.go` or `rtmp.Options.NewSink` — that's Task 13.
- **1b Task 13 (2026-09-18) — the pipeline moved real video end to
  end.** `transcoder.Sink` wired into `ingest`'s `main.go`;
  `Authenticator.EndSession` and `auth.Client.EndSession` carry
  renditions; `conn.finish` reads them from the sink via an optional
  `Renditions() []string` interface. Proved live per spec §8.3: control
  - transcoder + ingest running natively, 20s of real ffmpeg video
    published over RTMP — master playlist named all three variants,
    media playlists carried `EXT-X-PROGRAM-DATE-TIME`, segments landed in
    MinIO with correct `Content-Type`/`Cache-Control`, zero encoder
    restarts, work directory cleaned up on close. Along the way: two
    environment issues, not code — a stale Colima port-forward left over
    from the Task 11 network incident meant Postgres accepted internal
    connections but wasn't reachable from the host until its container
    was recreated; and `ingest`/`transcoder` both default their HTTP
    health port to 8080, which crashes one when both run natively side by
    side (spec §8.3's own loop) — fixed by giving `run-transcoder`
    `PORT=8081`.
- **1b Task 14 (2026-09-18):** `StreamSessionService.end` and the gRPC
  controller now carry `renditions` (the column already existed, added
  ahead of need in Phase 1a — no migration). Idempotent `end()` means a
  racing `server_shutdown` cannot blank what the real ending recorded.
  Asserted at both layers: the service directly, and over real gRPC.
  `pnpm --filter @dougtv/control test:int` — 26/26 pass.
- **1b Task 15 (2026-09-18):** `POST /api/v1/playback-metrics` in
  `analytics-api` — `parsePlaybackMetric` clamps latency to
  `MAX_LATENCY_SECONDS`, checks the slug against a closed pattern, and
  reduces `rendition` to the known ladder or `'unknown'`, because every
  field from this unauthenticated endpoint becomes a metric value or
  label. Records `playback_latency_seconds`/`playback_buffer_seconds`
  histograms. CORS enabled on `control` so the player (a different
  origin) can post. `pnpm --filter @dougtv/control test:int` — 29/29;
  root `pnpm lint` boundary check clean.
- **1b Task 16 (2026-09-18):** the hls.js player — `computeLatencySeconds`
  (null on no program-date-time, negative, or implausible gaps, so a
  skewed viewer clock never enters the series) and `bufferAheadSeconds`,
  test-first with vitest (deviation 4). `<Player>` posts a report every
  5s with `keepalive`. Route `/watch/[slug]`. Watched a real 40s
  broadcast through it: control+transcoder+ingest+Next dev all running,
  verified over HTTP (page render, CORS preflight, a simulated 204
  metric POST, master playlist live during publish) — no browser
  automation available here to confirm the picture and ABR selector.
  `packages/tsconfig/nextjs.json` gained `lib: DOM`/`DOM.Iterable`
  (first DOM-touching code in `apps/web`; `base.json` is ES2022-only
  for the server-side packages sharing it).
- **1b Task 17 (2026-09-18):** `scripts/stream-test.sh` now asserts the
  full Phase 1b path — master playlist, all three renditions, every
  listed segment actually fetchable (the Task 8 ordering rule), and
  renditions recorded on the session row — alongside 1a's assertions.
  Ran clean against the real local stack. The plan's 4s settle time
  measured too tight here (~7s observed for ffmpeg-close → final
  upload → `EndSession` end to end); bumped to 8s.

## In Progress

- 1b Task 18: CI and the in-cluster smoke run. Workflow changes pushed
  with the rest of 1b (36 commits had never left this machine). **First
  CI run (2026-12-13) failed three jobs, two root causes:**
  1. `format:check` — four files had drifted from Prettier; `make lint`
     does not run it, so nothing local caught it. Fixed.
  2. Go integration **and** `deploy-smoke` — MinIO withdrew its images
     from `quay.io` too (anonymous pulls: 401; `minio/minio` on GitHub
     is archived). The `minio`/`minio-init` pods sat in `ErrImagePull`
     and `make deploy-control` timed out on the MinIO rollout. Replaced
     by SeaweedFS — **plan deviation 6**. Verified locally before
     pushing: compose service, healthcheck and idempotent bucket init;
     the Go integration test against SeaweedFS, now also asserting
     anonymous GET headers and an anonymous PUT refused (and shown to
     fail when anonymous read is removed); every kustomization renders.
     And end to end: control + transcoder + ingest natively against
     SeaweedFS, `make stream-test` passed — master playlist, all three
     renditions, every listed segment fetched anonymously, renditions
     recorded — with zero encoder restarts and no transcoder warnings.
     Also from that run: the `transcoder` image **built** in CI for the
     first time, and the proto job passed with the plugins pinned.

  **Second run (2026-12-13):** CI fully green, including Go integration
  against SeaweedFS. `deploy-smoke` got past the S3 origin (rollout and
  init Job in 3s) and failed at `control-migrate`: **the `control` image
  never contained `drizzle/`**, so the migrator exits with `Can't find
meta/_journal.json` on every attempt. Reproduced in the real image
  locally. This is almost certainly the unexplained August failure too —
  the migrate Job has never succeeded in a cluster. Integration tests
  missed it because they run from the source tree. Fixed with one `COPY`
  in `services/control/Dockerfile`; `deploy-smoke` now also dumps the
  migrate Job's logs on failure. The local rebuild of the fixed image
  failed because this Mac's disk filled, which damaged the Colima VM's
  storage — see Open Questions.

## Next Up

- 1b Task 19: the chaos exercise.

## Open Questions

Known gaps from Phase 1a, deliberately **not** closed before 1b (decided
2026-09-18):

- OBS has never been used; ffmpeg stands in for it. Closing this takes OBS
  plus `DURATION=300 make stream-test`.
- The longest publish tested is 10 s, so the ack window has not been observed
  across a long broadcast.
- The in-cluster path is exercised only by CI's `deploy-smoke`, not locally.
- The player (Task 16) has never been checked in an actual browser — only
  over HTTP (page render, CORS, a simulated metrics POST). Whether the
  picture renders and the ABR quality selector works is unconfirmed.

Added 2026-09-18, during 1b Task 11:

- **`transcoder`'s Docker image has never been run.** _Built for the
  first time in CI on 2026-12-13; running it is `deploy-smoke`'s job._ This
  machine's Colima VM cannot reach any Google-network IP (`AS15169`) at
  the raw TCP level — confirmed with `nc` against several
  `proxy.golang.org` addresses — while the host and GitHub are both
  reachable, so `go mod download` cannot complete inside the build.
  Restarting Colima did not change it; the block looks external to
  Colima (e.g. a router/firewall rule scoped to the VM's virtual
  network segment). The Dockerfile matches the plan exactly, but its
  ffmpeg version, non-root uid, and image size (the cost of deviation 1,
  meant for the results doc) are all unconfirmed. Retry once the network
  path clears, or from a different network.

Added 2026-12-13, while loading context for 1b Task 18:

- **`deploy-smoke` has never passed with `control` and `ingest` in it.**
  Its only run since those steps were added (2026-08-21, on
  `docs: how the Phase 1a measurements were instrumented`) failed at
  "Deploy control and ingest" with exit code 2. The logs have expired
  (HTTP 410), so the cause is unknown. The 1a results describe the
  in-cluster path as exercised by CI; in practice it has not yet passed
  there. Task 18's first push inherits this alongside its own unknowns
  (the `transcoder` image, the S3 origin's init Job, three x264 encodes
  on a two-core runner). The 2026-12-13 run failed at the same step, but
  on the MinIO image pull — MinIO was added after August, so the August
  failure had a different, still unknown cause.

Added 2026-12-13, during 1b Task 18:

- **The Colima VM's data disk was damaged by a full host disk.** With
  ≈150 MiB free, Colima's sparse disk image could not grow; the VM
  logged buffer I/O errors and an aborted ext4 journal, and Docker could
  no longer read image blobs. Host space has since been freed; Colima
  needs a restart, and if the errors persist the VM disk needs a check
  or recreating. Until then nothing needing local Docker (`make
test-int`, compose, image builds) can run here.

## Architecture Decisions

Standing decisions are in `architecture.md` and
`docs/adr/0001-architecture-reframe.md`. Recent ones:

- **1b deviations, all signed off 2026-09-18:**
  1. The `transcoder` image is `alpine:3.21` + ffmpeg, not distroless. It
     needs ffmpeg; non-root, read-only root and dropped capabilities are kept.
  2. Renditions reach `control` on `EndSession`, not a new RPC, so they are
     written once at session close. Nothing reads them during a broadcast.
  3. FLV encoding lives in `packages/go/flv`, because it has two consumers.
  4. `apps/web` gets vitest, because the latency arithmetic is the published
     number.
  5. The uploader polls every 200 ms rather than using `fsnotify`, because it
     shares the stall watchdog's timer.

- **1b deviation 6, decided 2026-12-13:** the S3 origin is SeaweedFS
  (`chrislusf/seaweedfs:4.57`), not MinIO, after MinIO's images left every
  public registry. Chosen over a frozen Bitnami image, a `latest`-only
  Chainguard image, or building archived MinIO source. `transcoder`'s
  config is now `S3_*`; host port 9000 and the bucket are unchanged.
  Full rationale in the plan's deviations section.

## Session Notes

- Local Go is 1.27.1; the project pins 1.26, which it builds fine.
- `pipeline.Sink` is the 1b seam: `rtmp.Options.NewSink` swaps `DiscardSink`
  for the transcoder client, and the buffer, drop policy and counters start
  doing real work unchanged.
- The drop counter reads zero in 1a because `DiscardSink` never blocks. The
  transcoder is the first consumer that can stall.
- testcontainers ignores the Docker CLI context under Colima;
  `services/control/test/support/docker-host.ts` resolves it as a jest
  `globalSetup`.
