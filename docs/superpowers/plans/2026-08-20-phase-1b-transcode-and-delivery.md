# Phase 1b — Transcode and Delivery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Carry the frames Phase 1a already decodes across a bounded gRPC stream into a supervised ffmpeg ladder, package them as HLS into MinIO, play them in a browser at three renditions, and publish a per-stage latency breakdown that a photograph agrees with.

**Architecture:** `services/media/transcoder` is a new Go service built from the Phase 0 template. `ingest` opens a client-streaming `IngestMedia` RPC per publish and replaces `pipeline.DiscardSink` with a sink that writes to it; the transcoder reassembles FLV tags from the frames, feeds them to one ffmpeg process that decodes once and encodes three renditions, and a Go publisher watches ffmpeg's output directory and PUTs to MinIO — segments before the playlists that reference them. ffmpeg is supervised by output, not by liveness: no new segment within three segment durations means kill, restart with `append_list+discont_start`, and replay the cached sequence headers. `apps/web` gains an hls.js player that computes latency from `EXT-X-PROGRAM-DATE-TIME` and reports it to `control`, which turns it into a Grafana series.

**Tech Stack:** Go 1.26, ffmpeg (libx264 + aac), MinIO + `minio-go/v7`, gRPC (client-streaming), NestJS 11 / Node 22, Next.js 15 / React 19 + hls.js, pnpm 9.15.0 workspaces, Turborepo, buf v2 + protobuf, testcontainers (Go and Node), OpenTelemetry, Docker, k3d/k3s, kustomize, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-08-20-phase-1-media-pipeline-design.md`

**Predecessor:** `docs/superpowers/plans/2026-08-20-phase-1a-ingest-and-control.md`, whose results and open threads are in `docs/phase-1a-results.md`. Read "What Phase 1b should know" before Task 1.

## Global Constraints

- **Go version:** `1.26` in `go.mod`. Go builds use `golang:1.26-alpine`.
- **Node version:** `>=22`. Package manager is pinned: `pnpm@9.15.0`. `--legacy` is a pnpm 10 flag and is rejected by 9.15.0.
- **Go module path:** `github.com/douglasedward/dougtv`. Shared libraries import as `github.com/douglasedward/dougtv/packages/go/<name>`.
- **npm scope:** `@dougtv/*`. All workspace packages are `"private": true`.
- **Every service** initialises telemetry, exposes `/healthz` and `/readyz`, and registers a graceful-shutdown sequence. Template: `services/edge/ingest/cmd/ingest/main.go`.
- **Liveness never depends on anything external.** Readiness may; liveness may not.
- **No unbounded queues.** Every buffer declares a capacity and a documented policy for what happens when it fills.
- **Single writer per store.** Postgres ← `control` only. `transcoder` never touches Postgres; anything it needs recorded travels back through `ingest` and `control`'s gRPC surface. MinIO ← `transcoder` only.
- **Every synchronous dependency declares a timeout, a breaker, and a failure direction.** New in this plan: `ingest → transcoder` — one retry inside `TRANSCODER_RETRY_WINDOW`, then **fail closed** by terminating the RTMP session (spec §3.4).
- **Integration tests use real infrastructure** (testcontainers), not mocks. `make test` must keep working without Docker; anything needing Docker goes behind `make test-int`.
- **All containers run as non-root** with a **numeric** `USER`. A name cannot be resolved by the kubelet's `runAsNonRoot` check.
- **Every gRPC client calls `cc.Connect()` at startup.** `grpc.NewClient` dials lazily; the first RPC otherwise pays connection setup inside its timeout budget. This cost Phase 1a a day — see `docs/phase-1a-results.md`, "What broke first".
- **`buf` is a workspace devDependency** (`@bufbuild/buf` in `packages/proto`), never a system tool. Any binary a pnpm script invokes must be a declared dependency.
- **OTel instrument names carry no `_total` suffix.** The Prometheus exporter appends it to counters; `..._total` would surface as `..._total_total`.
- **Do not build images while the observability stack is running on this machine.** The 6 GB Colima VM was measured at load average 64 on 4 CPUs doing exactly that. In-cluster verification belongs in CI.
- **Commit after every task.** Conventional Commits (`feat:`, `fix:`, `chore:`, `docs:`, `refactor:`, `test:`, `ci:`). No `Co-Authored-By` trailers, no tool-attribution footers.

## Plan-level deviations from the spec

**Deviations 1–5 signed off on 2026-09-18, as written.** No alternative was chosen for any of them. Deviation 6 was added and decided on 2026-12-13.

**1. `transcoder`'s image is Alpine, not distroless.**

Every other Go service in this repository ships on `gcr.io/distroless/static-debian12:nonroot`. `transcoder` cannot: it executes `ffmpeg`, and distroless static has no ffmpeg, no dynamic loader, and no shell. The image is `alpine:3.21` plus the `ffmpeg` package, still with a numeric `USER 65532:65532`, still `readOnlyRootFilesystem: true` with an `emptyDir` mounted at the work directory.

Rationale: the alternative is a statically linked ffmpeg copied into distroless, which means either trusting a third-party static build or building ffmpeg from source in CI. Neither teaches anything this phase is about, and both make the image harder to reason about than a pinned Alpine package. The security properties that actually matter here — non-root, no privilege escalation, read-only root, all capabilities dropped — are preserved.

**2. Renditions reach `control` on `EndSessionRequest`, not on a new RPC.**

Spec §4.1 says `stream_session.renditions` is populated in 1b. The transcoder is the only component that knows what it actually produced, and the media RPC is client-streaming, so its single response arrives when the stream ends. Rather than adding a `SetSessionRenditions` RPC or promoting the media stream to bidirectional — which spec §4.3 explicitly says not to do speculatively — `ingest` takes the renditions from the `IngestMediaResponse` summary and passes them on the `EndSession` call it already makes.

Consequence: `renditions` is written once, when the session closes, not while it is live. Nothing in Phase 1 reads it during a broadcast; the player resolves its URL from the channel slug.

**3. FLV tag encoding lives in `packages/go/flv`, not inside either service.**

`ingest` needs sequence-header detection to replay them after a reconnect; `transcoder` needs both detection and tag encoding to rebuild a stream for ffmpeg. Two consumers is the same bar `envcfg` was extracted at in Phase 1a.

**4. `apps/web` gains a test harness (`vitest`) it has never had.**

The player's latency arithmetic is the number this phase publishes, so it gets a test rather than a manual look. Vitest is one devDependency and one config file, and `turbo test` picks it up with no root changes.

**5. The output publisher polls rather than watching inodes.**

`fsnotify` would be a new dependency for a loop that has to run on a timer anyway — the ffmpeg stall watchdog is a timer, and it reads the same directory scan. `UPLOAD_POLL_INTERVAL` defaults to 200ms and its contribution is a line in the latency breakdown rather than an unexamined constant.

**6. The HLS origin is SeaweedFS, not MinIO.** _Added 2026-12-13, during Task 18; the switch was chosen by the project owner over three ways of keeping MinIO._

MinIO withdrew its images from every public registry this project could pull from — Docker Hub first, then `quay.io/minio/*` (anonymous pulls now return 401) — and archived `github.com/minio/minio` (last release `RELEASE.2025-10-15T17-29-55Z`). Task 18's first CI run failed on exactly that, in both the Go integration job and `deploy-smoke`. The remaining MinIO sources were a frozen Bitnami legacy image, a `latest`-only Chainguard image pinnable by digest, or building the archived source ourselves; each keeps the name while losing the maintenance.

SeaweedFS (`chrislusf/seaweedfs:4.57`) was verified against what this phase needs from its object store before the switch: SigV4 PUTs from `minio-go` carrying `Content-Type` and `Cache-Control`, path-style anonymous GETs that return both headers unchanged, CORS on GET and preflight, anonymous writes and listing refused, and a `/healthz` for probes. Anonymous read is declared in a static S3 identity file rather than applied by a client after startup. A PUT into a missing bucket is refused, so bucket creation stays a configuration step (an init Job, as before) — now run with `weed shell` from the same image, so `mc` is gone.

Consequences: wherever the spec says MinIO, read "the S3 origin, SeaweedFS". `minio-go` stays as the client, since it is a generic S3 SDK. `transcoder`'s configuration is named for the protocol, not the product: `S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_BUCKET`, `S3_USE_SSL`, `S3_PUBLIC_BASE_URL`. Host port 9000 and the `dougtv-hls` bucket are unchanged, so every playback URL is too. Garage was the other candidate and was rejected because its anonymous reads are served only by its website endpoint, which selects the bucket by `Host` header and so does not fit path-style URLs on `localhost`.

---

## File Structure

After Phase 1b:

```
packages/proto/
  dougtv/media/v1/media.proto           # NEW — IngestMedia, client-streaming
  dougtv/stream/v1/stream.proto         # MODIFIED — EndSessionRequest.renditions
  gen/{go,ts}/...                       # regenerated, committed

packages/go/flv/                        # NEW — shared FLV semantics
  flv.go                                # tag encoding, file header
  sequence.go                           # sequence-header detection + cache
  flv_test.go, sequence_test.go

services/media/transcoder/              # NEW SERVICE
  Dockerfile                            # alpine + ffmpeg, USER 65532:65532
  cmd/transcoder/main.go
  internal/config/config.go
  internal/metrics/metrics.go
  internal/encoder/
    args.go, args_test.go               # the ladder as ffmpeg arguments
    supervisor.go, supervisor_test.go   # output watchdog, restart budget
  internal/store/
    minio.go                            # uploader
    minio_int_test.go                    # //go:build integration
  internal/publisher/
    publisher.go, publisher_test.go     # scan + upload ordering
  internal/session/
    session.go, session_test.go         # per-session isolation
  internal/server/
    server.go, server_test.go           # IngestMedia

services/edge/ingest/
  internal/transcoder/sink.go           # NEW — the real pipeline.Sink
  internal/transcoder/sink_test.go
  internal/config/config.go             # MODIFIED — transcoder settings
  internal/rtmp/conn.go                 # MODIFIED — renditions to EndSession
  internal/rtmp/server.go               # MODIFIED — Options.NewSink stays the seam
  internal/metrics/metrics.go           # MODIFIED — downstream instruments
  cmd/ingest/main.go                    # MODIFIED — real sink, eager Connect

services/control/
  src/modules/stream-session/
    stream-session.service.ts           # MODIFIED — end() records renditions
    stream.grpc.controller.ts           # MODIFIED — passes them through
  src/modules/analytics-api/
    playback-metrics.controller.ts      # NEW — POST /api/v1/playback-metrics
    playback-metrics.ts                 # NEW — validation + histogram
    analytics-api.module.ts             # MODIFIED
    index.ts                            # MODIFIED
  src/main.ts                           # MODIFIED — CORS for the player
  test/playback-metrics.int-spec.ts     # NEW
  test/stream-session.int-spec.ts       # MODIFIED — renditions persisted

apps/web/
  src/app/watch/[slug]/page.tsx         # NEW — route
  src/components/player.tsx             # NEW — hls.js, quality selector
  src/lib/latency.ts                    # NEW — the arithmetic, tested
  src/lib/latency.test.ts               # NEW
  vitest.config.ts                      # NEW
  package.json                          # MODIFIED — hls.js, vitest

infra/
  compose/docker-compose.infra.yml      # MODIFIED — MinIO + bucket init
  k8s/base/minio.yaml                   # NEW — Deployment, Service, Secret, init Job
  k8s/base/kustomization.yaml           # MODIFIED
  k8s/services/transcoder/{deployment,service,kustomization}.yaml   # NEW
  k8s/services/ingest/deployment.yaml   # MODIFIED — transcoder address
  observability/dashboards/phase-1-media-pipeline.json              # NEW

scripts/
  stream-test.sh                        # MODIFIED — asserts HLS output
  chaos-1b.sh                           # NEW — spec §8.4, three scenarios

docs/
  measuring-phase-1b.md                 # NEW — method
  phase-1b-results.md                   # NEW — the breakdown

Makefile                                # MODIFIED — run-transcoder, deploy-transcoder, test-int
.env.example                            # MODIFIED
.github/workflows/{ci,deploy-smoke}.yml # MODIFIED
CLAUDE.md, README.md                    # MODIFIED — phase table, commands
```

---

# Part A — Contracts and infrastructure

Nothing downstream compiles until the contract exists, and nothing can be stored until MinIO does.

### Task 1: The `dougtv.media.v1` contract, and renditions on `EndSession`

**Files:**

- Create: `packages/proto/dougtv/media/v1/media.proto`
- Modify: `packages/proto/dougtv/stream/v1/stream.proto`
- Generated: `packages/proto/gen/go/dougtv/media/v1/*.pb.go`, `packages/proto/gen/ts/dougtv/media/v1/*_pb.ts`

**Interfaces:**

- Consumes: nothing.
- Produces:
  - `mediav1.MediaServiceClient` / `MediaServiceServer` with `IngestMedia(stream IngestMediaRequest) returns (IngestMediaResponse)`
  - `mediav1.IngestMediaRequest` with a `oneof payload { StreamOpen open = 1; MediaFrame frame = 2; }`
  - `mediav1.StreamOpen{ SessionId, ChannelId, ChannelSlug, IngestNode string }`
  - `mediav1.MediaFrame{ Kind FrameKind; TimestampMs uint32; Keyframe bool; Payload []byte }`
  - `mediav1.FrameKind_FRAME_KIND_{AUDIO,VIDEO,METADATA}`
  - `mediav1.IngestMediaResponse{ Renditions []string; FramesReceived, SegmentsUploaded uint64; EncoderRestarts uint32; PlaybackUrl string }`
  - `streamv1.EndSessionRequest.Renditions []string`

**Naming is constrained by buf lint.** `buf.yaml` uses the `STANDARD` category, which includes `RPC_REQUEST_STANDARD_NAME` and `RPC_RESPONSE_STANDARD_NAME`: the messages _must_ be `IngestMediaRequest` and `IngestMediaResponse`. A `MediaPacket`/`MediaSummary` pair fails `pnpm lint` and CI's `proto` job.

- [ ] **Step 1: Write the media contract**

Create `packages/proto/dougtv/media/v1/media.proto`:

```proto
syntax = "proto3";
package dougtv.media.v1;

option go_package = "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/media/v1;mediav1";

// MediaService receives one publisher's decoded frames.
//
// Client-streaming, ingest -> transcoder. The single response arrives
// when the publisher disconnects and the ladder has been flushed, which
// is why renditions are recorded at the end of a session rather than at
// its start. Promote to bidirectional only if transcoder turns out to
// need an in-band signal back to ingest; there is no such need today,
// and HTTP/2 flow control already carries the backpressure signal.
service MediaService {
  rpc IngestMedia(stream IngestMediaRequest) returns (IngestMediaResponse);
}

// The first message on a stream must be `open`; every later message must
// be `frame`. A stream that opens twice, or sends media before opening,
// is a client bug and is refused.
message IngestMediaRequest {
  oneof payload {
    StreamOpen open = 1;
    MediaFrame frame = 2;
  }
}

message StreamOpen {
  // control's session id. May be empty: session bookkeeping fails open,
  // so a publisher can be live without a row. The transcoder must not
  // treat an empty id as a reason to refuse media.
  string session_id = 1;
  string channel_id = 2;
  // Slug, not id, is what the playback URL is built from.
  string channel_slug = 3;
  string ingest_node = 4;
}

enum FrameKind {
  FRAME_KIND_UNSPECIFIED = 0;
  FRAME_KIND_AUDIO = 1;
  FRAME_KIND_VIDEO = 2;
  FRAME_KIND_METADATA = 3;
}

message MediaFrame {
  FrameKind kind = 1;
  // RTMP message timestamp, milliseconds, as sent by the publisher.
  uint32 timestamp_ms = 2;
  bool keyframe = 3;
  // One FLV tag body — exactly the bytes RTMP carried, unwrapped.
  bytes payload = 4;
}

message IngestMediaResponse {
  // What the ladder actually produced, e.g. ["1080p","720p","480p"].
  repeated string renditions = 1;
  uint64 frames_received = 2;
  uint64 segments_uploaded = 3;
  // How many times the supervisor had to restart ffmpeg. Non-zero means
  // the playlist carries EXT-X-DISCONTINUITY.
  uint32 encoder_restarts = 4;
  string playback_url = 5;
}
```

- [ ] **Step 2: Add renditions to `EndSessionRequest`**

In `packages/proto/dougtv/stream/v1/stream.proto`, replace the `EndSessionRequest` message with:

```proto
message EndSessionRequest {
  string session_id = 1;
  EndReason reason = 2;

  // What the transcoder produced for this session, from the media RPC's
  // summary. Empty when the session never reached the transcoder — a
  // rejected publish, or a downstream failure before the first segment.
  repeated string renditions = 3;
}
```

Adding a field is not a breaking change under buf's `FILE` category, so CI's `buf breaking` step stays green.

- [ ] **Step 3: Generate and verify**

```bash
pnpm --filter @dougtv/proto lint
pnpm --filter @dougtv/proto build
ls packages/proto/gen/go/dougtv/media/v1/
```

Expected: `media.pb.go` and `media_grpc.pb.go` exist; lint reports nothing.

If lint complains about message naming, the RPC request/response rule above is the reason — rename rather than adding an exception to `buf.yaml`.

- [ ] **Step 4: Prove the generated Go surface compiles into the module**

Create `packages/proto/gen/go/dougtv/media/v1/.keep` if generation produced no directory (it should have). Then:

```bash
go build ./packages/proto/...
```

Expected: no output.

- [ ] **Step 5: Commit**

```bash
git add packages/proto
git commit -m "feat(proto): client-streaming media contract and session renditions"
```

---

### Task 2: MinIO — locally, in the cluster, and as committed configuration

**Files:**

- Modify: `infra/compose/docker-compose.infra.yml`
- Create: `infra/k8s/base/minio.yaml`
- Modify: `infra/k8s/base/kustomization.yaml`
- Modify: `.env.example`
- Modify: `Makefile`

**Interfaces:**

- Consumes: nothing.
- Produces: a MinIO reachable at `localhost:9000` with bucket `dougtv-hls`, anonymous `download` policy, and CORS open — the three properties the browser player depends on. In-cluster: `minio.dougtv.svc.cluster.local:9000` and a `minio-credentials` Secret.

**The bucket must be publicly readable and CORS-enabled**, or hls.js fetches fail with an opaque network error that looks like a transcoder bug. Both are configuration in this task, never `mc` typed by hand — spec §5.

- [ ] **Step 1: Pin the image tags**

MinIO tags are timestamps and the newest one moves. Resolve them once, now, and write down what you got:

```bash
docker pull minio/minio:RELEASE.2025-04-22T22-12-26Z || \
  echo "tag gone — pick the newest RELEASE.* from https://hub.docker.com/r/minio/minio/tags and use it below"
docker pull minio/mc:RELEASE.2025-04-16T18-13-26Z || \
  echo "tag gone — pick the newest RELEASE.* from https://hub.docker.com/r/minio/mc/tags and use it below"
```

Use whichever tags actually pulled in every file below, and keep the two consistent. An unpinned `:latest` is what makes a cluster rebuilt in six months a different cluster.

- [ ] **Step 2: Add MinIO to the local infrastructure**

Append to `infra/compose/docker-compose.infra.yml`, inside `services:` and before the `volumes:` block:

```yaml
# HLS origin. The player fetches segments from here directly: proxying
# them through Next.js would tax every latency reading, which is the
# one number this phase exists to publish.
minio:
  image: minio/minio:RELEASE.2025-04-22T22-12-26Z
  command: ['server', '/data', '--console-address', ':9001']
  environment:
    MINIO_ROOT_USER: dougtv
    MINIO_ROOT_PASSWORD: dougtv-secret
    # The browser fetches segments cross-origin from the Next dev
    # server. Without this every request fails CORS preflight and the
    # player reports a network error that looks like a transcoder bug.
    MINIO_API_CORS_ALLOW_ORIGIN: '*'
  ports:
    - '9000:9000'
    - '9001:9001'
  volumes:
    - minio_data:/data
  healthcheck:
    test: ['CMD', 'mc', 'ready', 'local']
    interval: 5s
    timeout: 5s
    retries: 10

# Creates the bucket and opens it for anonymous reads. Runs to
# completion and exits; `docker compose up -d` leaves it stopped.
minio-init:
  image: minio/mc:RELEASE.2025-04-16T18-13-26Z
  depends_on:
    minio:
      condition: service_healthy
  entrypoint:
    - /bin/sh
    - -c
    - |
      mc alias set local http://minio:9000 dougtv dougtv-secret &&
      mc mb --ignore-existing local/dougtv-hls &&
      mc anonymous set download local/dougtv-hls
```

And add `minio_data:` to the `volumes:` block at the bottom of the file.

- [ ] **Step 3: Verify the bucket really is anonymously readable**

```bash
make infra-up
sleep 10
docker compose -f infra/compose/docker-compose.infra.yml \
               -f infra/compose/docker-compose.dev.yml logs minio-init
echo hello > /tmp/probe.txt
docker run --rm --network host -v /tmp/probe.txt:/probe.txt \
  minio/mc:RELEASE.2025-04-16T18-13-26Z sh -c \
  "mc alias set l http://localhost:9000 dougtv dougtv-secret && mc cp /probe.txt l/dougtv-hls/probe.txt"
curl -fsS http://localhost:9000/dougtv-hls/probe.txt
```

Expected: `hello`. A 403 means the anonymous policy did not apply — re-read the `minio-init` logs before continuing, because every later task assumes this works.

Then check CORS specifically, which is a different failure from the policy:

```bash
curl -sS -I -H 'Origin: http://localhost:3001' http://localhost:9000/dougtv-hls/probe.txt \
  | grep -i access-control-allow-origin
```

Expected: a header is present. If it is not, `MINIO_API_CORS_ALLOW_ORIGIN` did not take — check the MinIO version supports it and pin a newer one.

- [ ] **Step 4: Add MinIO to the cluster**

Create `infra/k8s/base/minio.yaml`:

```yaml
# Development MinIO for the local cluster and CI smoke run.
#
# Single replica, emptyDir storage, credentials in plain text. Same
# posture as the development Postgres beside it: this exists so the
# in-cluster smoke test can exercise the whole delivery path, not to be
# a durable object store.
apiVersion: v1
kind: Secret
metadata:
  name: minio-credentials
  namespace: dougtv
type: Opaque
stringData:
  MINIO_ENDPOINT: minio.dougtv.svc.cluster.local:9000
  MINIO_ACCESS_KEY: dougtv
  MINIO_SECRET_KEY: dougtv-secret
  MINIO_BUCKET: dougtv-hls
---
apiVersion: v1
kind: Service
metadata:
  name: minio
  namespace: dougtv
  labels:
    app.kubernetes.io/name: minio
spec:
  selector:
    app.kubernetes.io/name: minio
  ports:
    - name: s3
      port: 9000
      targetPort: s3
    - name: console
      port: 9001
      targetPort: console
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: minio
  namespace: dougtv
  labels:
    app.kubernetes.io/name: minio
    app.kubernetes.io/part-of: dougtv
spec:
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: minio
  template:
    metadata:
      labels:
        app.kubernetes.io/name: minio
    spec:
      containers:
        - name: minio
          image: minio/minio:RELEASE.2025-04-22T22-12-26Z
          args: ['server', '/data', '--console-address', ':9001']
          ports:
            - name: s3
              containerPort: 9000
            - name: console
              containerPort: 9001
          env:
            - name: MINIO_ROOT_USER
              value: dougtv
            - name: MINIO_ROOT_PASSWORD
              value: dougtv-secret
            - name: MINIO_API_CORS_ALLOW_ORIGIN
              value: '*'
          volumeMounts:
            - name: data
              mountPath: /data
          readinessProbe:
            httpGet:
              path: /minio/health/ready
              port: s3
            initialDelaySeconds: 3
            periodSeconds: 5
          livenessProbe:
            httpGet:
              path: /minio/health/live
              port: s3
            initialDelaySeconds: 10
            periodSeconds: 10
          resources:
            requests:
              cpu: 100m
              memory: 256Mi
            limits:
              memory: 1Gi
      volumes:
        - name: data
          emptyDir: {}
---
# Bucket creation as a Job, for the same reason migrations are a Job:
# it runs once, and its completion is something a rollout can wait on.
apiVersion: batch/v1
kind: Job
metadata:
  name: minio-init
  namespace: dougtv
spec:
  backoffLimit: 5
  template:
    metadata:
      labels:
        app.kubernetes.io/name: minio-init
    spec:
      restartPolicy: Never
      containers:
        - name: mc
          image: minio/mc:RELEASE.2025-04-16T18-13-26Z
          command:
            - /bin/sh
            - -c
            - |
              set -e
              until mc alias set l http://minio.dougtv.svc.cluster.local:9000 dougtv dougtv-secret; do
                echo "waiting for minio"; sleep 2
              done
              mc mb --ignore-existing l/dougtv-hls
              mc anonymous set download l/dougtv-hls
          resources:
            requests:
              cpu: 50m
              memory: 64Mi
            limits:
              memory: 256Mi
```

Add it to `infra/k8s/base/kustomization.yaml`:

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - namespace.yaml
  - postgres.yaml
  - minio.yaml
```

- [ ] **Step 5: Validate the manifests without a cluster**

```bash
kubectl kustomize infra/k8s/base | grep -c 'kind: '
kubectl kustomize infra/k8s/base >/dev/null && echo OK
```

Expected: `OK`. This is a syntax gate, not a deploy — the cluster path is proven by CI (deploy-smoke), per the machine's measured capacity limits.

- [ ] **Step 6: Record the configuration in `.env.example`**

Append to `.env.example`:

```bash
# ---- MinIO (HLS origin) ----
MINIO_ENDPOINT=localhost:9000
MINIO_ACCESS_KEY=dougtv
MINIO_SECRET_KEY=dougtv-secret
MINIO_BUCKET=dougtv-hls
MINIO_USE_SSL=false
# What the browser is told to fetch from. Differs from MINIO_ENDPOINT in
# the cluster, where the service name is not resolvable from a laptop.
MINIO_PUBLIC_BASE_URL=http://localhost:9000
```

- [ ] **Step 7: Commit**

```bash
git add infra/compose infra/k8s .env.example
git commit -m "feat(infra): MinIO for HLS delivery, in Compose and in the cluster"
```

---

# Part B — `transcoder`

Built before `ingest` is rewired, so the sink has something real to talk to when Part C lands.

### Task 3: `packages/go/flv` — tag encoding and sequence headers

**Files:**

- Create: `packages/go/flv/flv.go`
- Create: `packages/go/flv/sequence.go`
- Test: `packages/go/flv/flv_test.go`
- Test: `packages/go/flv/sequence_test.go`
- Modify: `services/edge/ingest/internal/pipeline/pipeline.go` (delegate `IsKeyframe`)

**Interfaces:**

- Consumes: nothing.
- Produces:
  - `flv.TagType` with `TagAudio = 8`, `TagVideo = 9`, `TagScript = 18`
  - `func flv.FileHeader(hasAudio, hasVideo bool) []byte`
  - `func flv.AppendTag(dst []byte, t TagType, timestampMS uint32, body []byte) []byte`
  - `func flv.Tag(t TagType, timestampMS uint32, body []byte) []byte`
  - `func flv.IsKeyframe(videoBody []byte) bool`
  - `func flv.IsAVCSequenceHeader(videoBody []byte) bool`
  - `func flv.IsAACSequenceHeader(audioBody []byte) bool`
  - `type flv.Entry struct { Type TagType; TimestampMS uint32; Body []byte }`
  - `type flv.Cache struct{ ... }` with `Observe(TagType, uint32, []byte)`, `Prelude() []Entry`, `Ready() bool`

**Why this is shared.** `transcoder` rebuilds an FLV byte stream for ffmpeg's `-f flv -i pipe:0`. `ingest` needs the same sequence-header detection so it can replay the headers after a stream reconnect. A decoder that receives video without its `AVCDecoderConfigurationRecord` produces nothing and reports no error — the single most confusing failure in this phase, and the reason the cache exists at all.

- [ ] **Step 1: Write the failing encoder test**

Create `packages/go/flv/flv_test.go`:

```go
package flv_test

import (
	"bytes"
	"testing"

	"github.com/douglasedward/dougtv/packages/go/flv"
)

func TestFileHeaderIsThirteenBytes(t *testing.T) {
	h := flv.FileHeader(true, true)

	// 9-byte header plus PreviousTagSize0. Writing only the 9 makes
	// ffmpeg reject the very first tag, which reads as a codec problem.
	if len(h) != 13 {
		t.Fatalf("header length = %d, want 13", len(h))
	}
	if !bytes.Equal(h[:3], []byte("FLV")) {
		t.Fatalf("signature = %q, want FLV", h[:3])
	}
	if h[3] != 1 {
		t.Fatalf("version = %d, want 1", h[3])
	}
	if h[4] != 0x05 {
		t.Fatalf("flags = %#x, want 0x05 (audio|video)", h[4])
	}
	if got := uint32(h[5])<<24 | uint32(h[6])<<16 | uint32(h[7])<<8 | uint32(h[8]); got != 9 {
		t.Fatalf("data offset = %d, want 9", got)
	}
	if !bytes.Equal(h[9:], []byte{0, 0, 0, 0}) {
		t.Fatalf("PreviousTagSize0 = %v, want four zero bytes", h[9:])
	}
}

func TestFileHeaderFlagsFollowTheStreams(t *testing.T) {
	if got := flv.FileHeader(true, false)[4]; got != 0x04 {
		t.Fatalf("audio-only flags = %#x, want 0x04", got)
	}
	if got := flv.FileHeader(false, true)[4]; got != 0x01 {
		t.Fatalf("video-only flags = %#x, want 0x01", got)
	}
}

func TestTagLayout(t *testing.T) {
	body := []byte{0x17, 0x01, 0xAA}
	tag := flv.Tag(flv.TagVideo, 0x010203, body)

	if len(tag) != 11+len(body)+4 {
		t.Fatalf("tag length = %d, want %d", len(tag), 11+len(body)+4)
	}
	if tag[0] != 9 {
		t.Fatalf("tag type = %d, want 9", tag[0])
	}
	if got := int(tag[1])<<16 | int(tag[2])<<8 | int(tag[3]); got != len(body) {
		t.Fatalf("data size = %d, want %d", got, len(body))
	}
	// Timestamp is the only field in the format that is not big-endian
	// end to end: the low 24 bits come first, the high 8 bits last.
	if tag[4] != 0x01 || tag[5] != 0x02 || tag[6] != 0x03 {
		t.Fatalf("timestamp low bytes = %v, want [1 2 3]", tag[4:7])
	}
	if tag[7] != 0x00 {
		t.Fatalf("timestamp extended byte = %#x, want 0", tag[7])
	}
	if !bytes.Equal(tag[8:11], []byte{0, 0, 0}) {
		t.Fatalf("stream id = %v, want zeros", tag[8:11])
	}
	if !bytes.Equal(tag[11:11+len(body)], body) {
		t.Fatalf("body was not copied through")
	}
	if got := uint32(tag[14])<<24 | uint32(tag[15])<<16 | uint32(tag[16])<<8 | uint32(tag[17]); got != uint32(11+len(body)) {
		t.Fatalf("PreviousTagSize = %d, want %d", got, 11+len(body))
	}
}

func TestTagExtendedTimestamp(t *testing.T) {
	// Above 0xFFFFFF the high byte carries the overflow. A stream that
	// runs longer than 4h39m hits this; getting it wrong makes ffmpeg
	// see time run backwards and drop everything after the wrap.
	tag := flv.Tag(flv.TagAudio, 0x01020304, nil)

	if tag[4] != 0x02 || tag[5] != 0x03 || tag[6] != 0x04 {
		t.Fatalf("timestamp low bytes = %v, want [2 3 4]", tag[4:7])
	}
	if tag[7] != 0x01 {
		t.Fatalf("timestamp extended byte = %#x, want 0x01", tag[7])
	}
}

func TestAppendTagDoesNotAllocateAFreshSlice(t *testing.T) {
	buf := make([]byte, 0, 128)
	buf = flv.AppendTag(buf, flv.TagVideo, 1, []byte{0x17})
	buf = flv.AppendTag(buf, flv.TagAudio, 2, []byte{0xAF})

	if len(buf) != (11+1+4)*2 {
		t.Fatalf("appended length = %d, want %d", len(buf), (11+1+4)*2)
	}
	if buf[0] != 9 || buf[16] != 8 {
		t.Fatalf("tags did not append in order: %v", []byte{buf[0], buf[16]})
	}
}
```

- [ ] **Step 2: Run it and watch it fail**

```bash
go test ./packages/go/flv/... -run TestTag -v
```

Expected: FAIL — no such package.

- [ ] **Step 3: Write the encoder**

Create `packages/go/flv/flv.go`:

```go
// Package flv encodes FLV tags and recognises the sequence headers a
// decoder cannot start without.
//
// Extracted rather than kept private to either service: transcoder
// rebuilds an FLV byte stream for ffmpeg, and ingest needs the same
// sequence-header detection to replay headers after a reconnect. Two
// consumers is the bar envcfg was extracted at.
package flv

// TagType is the FLV tag header's first byte.
type TagType uint8

// FLV tag types. Script data is 18 and carries onMetaData.
const (
	TagAudio  TagType = 8
	TagVideo  TagType = 9
	TagScript TagType = 18
)

// TagHeaderSize is the fixed part of a tag: type, size, timestamp,
// extended timestamp, stream id.
const TagHeaderSize = 11

// FileHeader returns the 9-byte FLV file header followed by
// PreviousTagSize0.
//
// The trailing four zero bytes are not optional. Every tag is followed
// by its own size, and the first tag needs a predecessor to point at;
// omitting them makes ffmpeg reject the stream in a way that reads as a
// codec error rather than a framing one.
func FileHeader(hasAudio, hasVideo bool) []byte {
	var flags byte
	if hasAudio {
		flags |= 0x04
	}
	if hasVideo {
		flags |= 0x01
	}
	return []byte{
		'F', 'L', 'V',
		1,     // version
		flags, // stream flags
		0, 0, 0, 9, // data offset: the header is always 9 bytes
		0, 0, 0, 0, // PreviousTagSize0
	}
}

// Tag encodes one complete tag: header, body, and trailing size.
func Tag(t TagType, timestampMS uint32, body []byte) []byte {
	return AppendTag(make([]byte, 0, TagHeaderSize+len(body)+4), t, timestampMS, body)
}

// AppendTag appends one tag to dst and returns the extended slice, so a
// caller writing many tags can reuse one buffer.
func AppendTag(dst []byte, t TagType, timestampMS uint32, body []byte) []byte {
	size := len(body)
	dst = append(dst,
		byte(t),
		byte(size>>16), byte(size>>8), byte(size),
		// Timestamp is stored low-24-bits-first with the high byte
		// last. It is the one field in the format that is not
		// straightforwardly big-endian.
		byte(timestampMS>>16), byte(timestampMS>>8), byte(timestampMS), byte(timestampMS>>24),
		0, 0, 0, // stream id, always zero
	)
	dst = append(dst, body...)

	total := uint32(TagHeaderSize + size)
	return append(dst, byte(total>>24), byte(total>>16), byte(total>>8), byte(total))
}
```

- [ ] **Step 4: Run the encoder tests**

```bash
go test ./packages/go/flv/... -v
```

Expected: PASS.

- [ ] **Step 5: Write the failing sequence-header test**

Create `packages/go/flv/sequence_test.go`:

```go
package flv_test

import (
	"testing"

	"github.com/douglasedward/dougtv/packages/go/flv"
)

func TestDetection(t *testing.T) {
	tests := []struct {
		name              string
		body              []byte
		keyframe          bool
		avcSequenceHeader bool
	}{
		// High nibble 1 is "key frame", low nibble 7 is AVC.
		{"avc keyframe nalu", []byte{0x17, 0x01, 0, 0, 0}, true, false},
		{"avc sequence header", []byte{0x17, 0x00, 0, 0, 0}, true, true},
		{"avc inter frame", []byte{0x27, 0x01, 0, 0, 0}, false, false},
		// A non-AVC codec has no sequence header, whatever byte 1 says.
		{"sorenson keyframe", []byte{0x12, 0x00}, true, false},
		{"empty", nil, false, false},
		{"one byte", []byte{0x17}, true, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := flv.IsKeyframe(tc.body); got != tc.keyframe {
				t.Errorf("IsKeyframe = %v, want %v", got, tc.keyframe)
			}
			if got := flv.IsAVCSequenceHeader(tc.body); got != tc.avcSequenceHeader {
				t.Errorf("IsAVCSequenceHeader = %v, want %v", got, tc.avcSequenceHeader)
			}
		})
	}
}

func TestIsAACSequenceHeader(t *testing.T) {
	// High nibble 10 is AAC; byte 1 == 0 marks the config record.
	if !flv.IsAACSequenceHeader([]byte{0xAF, 0x00, 0x12, 0x10}) {
		t.Error("AAC sequence header was not recognised")
	}
	if flv.IsAACSequenceHeader([]byte{0xAF, 0x01, 0x21}) {
		t.Error("an AAC raw frame was mistaken for a sequence header")
	}
	// MP3 is soundFormat 2 and has no sequence header.
	if flv.IsAACSequenceHeader([]byte{0x2F, 0x00}) {
		t.Error("a non-AAC tag was mistaken for a sequence header")
	}
}

func TestCacheReplaysInDecoderOrder(t *testing.T) {
	var c flv.Cache

	c.Observe(flv.TagScript, 0, []byte("onMetaData"))
	c.Observe(flv.TagAudio, 5, []byte{0xAF, 0x00, 0x12, 0x10})
	c.Observe(flv.TagVideo, 4, []byte{0x17, 0x00, 0, 0, 0})
	// Media frames must not be cached — only the headers.
	c.Observe(flv.TagVideo, 40, []byte{0x27, 0x01, 0, 0, 0})

	prelude := c.Prelude()
	if len(prelude) != 3 {
		t.Fatalf("prelude has %d entries, want 3", len(prelude))
	}
	// Metadata first, then the video config, then the audio config: a
	// decoder that sees audio config before it knows the stream shape
	// is tolerated, but the reverse order is what every muxer emits.
	if prelude[0].Type != flv.TagScript || prelude[1].Type != flv.TagVideo || prelude[2].Type != flv.TagAudio {
		t.Fatalf("prelude order = %v/%v/%v", prelude[0].Type, prelude[1].Type, prelude[2].Type)
	}
	if !c.Ready() {
		t.Error("Ready() is false after a video sequence header was seen")
	}
}

func TestCacheCopiesBodies(t *testing.T) {
	var c flv.Cache

	body := []byte{0x17, 0x00, 0xAA}
	c.Observe(flv.TagVideo, 0, body)
	// The RTMP reader is free to reuse its buffer; a cache that aliased
	// it would replay whatever the next message happened to contain.
	body[2] = 0xBB

	if got := c.Prelude()[0].Body[2]; got != 0xAA {
		t.Fatalf("cached body byte = %#x, want 0xAA — the cache aliased the caller's slice", got)
	}
}

func TestCacheIsEmptyBeforeAnyHeader(t *testing.T) {
	var c flv.Cache
	if c.Ready() {
		t.Error("Ready() is true with no video sequence header")
	}
	if len(c.Prelude()) != 0 {
		t.Error("Prelude() is non-empty on a fresh cache")
	}
}
```

- [ ] **Step 6: Run it and watch it fail**

```bash
go test ./packages/go/flv/... -run 'TestDetection|TestCache' -v
```

Expected: FAIL — undefined identifiers.

- [ ] **Step 7: Write the sequence-header code**

Create `packages/go/flv/sequence.go`:

```go
package flv

import "sync"

// codecAVC and formatAAC are the only codecs this project transcodes.
// Anything else is passed through untouched and left to ffmpeg.
const (
	codecAVC   = 7
	formatAAC  = 10
	frameTypeK = 1
)

// IsKeyframe reports whether a video tag body is a keyframe. The high
// nibble of the first byte is the frame type; 1 is "key frame".
func IsKeyframe(videoBody []byte) bool {
	return len(videoBody) > 0 && videoBody[0]>>4 == frameTypeK
}

// IsAVCSequenceHeader reports whether a video tag body carries the
// AVCDecoderConfigurationRecord — the SPS/PPS a decoder cannot start
// without.
func IsAVCSequenceHeader(videoBody []byte) bool {
	return len(videoBody) >= 2 && videoBody[0]&0x0F == codecAVC && videoBody[1] == 0
}

// IsAACSequenceHeader reports whether an audio tag body carries the
// AudioSpecificConfig.
func IsAACSequenceHeader(audioBody []byte) bool {
	return len(audioBody) >= 2 && audioBody[0]>>4 == formatAAC && audioBody[1] == 0
}

// Entry is one cached tag.
type Entry struct {
	Type        TagType
	TimestampMS uint32
	Body        []byte
}

// Cache remembers the three tags a decoder needs before it can decode
// anything: onMetaData, the AVC config record, and the AAC config.
//
// It exists because both restart paths in this phase produce a decoder
// that has missed the start of the stream — ffmpeg being restarted by
// its supervisor, and the media RPC being re-established after a break.
// Neither peer will ask for the headers again; the publisher sent them
// once, minutes ago.
//
// The zero value is ready to use.
type Cache struct {
	mu       sync.Mutex
	metadata *Entry
	video    *Entry
	audio    *Entry
}

// Observe records a tag if it is one of the headers, and ignores it
// otherwise. Bodies are copied: the caller's buffer may be reused.
func (c *Cache) Observe(t TagType, timestampMS uint32, body []byte) {
	var slot **Entry
	switch {
	case t == TagScript:
		slot = &c.metadata
	case t == TagVideo && IsAVCSequenceHeader(body):
		slot = &c.video
	case t == TagAudio && IsAACSequenceHeader(body):
		slot = &c.audio
	default:
		return
	}

	stored := &Entry{Type: t, TimestampMS: timestampMS, Body: append([]byte(nil), body...)}

	c.mu.Lock()
	defer c.mu.Unlock()
	*slot = stored
}

// Prelude returns the cached headers in the order a decoder expects
// them. Absent headers are simply missing from the slice.
func (c *Cache) Prelude() []Entry {
	c.mu.Lock()
	defer c.mu.Unlock()

	out := make([]Entry, 0, 3)
	for _, e := range []*Entry{c.metadata, c.video, c.audio} {
		if e != nil {
			out = append(out, *e)
		}
	}
	return out
}

// Ready reports whether the video configuration has been seen. A
// restarted decoder fed video without it produces no output and no
// error, so callers use this to decide whether a replay is worth
// anything.
func (c *Cache) Ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.video != nil
}
```

- [ ] **Step 8: Run the whole package**

```bash
go test ./packages/go/flv/... -race -count=1 -v
```

Expected: PASS.

- [ ] **Step 9: Point `ingest` at the shared implementation**

In `services/edge/ingest/internal/pipeline/pipeline.go`, replace the local `IsKeyframe` with a delegation, and add the import:

```go
// IsKeyframe reports whether an FLV video tag body is a keyframe.
//
// Delegates to packages/go/flv, which is now the single definition —
// transcoder needs the same predicate and two copies of a bit-twiddle
// is one too many.
func IsKeyframe(flvVideoPayload []byte) bool {
	return flv.IsKeyframe(flvVideoPayload)
}
```

with `"github.com/douglasedward/dougtv/packages/go/flv"` in the import block.

- [ ] **Step 10: Confirm nothing regressed**

```bash
go test ./services/edge/ingest/... ./packages/go/... -race -count=1
```

Expected: PASS. The existing pipeline tests exercise `IsKeyframe` through `Submit`, so they are the regression check.

- [ ] **Step 11: Commit**

```bash
git add packages/go/flv services/edge/ingest/internal/pipeline/pipeline.go
git commit -m "feat(flv): shared tag encoding and sequence-header cache"
```

---

### Task 4: `transcoder` skeleton on the shared template

**Files:**

- Create: `services/media/transcoder/internal/config/config.go`
- Test: `services/media/transcoder/internal/config/config_test.go`
- Create: `services/media/transcoder/internal/metrics/metrics.go`
- Create: `services/media/transcoder/cmd/transcoder/main.go`

**Interfaces:**

- Consumes: `packages/go/{telemetry,health,shutdown,envcfg}`.
- Produces:
  - `config.Config` with `HTTPPort, GRPCPort int`, `ShutdownTimeout, DrainDelay, ReadTimeout, WriteTimeout time.Duration`, `FFmpegBin, WorkDir string`, `SegmentDuration time.Duration`, `HLSListSize int`, `StallTimeout, RestartBackoff time.Duration`, `MaxRestarts int`, `UploadPollInterval, UploadTimeout time.Duration`, `MinIO store.Config`-shaped fields (`MinIOEndpoint, MinIOAccessKey, MinIOSecretKey, MinIOBucket string`, `MinIOUseSSL bool`, `PublicBaseURL string`)
  - `func config.Load() (Config, error)`
  - `metrics.Init() error` plus `SessionsActive, FramesReceived, EncoderRestarts, SegmentUploadDuration, SegmentUploadFailures, EncoderStalls`
  - a `transcoder` binary serving `/healthz`, `/readyz` and a gRPC port

**The gRPC service is registered in Task 10.** This task ends with a process that starts, answers health probes, drains on SIGTERM, and serves an empty gRPC server — the same shape `ingest` had after its own scaffold task.

- [ ] **Step 1: Write the failing config test**

Create `services/media/transcoder/internal/config/config_test.go`:

```go
package config_test

import (
	"testing"
	"time"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/config"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("MINIO_ACCESS_KEY", "k")
	t.Setenv("MINIO_SECRET_KEY", "s")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.HTTPPort != 8080 {
		t.Errorf("HTTPPort = %d, want 8080", cfg.HTTPPort)
	}
	if cfg.GRPCPort != 50052 {
		t.Errorf("GRPCPort = %d, want 50052 — 50051 is control's", cfg.GRPCPort)
	}
	if cfg.SegmentDuration != 2*time.Second {
		t.Errorf("SegmentDuration = %s, want 2s", cfg.SegmentDuration)
	}
	if cfg.HLSListSize != 3 {
		t.Errorf("HLSListSize = %d, want 3", cfg.HLSListSize)
	}
	if cfg.StallTimeout != 6*time.Second {
		t.Errorf("StallTimeout = %s, want 6s (three segment durations)", cfg.StallTimeout)
	}
}

func TestMinIOCredentialsAreRequired(t *testing.T) {
	// transcoder is the only writer to MinIO. Booting without
	// credentials and discovering it on the first segment turns a
	// configuration error into a mid-broadcast one.
	t.Setenv("MINIO_ACCESS_KEY", "")
	t.Setenv("MINIO_SECRET_KEY", "s")

	if _, err := config.Load(); err == nil {
		t.Fatal("Load() accepted an empty MINIO_ACCESS_KEY")
	}
}

func TestStallTimeoutMustExceedSegmentDuration(t *testing.T) {
	t.Setenv("MINIO_ACCESS_KEY", "k")
	t.Setenv("MINIO_SECRET_KEY", "s")
	t.Setenv("SEGMENT_DURATION", "4s")
	t.Setenv("ENCODER_STALL_TIMEOUT", "3s")

	// A watchdog that fires faster than a segment can be produced
	// restarts a perfectly healthy encoder, forever.
	if _, err := config.Load(); err == nil {
		t.Fatal("Load() accepted a stall timeout below the segment duration")
	}
}

func TestDrainDelayMustBeBelowShutdownTimeout(t *testing.T) {
	t.Setenv("MINIO_ACCESS_KEY", "k")
	t.Setenv("MINIO_SECRET_KEY", "s")
	t.Setenv("DRAIN_DELAY", "30s")
	t.Setenv("SHUTDOWN_TIMEOUT", "10s")

	if _, err := config.Load(); err == nil {
		t.Fatal("Load() accepted DRAIN_DELAY >= SHUTDOWN_TIMEOUT")
	}
}

func TestPortsMustDiffer(t *testing.T) {
	t.Setenv("MINIO_ACCESS_KEY", "k")
	t.Setenv("MINIO_SECRET_KEY", "s")
	t.Setenv("PORT", "9090")
	t.Setenv("GRPC_PORT", "9090")

	if _, err := config.Load(); err == nil {
		t.Fatal("Load() accepted PORT == GRPC_PORT")
	}
}
```

- [ ] **Step 2: Run it and watch it fail**

```bash
go test ./services/media/transcoder/... -run TestLoad -v
```

Expected: FAIL — no such package.

- [ ] **Step 3: Write the config**

Create `services/media/transcoder/internal/config/config.go`:

```go
// Package config parses transcoder configuration from the environment.
// It performs no I/O so it is fully testable.
package config

import (
	"fmt"
	"time"

	"github.com/douglasedward/dougtv/packages/go/envcfg"
)

// Config holds transcoder's runtime settings.
type Config struct {
	// HTTPPort serves health only. Media arrives over gRPC.
	HTTPPort int
	GRPCPort int

	ShutdownTimeout time.Duration
	DrainDelay      time.Duration
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration

	// FFmpegBin is looked up on PATH unless it is an absolute path.
	FFmpegBin string

	// WorkDir holds one temp directory per session. It must be
	// writable, which with readOnlyRootFilesystem means an emptyDir.
	WorkDir string

	SegmentDuration time.Duration

	// HLSListSize is how many segments a media playlist advertises.
	// Three two-second segments is what puts glass-to-glass in the
	// 6-10s range the spec budgeted for.
	HLSListSize int

	// StallTimeout is how long the supervisor waits for a new segment
	// before concluding ffmpeg has wedged. ffmpeg's dangerous failure
	// is not crashing — it is holding the pipe open and producing
	// nothing — so the watchdog measures output, never liveness.
	StallTimeout time.Duration

	// MaxRestarts bounds the restart budget for one session. Beyond it
	// the session ends rather than flapping.
	MaxRestarts    int
	RestartBackoff time.Duration

	// UploadPollInterval is how often the publisher scans for new
	// output. Its cost lands directly in the latency breakdown, which
	// is why it is configuration rather than a constant.
	UploadPollInterval time.Duration
	UploadTimeout      time.Duration

	MinIOEndpoint  string
	MinIOAccessKey string
	MinIOSecretKey string
	MinIOBucket    string
	MinIOUseSSL    bool

	// PublicBaseURL is what the player is told to fetch from. It
	// differs from MinIOEndpoint in the cluster, where the service DNS
	// name does not resolve from a laptop.
	PublicBaseURL string
}

// Load reads configuration from the environment, applying defaults and
// validating every value.
func Load() (Config, error) {
	httpPort, err := envcfg.IntOr("PORT", 8080)
	if err != nil {
		return Config{}, err
	}
	grpcPort, err := envcfg.IntOr("GRPC_PORT", 50052)
	if err != nil {
		return Config{}, err
	}
	for name, p := range map[string]int{"PORT": httpPort, "GRPC_PORT": grpcPort} {
		if p < 1 || p > 65535 {
			return Config{}, fmt.Errorf("config: %s must be in [1,65535], got %d", name, p)
		}
	}
	if httpPort == grpcPort {
		return Config{}, fmt.Errorf("config: PORT and GRPC_PORT must differ, both are %d", httpPort)
	}

	shutdownTimeout, err := envcfg.DurationOr("SHUTDOWN_TIMEOUT", 60*time.Second)
	if err != nil {
		return Config{}, err
	}
	drainDelay, err := envcfg.DurationOr("DRAIN_DELAY", 5*time.Second)
	if err != nil {
		return Config{}, err
	}
	if drainDelay < 0 {
		return Config{}, fmt.Errorf("config: DRAIN_DELAY must not be negative, got %s", drainDelay)
	}
	if drainDelay >= shutdownTimeout {
		return Config{}, fmt.Errorf(
			"config: DRAIN_DELAY (%s) must be below SHUTDOWN_TIMEOUT (%s), or the listeners never close before the deadline",
			drainDelay, shutdownTimeout)
	}

	readTimeout, err := envcfg.DurationOr("READ_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}
	writeTimeout, err := envcfg.DurationOr("WRITE_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}

	segmentDuration, err := envcfg.DurationOr("SEGMENT_DURATION", 2*time.Second)
	if err != nil {
		return Config{}, err
	}
	if segmentDuration <= 0 {
		return Config{}, fmt.Errorf("config: SEGMENT_DURATION must be positive, got %s", segmentDuration)
	}

	listSize, err := envcfg.IntOr("HLS_LIST_SIZE", 3)
	if err != nil {
		return Config{}, err
	}
	if listSize < 1 {
		return Config{}, fmt.Errorf("config: HLS_LIST_SIZE must be at least 1, got %d", listSize)
	}

	stallTimeout, err := envcfg.DurationOr("ENCODER_STALL_TIMEOUT", 3*segmentDuration)
	if err != nil {
		return Config{}, err
	}
	if stallTimeout <= segmentDuration {
		return Config{}, fmt.Errorf(
			"config: ENCODER_STALL_TIMEOUT (%s) must exceed SEGMENT_DURATION (%s), or the watchdog restarts a healthy encoder",
			stallTimeout, segmentDuration)
	}

	maxRestarts, err := envcfg.IntOr("ENCODER_MAX_RESTARTS", 3)
	if err != nil {
		return Config{}, err
	}
	if maxRestarts < 0 {
		return Config{}, fmt.Errorf("config: ENCODER_MAX_RESTARTS must not be negative, got %d", maxRestarts)
	}
	restartBackoff, err := envcfg.DurationOr("ENCODER_RESTART_BACKOFF", 2*time.Second)
	if err != nil {
		return Config{}, err
	}

	pollInterval, err := envcfg.DurationOr("UPLOAD_POLL_INTERVAL", 200*time.Millisecond)
	if err != nil {
		return Config{}, err
	}
	if pollInterval <= 0 {
		return Config{}, fmt.Errorf("config: UPLOAD_POLL_INTERVAL must be positive, got %s", pollInterval)
	}
	uploadTimeout, err := envcfg.DurationOr("UPLOAD_TIMEOUT", 5*time.Second)
	if err != nil {
		return Config{}, err
	}

	accessKey := envcfg.StringOr("MINIO_ACCESS_KEY", "")
	secretKey := envcfg.StringOr("MINIO_SECRET_KEY", "")
	if accessKey == "" || secretKey == "" {
		return Config{}, fmt.Errorf("config: MINIO_ACCESS_KEY and MINIO_SECRET_KEY are required — transcoder is the only writer to the bucket")
	}

	endpoint := envcfg.StringOr("MINIO_ENDPOINT", "localhost:9000")

	return Config{
		HTTPPort:           httpPort,
		GRPCPort:           grpcPort,
		ShutdownTimeout:    shutdownTimeout,
		DrainDelay:         drainDelay,
		ReadTimeout:        readTimeout,
		WriteTimeout:       writeTimeout,
		FFmpegBin:          envcfg.StringOr("FFMPEG_BIN", "ffmpeg"),
		WorkDir:            envcfg.StringOr("WORK_DIR", "/tmp/transcode"),
		SegmentDuration:    segmentDuration,
		HLSListSize:        listSize,
		StallTimeout:       stallTimeout,
		MaxRestarts:        maxRestarts,
		RestartBackoff:     restartBackoff,
		UploadPollInterval: pollInterval,
		UploadTimeout:      uploadTimeout,
		MinIOEndpoint:      endpoint,
		MinIOAccessKey:     accessKey,
		MinIOSecretKey:     secretKey,
		MinIOBucket:        envcfg.StringOr("MINIO_BUCKET", "dougtv-hls"),
		MinIOUseSSL:        envcfg.StringOr("MINIO_USE_SSL", "false") == "true",
		PublicBaseURL:      envcfg.StringOr("MINIO_PUBLIC_BASE_URL", "http://"+endpoint),
	}, nil
}
```

- [ ] **Step 4: Run the config tests**

```bash
go test ./services/media/transcoder/internal/config/... -v
```

Expected: PASS.

- [ ] **Step 5: Write the metrics**

Create `services/media/transcoder/internal/metrics/metrics.go`:

```go
// Package metrics owns transcoder's OpenTelemetry instruments.
//
// Instrument names carry no _total suffix: the Prometheus exporter in
// the collector appends it to counters.
package metrics

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var (
	// SessionsActive is the number of streams being transcoded.
	SessionsActive metric.Int64UpDownCounter

	// FramesReceived counts frames arriving over the media RPC.
	FramesReceived metric.Int64Counter

	// EncoderRestarts counts supervisor restarts, by cause. Non-zero
	// means some viewer saw an EXT-X-DISCONTINUITY.
	EncoderRestarts metric.Int64Counter

	// SegmentUploadDuration measures the MinIO PUT. If this dominates
	// the latency breakdown, an origin service becomes justifiable —
	// with a measurement behind it, which is the point.
	SegmentUploadDuration metric.Float64Histogram

	// SegmentUploadFailures counts PUTs that did not land.
	SegmentUploadFailures metric.Int64Counter
)

// Restart causes. Kept as constants so the label set stays bounded.
const (
	CauseStalled = "stalled"
	CauseExited  = "exited"
)

// Init creates every instrument. Call once, after telemetry.Init.
func Init() error {
	meter := otel.Meter("transcoder")

	var err error
	if SessionsActive, err = meter.Int64UpDownCounter(
		"transcoder_sessions_active",
		metric.WithDescription("Streams currently being transcoded"),
	); err != nil {
		return err
	}
	if FramesReceived, err = meter.Int64Counter(
		"transcoder_frames_received",
		metric.WithDescription("Frames received over the media RPC"),
	); err != nil {
		return err
	}
	if EncoderRestarts, err = meter.Int64Counter(
		"encoder_restarts",
		metric.WithDescription("ffmpeg restarts, by cause"),
	); err != nil {
		return err
	}
	if SegmentUploadDuration, err = meter.Float64Histogram(
		"segment_upload_duration_seconds",
		metric.WithDescription("Duration of a segment or playlist PUT to MinIO"),
		metric.WithUnit("s"),
	); err != nil {
		return err
	}
	if SegmentUploadFailures, err = meter.Int64Counter(
		"segment_upload_failures",
		metric.WithDescription("Uploads that did not land"),
	); err != nil {
		return err
	}
	return nil
}

// RecordRestart is a convenience wrapper so callers do not each build
// the attribute set. Safe before Init, which tests rely on.
func RecordRestart(ctx context.Context, cause string) {
	if EncoderRestarts == nil {
		return
	}
	EncoderRestarts.Add(ctx, 1, metric.WithAttributes(attribute.String("cause", cause)))
}
```

- [ ] **Step 6: Write `main.go`**

Create `services/media/transcoder/cmd/transcoder/main.go`. The ordering in `run()` is the Phase 0 sequence, unchanged; the gRPC service registration is filled in by Task 10.

```go
// Command transcoder receives one publisher's frames over gRPC, runs
// them through an ffmpeg ladder, and publishes HLS to MinIO.
//
// The ordering in run() is load-bearing and matches ingest: telemetry
// first so later failures are traced, listeners registered last so they
// drain first.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"

	"github.com/douglasedward/dougtv/packages/go/health"
	"github.com/douglasedward/dougtv/packages/go/shutdown"
	"github.com/douglasedward/dougtv/packages/go/telemetry"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/config"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/metrics"
)

const serviceName = "transcoder"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	if err := run(); err != nil {
		logger.Error("fatal", "error", err)
		os.Exit(1)
	}
	logger.Info("stopped cleanly")
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := shutdown.WaitForSignal(context.Background())
	defer stop()

	teardown := shutdown.New(cfg.ShutdownTimeout - cfg.DrainDelay)

	// 1. Telemetry first — everything after this is observable.
	telemetryShutdown, err := telemetry.Init(ctx, telemetry.FromEnv(serviceName))
	if err != nil {
		return err
	}
	// Non-critical: a service that flushed every segment correctly must
	// not exit non-zero because its traces had nowhere to go.
	teardown.AddNonCritical("telemetry", telemetryShutdown)

	if err := metrics.Init(); err != nil {
		return err
	}

	// 2. The work directory must exist and be writable before any
	//    session tries to create a subdirectory in it. With
	//    readOnlyRootFilesystem this is an emptyDir mount.
	if err := os.MkdirAll(cfg.WorkDir, 0o755); err != nil {
		return fmt.Errorf("work dir %q: %w", cfg.WorkDir, err)
	}

	// 3. Health registry. Readiness deliberately does not check MinIO:
	//    a blip there must not pull every transcoder pod out of
	//    rotation while it is mid-encode. Upload failures surface as
	//    metrics and as a failed session, not as unreadiness.
	reg := health.New()

	// 4. gRPC server, registered before HTTP so it drains after it.
	grpcSrv := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()))
	// Task 10 registers MediaService here.

	grpcLn, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.GRPCPort))
	if err != nil {
		return fmt.Errorf("listen grpc: %w", err)
	}
	teardown.Add("grpc-server", func(ctx context.Context) error {
		// GracefulStop waits for in-flight streams, which for this
		// service means live broadcasts. Bound it: the deadline is
		// what turns "wait for everyone" into "wait until the pod's
		// grace period is nearly up, then cut".
		done := make(chan struct{})
		go func() {
			grpcSrv.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			grpcSrv.Stop()
			return ctx.Err()
		}
	})

	// 5. HTTP server, registered last so it drains first.
	mux := http.NewServeMux()
	mux.Handle("GET /healthz", health.LivenessHandler())
	mux.Handle("GET /readyz", reg.ReadinessHandler())

	srv := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.HTTPPort),
		Handler:      mux,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}
	teardown.Add("http-server", func(ctx context.Context) error {
		return srv.Shutdown(ctx)
	})

	errCh := make(chan error, 2) // buffered: neither goroutine may block on exit
	go func() {
		slog.Info("listening", "addr", srv.Addr, "protocol", "http", "service", serviceName)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		slog.Info("listening", "addr", grpcLn.Addr().String(), "protocol", "grpc", "service", serviceName)
		if err := grpcSrv.Serve(grpcLn); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		slog.Info("shutdown signal received, draining",
			"timeout", cfg.ShutdownTimeout.String(),
			"drain_delay", cfg.DrainDelay.String())
	}

	reg.BeginDraining()
	slog.Info("readiness failing, waiting for endpoint removal to propagate",
		"drain_delay", cfg.DrainDelay.String())

	timer := time.NewTimer(cfg.DrainDelay)
	defer timer.Stop()
	<-timer.C

	return teardown.Execute(context.Background())
}
```

- [ ] **Step 7: Run it and prove the shape**

```bash
go build ./services/media/transcoder/...
MINIO_ACCESS_KEY=dougtv MINIO_SECRET_KEY=dougtv-secret WORK_DIR=/tmp/transcode-dev \
  go run ./services/media/transcoder/cmd/transcoder &
sleep 2
curl -fsS localhost:8080/healthz; echo
curl -fsS localhost:8080/readyz; echo
kill %1
```

Expected: `{"status":"ok"}` twice, then `stopped cleanly` after roughly `DRAIN_DELAY`.

- [ ] **Step 8: Commit**

```bash
git add services/media/transcoder
git commit -m "feat(transcoder): service skeleton on the shared telemetry, health and shutdown template"
```

---

### Task 5: The ladder, as ffmpeg arguments

**Files:**

- Create: `services/media/transcoder/internal/encoder/args.go`
- Test: `services/media/transcoder/internal/encoder/args_test.go`

**Interfaces:**

- Consumes: nothing.
- Produces:
  - `type encoder.Rendition struct { Name string; Width, Height int; VideoBitrate, MaxRate, BufSize, AudioBitrate string }`
  - `func encoder.DefaultLadder() []Rendition`
  - `type encoder.Options struct { Ladder []Rendition; SegmentDuration time.Duration; ListSize int; OutDir string; StartNumber int; Resuming bool; Preset string }`
  - `func encoder.Args(o Options) []string`
  - `func encoder.RenditionNames(l []Rendition) []string`

**One process, not three.** Spec §3.1: decode once, `split` into three, scale and encode each. Three processes would decode the same input three times, which on a laptop with three x264 encoders already running is the difference between working and not.

**Two flags carry correctness, not taste.** `-force_key_frames expr:gte(t,n_forced*2)` pins keyframes to the segment boundary regardless of the publisher's framerate, which is what makes the variants switchable without artefacts — `-g 60` only does that if the input really is 30fps. `+temp_file` makes ffmpeg write `name.tmp` and rename on completion, which is what lets the publisher in Task 8 tell a finished segment from one still being written without guessing.

- [ ] **Step 1: Write the failing test**

Create `services/media/transcoder/internal/encoder/args_test.go`:

```go
package encoder_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/encoder"
)

// argValue returns the argument following flag, which is how every
// ffmpeg option is shaped.
func argValue(t *testing.T, args []string, flag string) string {
	t.Helper()
	i := slices.Index(args, flag)
	if i < 0 || i == len(args)-1 {
		t.Fatalf("%s not present in %v", flag, args)
	}
	return args[i+1]
}

func baseOptions() encoder.Options {
	return encoder.Options{
		Ladder:          encoder.DefaultLadder(),
		SegmentDuration: 2 * time.Second,
		ListSize:        3,
		OutDir:          "/tmp/session-1",
	}
}

func TestDefaultLadderMatchesTheSpec(t *testing.T) {
	l := encoder.DefaultLadder()
	if len(l) != 3 {
		t.Fatalf("ladder has %d rungs, want 3", len(l))
	}
	want := []struct {
		name   string
		w, h   int
		vRate  string
		aRate  string
	}{
		{"1080p", 1920, 1080, "4500k", "128k"},
		{"720p", 1280, 720, "2500k", "128k"},
		{"480p", 854, 480, "1000k", "96k"},
	}
	for i, w := range want {
		got := l[i]
		if got.Name != w.name || got.Width != w.w || got.Height != w.h ||
			got.VideoBitrate != w.vRate || got.AudioBitrate != w.aRate {
			t.Errorf("rung %d = %+v, want %v", i, got, w)
		}
	}
}

func TestArgsReadFromStdinAsFLV(t *testing.T) {
	args := encoder.Args(baseOptions())

	if got := argValue(t, args, "-i"); got != "pipe:0" {
		t.Errorf("input = %q, want pipe:0", got)
	}
	// -f before -i is the *input* format. ingest sends FLV tags, so
	// ffmpeg must be told that rather than left to probe a stream that
	// has not arrived yet.
	if i := slices.Index(args, "-i"); i < 2 || args[i-2] != "-f" || args[i-1] != "flv" {
		t.Errorf("input format is not -f flv immediately before -i: %v", args)
	}
	if !slices.Contains(args, "-nostdin") {
		t.Error("-nostdin missing: ffmpeg would try to read the terminal and consume the media pipe's bytes as commands")
	}
}

func TestArgsDecodeOnceAndSplitPerRung(t *testing.T) {
	args := encoder.Args(baseOptions())
	filter := argValue(t, args, "-filter_complex")

	if !strings.Contains(filter, "split=3") {
		t.Errorf("filter does not split once into three: %q", filter)
	}
	for _, want := range []string{"scale=w=1920:h=1080", "scale=w=1280:h=720", "scale=w=854:h=480"} {
		if !strings.Contains(filter, want) {
			t.Errorf("filter is missing %q: %q", want, filter)
		}
	}
	if strings.Count(args[slices.Index(args, "-i")+1], "pipe") != 1 {
		t.Error("more than one input — the ladder must decode once")
	}
}

func TestArgsPinKeyframesToTheSegmentBoundary(t *testing.T) {
	args := encoder.Args(baseOptions())

	// Not -g: the publisher's framerate is not ours to assume, and a
	// GOP that does not line up with the segment makes variants
	// unswitchable without artefacts.
	if got := argValue(t, args, "-force_key_frames"); got != "expr:gte(t,n_forced*2)" {
		t.Errorf("force_key_frames = %q, want expr:gte(t,n_forced*2)", got)
	}
	if got := argValue(t, args, "-hls_time"); got != "2" {
		t.Errorf("hls_time = %q, want 2", got)
	}
}

func TestArgsProduceOneMasterAndThreeVariants(t *testing.T) {
	args := encoder.Args(baseOptions())

	if got := argValue(t, args, "-master_pl_name"); got != "master.m3u8" {
		t.Errorf("master playlist = %q, want master.m3u8", got)
	}
	if got := argValue(t, args, "-var_stream_map"); got != "v:0,a:0,name:1080p v:1,a:1,name:720p v:2,a:2,name:480p" {
		t.Errorf("var_stream_map = %q", got)
	}
	if got := argValue(t, args, "-hls_segment_filename"); got != "/tmp/session-1/%v/seg_%05d.ts" {
		t.Errorf("segment filename = %q", got)
	}
	if last := args[len(args)-1]; last != "/tmp/session-1/%v/index.m3u8" {
		t.Errorf("output = %q, want the media playlist pattern last", last)
	}
}

func TestArgsWriteSegmentsAtomically(t *testing.T) {
	flags := argValue(t, encoder.Args(baseOptions()), "-hls_flags")

	// Without temp_file the publisher cannot distinguish a finished
	// segment from one ffmpeg is still writing, and uploads a truncated
	// file that the player fails to decode.
	if !strings.Contains(flags, "temp_file") {
		t.Errorf("hls_flags = %q, missing temp_file", flags)
	}
	if !strings.Contains(flags, "program_date_time") {
		t.Errorf("hls_flags = %q, missing program_date_time — the latency series is computed from it", flags)
	}
	if !strings.Contains(flags, "omit_endlist") {
		t.Errorf("hls_flags = %q, missing omit_endlist — a live playlist must not claim to be complete", flags)
	}
}

func TestResumingAppendsAndMarksDiscontinuity(t *testing.T) {
	o := baseOptions()
	o.Resuming = true
	o.StartNumber = 42
	args := encoder.Args(o)

	flags := argValue(t, args, "-hls_flags")
	if !strings.Contains(flags, "append_list") {
		t.Errorf("hls_flags = %q, missing append_list — a restart would truncate the playlist a player is mid-way through", flags)
	}
	if !strings.Contains(flags, "discont_start") {
		t.Errorf("hls_flags = %q, missing discont_start — the timeline break must be announced or the player stalls on it", flags)
	}
	if got := argValue(t, args, "-start_number"); got != "42" {
		t.Errorf("start_number = %q, want 42 — reusing numbers overwrites segments a player may still fetch", got)
	}
}

func TestFirstRunDoesNotAppend(t *testing.T) {
	flags := argValue(t, encoder.Args(baseOptions()), "-hls_flags")
	if strings.Contains(flags, "append_list") || strings.Contains(flags, "discont_start") {
		t.Errorf("hls_flags = %q: a first run must not append to, or announce a discontinuity in, a playlist that does not exist", flags)
	}
}

func TestRenditionNames(t *testing.T) {
	got := encoder.RenditionNames(encoder.DefaultLadder())
	want := []string{"1080p", "720p", "480p"}
	if !slices.Equal(got, want) {
		t.Errorf("RenditionNames = %v, want %v", got, want)
	}
}
```

- [ ] **Step 2: Run it and watch it fail**

```bash
go test ./services/media/transcoder/internal/encoder/... -v
```

Expected: FAIL — no such package.

- [ ] **Step 3: Write the argument builder**

Create `services/media/transcoder/internal/encoder/args.go`:

```go
// Package encoder builds and supervises the ffmpeg ladder.
package encoder

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Rendition is one rung of the ladder.
type Rendition struct {
	Name         string
	Width        int
	Height       int
	VideoBitrate string
	MaxRate      string
	BufSize      string
	AudioBitrate string
}

// DefaultLadder is spec §3.1: three H.264 renditions, AAC audio.
//
// maxrate is 10% above the target and bufsize is twice it, which is the
// usual VBV shape for live: enough slack for a complex scene without
// letting a burst overrun the segment budget.
func DefaultLadder() []Rendition {
	return []Rendition{
		{Name: "1080p", Width: 1920, Height: 1080, VideoBitrate: "4500k", MaxRate: "4950k", BufSize: "9000k", AudioBitrate: "128k"},
		{Name: "720p", Width: 1280, Height: 720, VideoBitrate: "2500k", MaxRate: "2750k", BufSize: "5000k", AudioBitrate: "128k"},
		{Name: "480p", Width: 854, Height: 480, VideoBitrate: "1000k", MaxRate: "1100k", BufSize: "2000k", AudioBitrate: "96k"},
	}
}

// RenditionNames is what gets reported back to control.
func RenditionNames(l []Rendition) []string {
	names := make([]string, len(l))
	for i, r := range l {
		names[i] = r.Name
	}
	return names
}

// Options configures one ffmpeg invocation.
type Options struct {
	Ladder          []Rendition
	SegmentDuration time.Duration
	ListSize        int
	OutDir          string

	// StartNumber and Resuming are set on a restart. Continuing the
	// numbering matters: reusing numbers overwrites segments a player
	// may still be fetching.
	StartNumber int
	Resuming    bool

	// Preset trades CPU for compression. veryfast is what makes three
	// simultaneous x264 encodes viable on a laptop.
	Preset string
}

// Args returns the full ffmpeg argument list, excluding the binary.
func Args(o Options) []string {
	if o.Preset == "" {
		o.Preset = "veryfast"
	}
	seconds := strconv.FormatFloat(o.SegmentDuration.Seconds(), 'f', -1, 64)

	args := []string{
		"-hide_banner",
		"-loglevel", "warning",
		// Without this ffmpeg treats its stdin as a console and reads
		// keyboard commands out of the media pipe.
		"-nostdin",
		// Live FLV from an encoder does not always carry sane
		// timestamps on the first frames.
		"-fflags", "+genpts",
		"-f", "flv",
		"-i", "pipe:0",
		"-filter_complex", filterGraph(o.Ladder),
	}

	for i, r := range o.Ladder {
		args = append(args,
			"-map", fmt.Sprintf("[vout%d]", i),
			fmt.Sprintf("-c:v:%d", i), "libx264",
			fmt.Sprintf("-b:v:%d", i), r.VideoBitrate,
			fmt.Sprintf("-maxrate:v:%d", i), r.MaxRate,
			fmt.Sprintf("-bufsize:v:%d", i), r.BufSize,
		)
	}
	for i, r := range o.Ladder {
		args = append(args,
			"-map", "0:a?",
			fmt.Sprintf("-c:a:%d", i), "aac",
			fmt.Sprintf("-b:a:%d", i), r.AudioBitrate,
		)
	}

	args = append(args,
		"-preset", o.Preset,
		// Scene-change keyframes would land off the segment boundary
		// and defeat force_key_frames.
		"-sc_threshold", "0",
		"-force_key_frames", fmt.Sprintf("expr:gte(t,n_forced*%s)", seconds),
		"-f", "hls",
		"-hls_time", seconds,
		"-hls_list_size", strconv.Itoa(o.ListSize),
		"-hls_flags", hlsFlags(o.Resuming),
		"-hls_segment_type", "mpegts",
		"-hls_segment_filename", o.OutDir+"/%v/seg_%05d.ts",
		"-master_pl_name", "master.m3u8",
		"-var_stream_map", varStreamMap(o.Ladder),
		"-start_number", strconv.Itoa(o.StartNumber),
		o.OutDir+"/%v/index.m3u8",
	)
	return args
}

// filterGraph decodes once and splits, rather than decoding per rung.
func filterGraph(ladder []Rendition) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[0:v]split=%d", len(ladder))
	for i := range ladder {
		fmt.Fprintf(&b, "[v%d]", i)
	}
	for i, r := range ladder {
		fmt.Fprintf(&b, ";[v%d]scale=w=%d:h=%d[vout%d]", i, r.Width, r.Height, i)
	}
	return b.String()
}

func varStreamMap(ladder []Rendition) string {
	parts := make([]string, len(ladder))
	for i, r := range ladder {
		parts[i] = fmt.Sprintf("v:%d,a:%d,name:%s", i, i, r.Name)
	}
	return strings.Join(parts, " ")
}

func hlsFlags(resuming bool) string {
	flags := []string{
		// The player computes latency from EXT-X-PROGRAM-DATE-TIME.
		"program_date_time",
		// A live playlist must never claim to be complete.
		"omit_endlist",
		// Write to name.tmp and rename, so the publisher never uploads
		// a segment ffmpeg is still writing.
		"temp_file",
	}
	if resuming {
		// Rewriting the playlist from scratch would strand a player
		// mid-way through it; not announcing the break makes that
		// player stall on a timeline that jumped.
		flags = append(flags, "append_list", "discont_start")
	}
	return strings.Join(flags, "+")
}
```

- [ ] **Step 4: Run the tests**

```bash
go test ./services/media/transcoder/internal/encoder/... -v
```

Expected: PASS.

- [ ] **Step 5: Prove the arguments against real ffmpeg**

The tests assert the shape; only ffmpeg can say whether it accepts them.

```bash
ffmpeg -version | head -1
mkdir -p /tmp/ladder-probe/{1080p,720p,480p}
ffmpeg -hide_banner -loglevel warning -nostdin -fflags +genpts \
  -f lavfi -i "testsrc=size=1920x1080:rate=30" -f lavfi -i "sine=frequency=440" -t 8 \
  -filter_complex "[0:v]split=3[v0][v1][v2];[v0]scale=w=1920:h=1080[vout0];[v1]scale=w=1280:h=720[vout1];[v2]scale=w=854:h=480[vout2]" \
  -map "[vout0]" -c:v:0 libx264 -b:v:0 4500k -maxrate:v:0 4950k -bufsize:v:0 9000k \
  -map "[vout1]" -c:v:1 libx264 -b:v:1 2500k -maxrate:v:1 2750k -bufsize:v:1 5000k \
  -map "[vout2]" -c:v:2 libx264 -b:v:2 1000k -maxrate:v:2 1100k -bufsize:v:2 2000k \
  -map 1:a -c:a:0 aac -b:a:0 128k \
  -map 1:a -c:a:1 aac -b:a:1 128k \
  -map 1:a -c:a:2 aac -b:a:2 96k \
  -preset veryfast -sc_threshold 0 -force_key_frames "expr:gte(t,n_forced*2)" \
  -f hls -hls_time 2 -hls_list_size 3 \
  -hls_flags program_date_time+omit_endlist+temp_file \
  -hls_segment_type mpegts \
  -hls_segment_filename "/tmp/ladder-probe/%v/seg_%05d.ts" \
  -master_pl_name master.m3u8 \
  -var_stream_map "v:0,a:0,name:1080p v:1,a:1,name:720p v:2,a:2,name:480p" \
  -start_number 0 \
  "/tmp/ladder-probe/%v/index.m3u8"
cat /tmp/ladder-probe/master.m3u8
grep -c PROGRAM-DATE-TIME /tmp/ladder-probe/1080p/index.m3u8
ls /tmp/ladder-probe/480p/
```

Expected: a master playlist naming three variants, at least one `EXT-X-PROGRAM-DATE-TIME` per media playlist, and `.ts` files in each rendition directory. (The probe uses `-map 1:a` because lavfi supplies audio as a second input; the real pipeline has one FLV input carrying both, hence `-map 0:a?`.)

If your ffmpeg rejects `-var_stream_map` with `name:`, it is older than 4.1 — note the version in the results doc and use `%v` directory numbering instead, adjusting `RenditionNames` to match.

- [ ] **Step 6: Commit**

```bash
git add services/media/transcoder/internal/encoder
git commit -m "feat(transcoder): the three-rendition ladder as ffmpeg arguments"
```

---

### Task 6: The supervisor — restart on stalled output, not on death

**Files:**

- Create: `services/media/transcoder/internal/encoder/supervisor.go`
- Create: `services/media/transcoder/internal/encoder/process.go`
- Test: `services/media/transcoder/internal/encoder/supervisor_test.go`

**Interfaces:**

- Consumes: `metrics` (Task 4), `encoder.Args` (Task 5).
- Produces:
  - `type encoder.Process interface { Write([]byte) (int, error); CloseInput() error; Wait() error; Kill() error }`
  - `type encoder.StartFunc func(ctx context.Context, restart int) (Process, error)`
  - `type encoder.SupervisorOptions struct { Start StartFunc; Prelude func() []byte; Progress func() (int, time.Time); StallTimeout, Backoff time.Duration; MaxRestarts int; Now func() time.Time; Log *slog.Logger }`
  - `func encoder.NewSupervisor(o SupervisorOptions) *Supervisor`
  - `(*Supervisor).Start(ctx) error`, `.Write([]byte) (int, error)`, `.Restarts() int`, `.Close(ctx) error`
  - `func encoder.FFmpegStarter(bin string, argsFor func(restart int) []string, log *slog.Logger) StartFunc`

**This is spec §3.3 in code.** ffmpeg's dangerous failure is wedging — pipe open, no output, no exit. A liveness check sees a healthy process forever. The watchdog therefore reads the output directory, and treats "no new segment in `StallTimeout`" exactly like a crash.

- [ ] **Step 1: Write the failing test**

Create `services/media/transcoder/internal/encoder/supervisor_test.go`:

```go
package encoder_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/encoder"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// fakeProcess stands in for ffmpeg. It records what was written and can
// be made to exit on demand.
type fakeProcess struct {
	mu       sync.Mutex
	written  []byte
	killed   bool
	inClosed bool

	exit chan error
	once sync.Once
}

func newFakeProcess() *fakeProcess {
	return &fakeProcess{exit: make(chan error, 1)}
}

func (p *fakeProcess) Write(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.killed {
		return 0, errors.New("write to killed process")
	}
	p.written = append(p.written, b...)
	return len(b), nil
}

func (p *fakeProcess) CloseInput() error {
	p.mu.Lock()
	p.inClosed = true
	p.mu.Unlock()
	p.finish(nil)
	return nil
}

func (p *fakeProcess) Wait() error { return <-p.exit }

func (p *fakeProcess) Kill() error {
	p.mu.Lock()
	p.killed = true
	p.mu.Unlock()
	p.finish(errors.New("killed"))
	return nil
}

// die makes Wait return, simulating ffmpeg exiting on its own.
func (p *fakeProcess) die(err error) { p.finish(err) }

func (p *fakeProcess) finish(err error) {
	p.once.Do(func() { p.exit <- err; close(p.exit) })
}

func (p *fakeProcess) bytes() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.written...)
}

// processFactory hands out fake processes and remembers them.
type processFactory struct {
	mu    sync.Mutex
	procs []*fakeProcess
	fail  error
}

func (f *processFactory) start(context.Context, int) (encoder.Process, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	p := newFakeProcess()
	f.procs = append(f.procs, p)
	return p, nil
}

func (f *processFactory) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.procs)
}

func (f *processFactory) at(i int) *fakeProcess {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.procs[i]
}

// progress is a controllable stand-in for "count the segments on disk".
type progress struct {
	mu      sync.Mutex
	count   int
	changed time.Time
}

func (p *progress) read() (int, time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.count, p.changed
}

func (p *progress) advance() {
	p.mu.Lock()
	p.count++
	p.changed = time.Now()
	p.mu.Unlock()
}

func newSupervisor(t *testing.T, f *processFactory, pr *progress, prelude []byte, maxRestarts int) *encoder.Supervisor {
	t.Helper()
	return encoder.NewSupervisor(encoder.SupervisorOptions{
		Start:        f.start,
		Prelude:      func() []byte { return prelude },
		Progress:     pr.read,
		StallTimeout: 100 * time.Millisecond,
		Backoff:      10 * time.Millisecond,
		MaxRestarts:  maxRestarts,
		Log:          quietLogger(),
	})
}

func TestWritesReachTheProcess(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, nil, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	if _, err := s.Write([]byte("hello")); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	if got := string(f.at(0).bytes()); got != "hello" {
		t.Fatalf("process received %q, want %q", got, "hello")
	}
}

func TestStalledOutputRestartsTheEncoder(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, []byte("PRELUDE"), 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	// The process is alive and accepting writes; it just is not
	// producing segments. A liveness check would be happy forever.
	waitFor(t, time.Second, func() bool { return f.count() == 2 })

	if s.Restarts() != 1 {
		t.Fatalf("Restarts() = %d, want 1", s.Restarts())
	}
	if !f.at(0).killed {
		t.Error("the wedged process was not killed")
	}
	// A fresh decoder without the sequence headers produces nothing and
	// reports no error, which is the worst possible failure mode.
	if got := string(f.at(1).bytes()); got != "PRELUDE" {
		t.Errorf("restarted process received %q, want the replayed prelude", got)
	}
}

func TestProgressPreventsARestart(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, nil, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	deadline := time.After(400 * time.Millisecond)
	tick := time.NewTicker(30 * time.Millisecond)
	defer tick.Stop()
	for done := false; !done; {
		select {
		case <-tick.C:
			pr.advance()
		case <-deadline:
			done = true
		}
	}

	if s.Restarts() != 0 {
		t.Fatalf("Restarts() = %d, want 0 — segments were appearing the whole time", s.Restarts())
	}
}

func TestUnexpectedExitRestarts(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, nil, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	f.at(0).die(errors.New("ffmpeg exited 1"))

	waitFor(t, time.Second, func() bool { return f.count() == 2 })
	if s.Restarts() != 1 {
		t.Fatalf("Restarts() = %d, want 1", s.Restarts())
	}
}

func TestWriteRetriesOnceAcrossARestart(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, nil, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	f.at(0).die(nil)
	waitFor(t, time.Second, func() bool { return f.count() == 2 })

	// The caller must not have to know a restart happened.
	if _, err := s.Write([]byte("after")); err != nil {
		t.Fatalf("Write() after a restart error = %v", err)
	}
	if got := string(f.at(1).bytes()); got != "after" {
		t.Fatalf("second process received %q, want %q", got, "after")
	}
}

func TestRestartBudgetIsBounded(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, nil, 2)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	// Never advance progress: every process stalls.
	waitFor(t, 3*time.Second, func() bool {
		_, err := s.Write([]byte("x"))
		return err != nil
	})

	if s.Restarts() > 2 {
		t.Fatalf("Restarts() = %d, want at most the budget of 2 — flapping forever is worse than ending the session", s.Restarts())
	}
	if _, err := s.Write([]byte("x")); err == nil {
		t.Fatal("Write() still succeeds after the restart budget was exhausted")
	}
}

func TestCloseIsCleanAndNotARestart(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, nil, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if !f.at(0).inClosed {
		t.Error("Close() did not close ffmpeg's stdin, so it never flushed its last segment")
	}

	time.Sleep(250 * time.Millisecond)
	if f.count() != 1 {
		t.Fatalf("a process was started after Close(): count = %d", f.count())
	}
	if s.Restarts() != 0 {
		t.Fatalf("Restarts() = %d after a clean close, want 0", s.Restarts())
	}
}

func waitFor(t *testing.T, limit time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", limit)
}
```

- [ ] **Step 2: Run it and watch it fail**

```bash
go test ./services/media/transcoder/internal/encoder/... -run 'Supervisor|Stalled|Restart|Write|Close|Progress|Unexpected' -v
```

Expected: FAIL — undefined identifiers.

- [ ] **Step 3: Write the supervisor**

Create `services/media/transcoder/internal/encoder/supervisor.go`:

```go
package encoder

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/metrics"
)

// ErrBudgetExhausted ends the session rather than flapping forever.
var ErrBudgetExhausted = errors.New("encoder: restart budget exhausted")

// Process is the part of a running encoder the supervisor touches. The
// interface exists so the restart logic — which is the interesting part
// — is testable without ffmpeg.
type Process interface {
	Write(p []byte) (int, error)
	// CloseInput closes stdin so the encoder flushes and exits.
	CloseInput() error
	Wait() error
	Kill() error
}

// StartFunc launches an encoder. restart is 0 for the first process and
// increments thereafter, so the caller can vary the arguments — which
// is how append_list and start_number get set on a restart.
type StartFunc func(ctx context.Context, restart int) (Process, error)

// SupervisorOptions configures one session's encoder supervision.
type SupervisorOptions struct {
	Start StartFunc

	// Prelude is replayed into every restarted process. A decoder
	// without its sequence headers produces nothing and reports no
	// error.
	Prelude func() []byte

	// Progress reports observable output: how many segments exist and
	// when the newest appeared. The watchdog reads output rather than
	// liveness because ffmpeg's dangerous failure is wedging with the
	// pipe held open, which no liveness check can see.
	Progress func() (segments int, newest time.Time)

	StallTimeout time.Duration
	Backoff      time.Duration
	MaxRestarts  int

	Now func() time.Time
	Log *slog.Logger
}

// Supervisor keeps one encoder running for one session.
type Supervisor struct {
	opts SupervisorOptions

	mu       sync.Mutex
	cur      Process
	gen      int
	restarts int
	fatal    error
	closing  bool
	// restarted is closed when a restart completes, so a Write that
	// arrived mid-restart can wait rather than fail.
	restarted chan struct{}

	exits chan int
	stop  chan struct{}
	once  sync.Once
}

// NewSupervisor returns a supervisor that has not started anything.
func NewSupervisor(o SupervisorOptions) *Supervisor {
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Prelude == nil {
		o.Prelude = func() []byte { return nil }
	}
	if o.Progress == nil {
		o.Progress = func() (int, time.Time) { return 0, time.Time{} }
	}
	return &Supervisor{
		opts:  o,
		exits: make(chan int, 4),
		stop:  make(chan struct{}),
	}
}

// Start launches the first process and the watchdog.
func (s *Supervisor) Start(ctx context.Context) error {
	p, err := s.opts.Start(ctx, 0)
	if err != nil {
		return fmt.Errorf("encoder: start: %w", err)
	}

	s.mu.Lock()
	s.cur = p
	gen := s.gen
	s.mu.Unlock()

	go s.reap(p, gen)
	go s.watch(ctx)
	return nil
}

// Write forwards bytes to the current process.
//
// It blocks when the encoder is slow, and that is the design: the
// blocking propagates up the gRPC receive loop into HTTP/2 flow control
// and finally into ingest's bounded pipeline, which is the component
// that owns the drop decision. Buffering here would hide it.
func (s *Supervisor) Write(p []byte) (int, error) {
	for attempt := 0; attempt < 2; attempt++ {
		proc, gen, err := s.acquire()
		if err != nil {
			return 0, err
		}

		n, werr := proc.Write(p)
		if werr == nil {
			return n, nil
		}
		// A write that failed because the process was replaced under us
		// is not the caller's problem: retry once on the new one.
		if s.generation() != gen {
			continue
		}
		return n, werr
	}
	return 0, errors.New("encoder: write failed across a restart")
}

// acquire returns the current process, waiting briefly if a restart is
// in flight.
func (s *Supervisor) acquire() (Process, int, error) {
	for {
		s.mu.Lock()
		switch {
		case s.fatal != nil:
			err := s.fatal
			s.mu.Unlock()
			return nil, 0, err
		case s.closing:
			s.mu.Unlock()
			return nil, 0, errors.New("encoder: closed")
		case s.cur != nil:
			p, gen := s.cur, s.gen
			s.mu.Unlock()
			return p, gen, nil
		}
		wait := s.restarted
		s.mu.Unlock()

		if wait == nil {
			// No process and no restart under way: the supervisor is
			// between states only momentarily.
			time.Sleep(time.Millisecond)
			continue
		}
		select {
		case <-wait:
		case <-s.stop:
			return nil, 0, errors.New("encoder: closed")
		}
	}
}

func (s *Supervisor) generation() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gen
}

// Restarts is how many times ffmpeg had to be replaced. Non-zero means
// the playlist carries EXT-X-DISCONTINUITY.
func (s *Supervisor) Restarts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.restarts
}

// reap waits for one process and reports its exit if it is still the
// current one.
func (s *Supervisor) reap(p Process, gen int) {
	_ = p.Wait()
	select {
	case s.exits <- gen:
	case <-s.stop:
	}
}

func (s *Supervisor) watch(ctx context.Context) {
	// Half the stall timeout: fine enough to detect a stall promptly,
	// coarse enough not to stat the directory constantly.
	ticker := time.NewTicker(s.opts.StallTimeout / 2)
	defer ticker.Stop()

	segments, _ := s.opts.Progress()
	lastChange := s.opts.Now()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stop:
			return

		case gen := <-s.exits:
			// A stale generation is a process we already replaced.
			if gen != s.generation() || s.isClosing() {
				continue
			}
			s.restart(ctx, metrics.CauseExited)
			segments, lastChange = s.opts.Progress()
			lastChange = s.opts.Now()

		case <-ticker.C:
			if s.isClosing() {
				return
			}
			count, newest := s.opts.Progress()
			if count > segments || newest.After(lastChange) {
				segments = count
				lastChange = s.opts.Now()
				continue
			}
			if s.opts.Now().Sub(lastChange) < s.opts.StallTimeout {
				continue
			}
			s.restart(ctx, metrics.CauseStalled)
			segments, _ = s.opts.Progress()
			lastChange = s.opts.Now()
		}
	}
}

func (s *Supervisor) isClosing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing || s.fatal != nil
}

// restart replaces the current process, within budget.
func (s *Supervisor) restart(ctx context.Context, cause string) {
	s.mu.Lock()
	if s.closing || s.fatal != nil {
		s.mu.Unlock()
		return
	}
	if s.restarts >= s.opts.MaxRestarts {
		s.fatal = fmt.Errorf("%w after %d attempts (%s)", ErrBudgetExhausted, s.opts.MaxRestarts, cause)
		old := s.cur
		s.cur = nil
		s.mu.Unlock()

		if old != nil {
			_ = old.Kill()
		}
		s.opts.Log.Error("encoder restart budget exhausted, ending the session", "cause", cause)
		return
	}

	s.restarts++
	attempt := s.restarts
	old := s.cur
	s.cur = nil
	done := make(chan struct{})
	s.restarted = done
	s.mu.Unlock()

	// Whatever the cause, the old process must not survive: a wedged
	// ffmpeg still holds its output files open.
	if old != nil {
		_ = old.Kill()
	}
	metrics.RecordRestart(ctx, cause)
	s.opts.Log.Warn("restarting encoder", "cause", cause, "attempt", attempt)

	select {
	case <-time.After(s.opts.Backoff):
	case <-ctx.Done():
		close(done)
		return
	case <-s.stop:
		close(done)
		return
	}

	p, err := s.opts.Start(ctx, attempt)
	if err != nil {
		s.mu.Lock()
		s.fatal = fmt.Errorf("encoder: restart %d: %w", attempt, err)
		s.restarted = nil
		s.mu.Unlock()
		close(done)
		return
	}

	if prelude := s.opts.Prelude(); len(prelude) > 0 {
		if _, err := p.Write(prelude); err != nil {
			s.opts.Log.Error("could not replay sequence headers", "error", err)
		}
	}

	s.mu.Lock()
	s.cur = p
	s.gen++
	gen := s.gen
	s.restarted = nil
	s.mu.Unlock()

	close(done)
	go s.reap(p, gen)
}

// Close shuts the encoder down cleanly: stdin first, so ffmpeg flushes
// its final segment, then a bounded wait, then a kill.
func (s *Supervisor) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil
	}
	s.closing = true
	p := s.cur
	s.cur = nil
	s.mu.Unlock()

	s.once.Do(func() { close(s.stop) })

	if p == nil {
		return nil
	}
	if err := p.CloseInput(); err != nil {
		_ = p.Kill()
		return nil
	}

	done := make(chan struct{})
	go func() {
		_ = p.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		// A flush that outlived the deadline is worth less than a pod
		// that terminates when Kubernetes says so.
		_ = p.Kill()
		return ctx.Err()
	}
}
```

- [ ] **Step 4: Write the real process**

Create `services/media/transcoder/internal/encoder/process.go`:

```go
package encoder

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os/exec"
	"sync"
)

type ffmpegProcess struct {
	cmd   *exec.Cmd
	stdin io.WriteCloser
	log   *slog.Logger

	mu     sync.Mutex
	closed bool
}

// FFmpegStarter returns a StartFunc that launches the real binary.
// argsFor receives the restart count so the caller can switch on
// append_list and start_number.
func FFmpegStarter(bin string, argsFor func(restart int) []string, log *slog.Logger) StartFunc {
	return func(ctx context.Context, restart int) (Process, error) {
		args := argsFor(restart)
		// Deliberately not exec.CommandContext: cancelling the context
		// must not SIGKILL an encoder mid-flush. Close() owns the
		// lifecycle, and it closes stdin first.
		cmd := exec.Command(bin, args...)

		stdin, err := cmd.StdinPipe()
		if err != nil {
			return nil, fmt.Errorf("stdin pipe: %w", err)
		}
		stderr, err := cmd.StderrPipe()
		if err != nil {
			return nil, fmt.Errorf("stderr pipe: %w", err)
		}

		if err := cmd.Start(); err != nil {
			return nil, fmt.Errorf("start %s: %w", bin, err)
		}
		log.Info("encoder started", "pid", cmd.Process.Pid, "restart", restart)

		go func() {
			scanner := bufio.NewScanner(stderr)
			for scanner.Scan() {
				// ffmpeg writes warnings here constantly, so this is
				// Debug — but it is the only place its complaints
				// exist, so it is not discarded.
				log.Debug("ffmpeg", "line", scanner.Text())
			}
		}()

		return &ffmpegProcess{cmd: cmd, stdin: stdin, log: log}, nil
	}
}

func (p *ffmpegProcess) Write(b []byte) (int, error) { return p.stdin.Write(b) }

func (p *ffmpegProcess) CloseInput() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	return p.stdin.Close()
}

func (p *ffmpegProcess) Wait() error { return p.cmd.Wait() }

func (p *ffmpegProcess) Kill() error {
	_ = p.CloseInput()
	if p.cmd.Process == nil {
		return nil
	}
	return p.cmd.Process.Kill()
}
```

- [ ] **Step 5: Run the supervisor tests**

```bash
go test ./services/media/transcoder/internal/encoder/... -race -count=1 -v
```

Expected: PASS. Run it a few times — restart logic is where a race lives if there is one:

```bash
go test ./services/media/transcoder/internal/encoder/... -race -count=5
```

- [ ] **Step 6: Commit**

```bash
git add services/media/transcoder/internal/encoder
git commit -m "feat(transcoder): supervise ffmpeg by its output, with a bounded restart budget"
```

---

### Task 7: The MinIO uploader

**Files:**

- Create: `services/media/transcoder/internal/store/minio.go`
- Test: `services/media/transcoder/internal/store/minio_test.go`
- Test: `services/media/transcoder/internal/store/minio_int_test.go` (build tag `integration`)
- Modify: `go.mod`, `go.sum`
- Modify: `Makefile` (`test-int` runs the Go integration tests too)

**Interfaces:**

- Consumes: `metrics` (Task 4).
- Produces:
  - `type store.Config struct { Endpoint, AccessKey, SecretKey, Bucket string; UseSSL bool; Timeout time.Duration }`
  - `func store.New(cfg Config) (*Uploader, error)`
  - `(*Uploader).EnsureBucket(ctx) error`, `.PutFile(ctx, key, path, contentType string) error`, `.Bucket() string`
  - `func store.ContentType(path string) string`
  - `func store.CacheControl(path string) string`

**Cache headers are correctness here, not tuning.** A media playlist rewritten every two seconds must be served `no-cache`, or a player (or any CDN later) serves a stale one and the stream appears to freeze at a segment boundary. Segments have unique names within a session and never change, so they get a long max-age.

- [ ] **Step 1: Add the dependencies**

```bash
go get github.com/minio/minio-go/v7@latest
go get github.com/testcontainers/testcontainers-go@latest
go get github.com/testcontainers/testcontainers-go/modules/minio@latest
go mod tidy
git diff --stat go.mod
```

Expected: `minio-go/v7` and `testcontainers-go` in the `require` block.

- [ ] **Step 2: Write the failing unit test**

Create `services/media/transcoder/internal/store/minio_test.go`:

```go
package store_test

import (
	"strings"
	"testing"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/store"
)

func TestContentType(t *testing.T) {
	tests := map[string]string{
		"live/demo/1080p/seg_00001.ts": "video/mp2t",
		"live/demo/1080p/index.m3u8":   "application/vnd.apple.mpegurl",
		"live/demo/master.m3u8":        "application/vnd.apple.mpegurl",
		"live/demo/mystery":            "application/octet-stream",
	}
	for path, want := range tests {
		if got := store.ContentType(path); got != want {
			t.Errorf("ContentType(%q) = %q, want %q", path, got, want)
		}
	}
}

func TestCacheControl(t *testing.T) {
	// A playlist is rewritten every segment. Letting anything cache it
	// makes the stream appear to freeze at a segment boundary, which
	// looks like an encoder fault and is not one.
	if got := store.CacheControl("live/demo/index.m3u8"); !strings.Contains(got, "no-cache") {
		t.Errorf("playlist Cache-Control = %q, want no-cache", got)
	}
	// A segment's name is unique within a session and its bytes never
	// change, so it can be cached hard.
	if got := store.CacheControl("live/demo/1080p/seg_00001.ts"); !strings.Contains(got, "max-age=") {
		t.Errorf("segment Cache-Control = %q, want a max-age", got)
	}
}

func TestNewRejectsAnEmptyBucket(t *testing.T) {
	_, err := store.New(store.Config{Endpoint: "localhost:9000", AccessKey: "k", SecretKey: "s"})
	if err == nil {
		t.Fatal("New() accepted an empty bucket name")
	}
}
```

- [ ] **Step 3: Run it and watch it fail**

```bash
go test ./services/media/transcoder/internal/store/... -v
```

Expected: FAIL — no such package.

- [ ] **Step 4: Write the uploader**

Create `services/media/transcoder/internal/store/minio.go`:

```go
// Package store puts HLS output into MinIO.
//
// transcoder is the only writer to this bucket. Nothing else in the
// system PUTs to it, and the player only ever GETs.
package store

import (
	"context"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/metrics"
)

// Config is everything needed to reach the bucket.
type Config struct {
	Endpoint  string
	AccessKey string
	SecretKey string
	Bucket    string
	UseSSL    bool

	// Timeout bounds a single object PUT. A segment that cannot be
	// stored within a few segment durations is not worth waiting for —
	// the live edge has moved on.
	Timeout time.Duration
}

// Uploader writes objects to one bucket.
type Uploader struct {
	client  *minio.Client
	bucket  string
	timeout time.Duration
}

// New builds an uploader. It does not contact the server: an
// unreachable MinIO must not stop the service from starting, for the
// same reason an unreachable control does not stop ingest.
func New(cfg Config) (*Uploader, error) {
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("store: bucket is required")
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}

	client, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: cfg.UseSSL,
	})
	if err != nil {
		return nil, fmt.Errorf("store: client: %w", err)
	}
	return &Uploader{client: client, bucket: cfg.Bucket, timeout: cfg.Timeout}, nil
}

// Bucket is the bucket every key lands in.
func (u *Uploader) Bucket() string { return u.bucket }

// EnsureBucket creates the bucket if it is missing. In every deployed
// environment the bucket is created by configuration; this exists so a
// test does not have to.
func (u *Uploader) EnsureBucket(ctx context.Context) error {
	exists, err := u.client.BucketExists(ctx, u.bucket)
	if err != nil {
		return fmt.Errorf("store: bucket exists: %w", err)
	}
	if exists {
		return nil
	}
	if err := u.client.MakeBucket(ctx, u.bucket, minio.MakeBucketOptions{}); err != nil {
		return fmt.Errorf("store: make bucket: %w", err)
	}
	return nil
}

// PutFile uploads one local file under key.
func (u *Uploader) PutFile(ctx context.Context, key, localPath, contentType string) error {
	ctx, cancel := context.WithTimeout(ctx, u.timeout)
	defer cancel()

	kind := "segment"
	if strings.HasSuffix(key, ".m3u8") {
		kind = "playlist"
	}

	started := time.Now()
	_, err := u.client.FPutObject(ctx, u.bucket, key, localPath, minio.PutObjectOptions{
		ContentType:  contentType,
		CacheControl: CacheControl(key),
	})
	record(ctx, kind, err, started)

	if err != nil {
		return fmt.Errorf("store: put %s: %w", key, err)
	}
	return nil
}

func record(ctx context.Context, kind string, err error, started time.Time) {
	outcome := "ok"
	if err != nil {
		outcome = "error"
		if metrics.SegmentUploadFailures != nil {
			metrics.SegmentUploadFailures.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind)))
		}
	}
	if metrics.SegmentUploadDuration != nil {
		metrics.SegmentUploadDuration.Record(ctx, time.Since(started).Seconds(),
			metric.WithAttributes(
				attribute.String("kind", kind),
				attribute.String("outcome", outcome),
			))
	}
}

// ContentType maps an object key to what the player expects to be told.
func ContentType(key string) string {
	switch path.Ext(key) {
	case ".ts":
		return "video/mp2t"
	case ".m3u8":
		return "application/vnd.apple.mpegurl"
	default:
		return "application/octet-stream"
	}
}

// CacheControl is a correctness header, not a tuning knob. See the
// package tests for what each value prevents.
func CacheControl(key string) string {
	if path.Ext(key) == ".m3u8" {
		return "no-cache, no-store, must-revalidate"
	}
	return "public, max-age=31536000, immutable"
}
```

- [ ] **Step 5: Run the unit tests**

```bash
go test ./services/media/transcoder/internal/store/... -v
```

Expected: PASS.

- [ ] **Step 6: Write the integration test against real MinIO**

Create `services/media/transcoder/internal/store/minio_int_test.go`:

```go
//go:build integration

// Real MinIO, not a mock. A mocked object store encodes beliefs about
// S3 semantics, and discovering those beliefs are wrong is the point.
//
// Behind a build tag so `make test` keeps working without Docker.
// `make test-int` runs it.
package store_test

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	tcminio "github.com/testcontainers/testcontainers-go/modules/minio"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/store"
)

func TestPutFileRoundTrip(t *testing.T) {
	ctx := context.Background()

	container, err := tcminio.Run(ctx, "minio/minio:RELEASE.2025-04-22T22-12-26Z")
	if err != nil {
		t.Fatalf("start minio: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("terminate: %v", err)
		}
	})

	endpoint, err := container.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}

	up, err := store.New(store.Config{
		Endpoint:  endpoint,
		AccessKey: container.Username,
		SecretKey: container.Password,
		Bucket:    "dougtv-hls",
		Timeout:   10 * time.Second,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := up.EnsureBucket(ctx); err != nil {
		t.Fatalf("EnsureBucket: %v", err)
	}

	local := filepath.Join(t.TempDir(), "seg_00001.ts")
	payload := []byte("not really mpeg-ts, but bytes are bytes")
	if err := os.WriteFile(local, payload, 0o600); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	key := "live/demo/1080p/seg_00001.ts"
	if err := up.PutFile(ctx, key, local, store.ContentType(key)); err != nil {
		t.Fatalf("PutFile: %v", err)
	}

	// Fetch it back over plain HTTP the way the player will, rather
	// than through the SDK — the SDK would hide a content-type or
	// header problem that a browser will not.
	res, err := http.Get("http://" + endpoint + "/dougtv-hls/" + key)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer func() { _ = res.Body.Close() }()

	// 403 here is expected: the bucket is private until the anonymous
	// download policy is applied, which infra/compose and the k8s Job
	// both do. What matters is that the object exists.
	if res.StatusCode == http.StatusNotFound {
		t.Fatalf("object was not stored: %s", res.Status)
	}

	obj, err := up.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer func() { _ = obj.Close() }()

	got, err := io.ReadAll(obj)
	if err != nil {
		t.Fatalf("read object: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("round-tripped %q, want %q", got, payload)
	}
}
```

- [ ] **Step 7: Add the `Get` the test needs**

Append to `services/media/transcoder/internal/store/minio.go`:

```go
// Get reads an object back. Used by tests and by nothing on the live
// path — transcoder writes, the player reads.
func (u *Uploader) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	obj, err := u.client.GetObject(ctx, u.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("store: get %s: %w", key, err)
	}
	return obj, nil
}
```

with `"io"` added to the import block.

- [ ] **Step 8: Run the integration test**

```bash
go test -tags integration ./services/media/transcoder/internal/store/... -v -count=1
```

Expected: PASS. On this machine testcontainers needs Colima's socket; if it reports "Could not find a working container runtime strategy" while `docker info` works, export the socket first — the same trap `services/control/test/support/docker-host.ts` works around for Node:

```bash
export DOCKER_HOST="unix://$HOME/.colima/default/docker.sock"
```

- [ ] **Step 9: Wire it into `make test-int`**

In the `Makefile`, replace the `test-int` target:

```make
test-int: ## Integration tests against real infrastructure (needs Docker)
	pnpm --filter @dougtv/control test:int
	go test -tags integration $(GO_PKGS) -count=1
```

Verify `make test` is still Docker-free — the build tag is what guarantees it:

```bash
go test $(go list ./... | grep -v /node_modules/) -count=1
```

Expected: PASS with no container started.

- [ ] **Step 10: Commit**

```bash
git add services/media/transcoder/internal/store go.mod go.sum Makefile
git commit -m "feat(transcoder): MinIO uploader with correctness cache headers"
```

---

### Task 8: The publisher — segments before the playlists that reference them

**Files:**

- Create: `services/media/transcoder/internal/publisher/publisher.go`
- Test: `services/media/transcoder/internal/publisher/publisher_test.go`

**Interfaces:**

- Consumes: `store` (Task 7).
- Produces:
  - `type publisher.Uploader interface { PutFile(ctx context.Context, key, localPath, contentType string) error }`
  - `type publisher.Options struct { Dir, Prefix string; Uploader Uploader; Interval time.Duration; Log *slog.Logger }`
  - `func publisher.New(o Options) *Publisher`
  - `(*Publisher).Sync(ctx) error`, `.Run(ctx)`, `.Progress() (int, time.Time)`, `.Uploaded() uint64`
  - `func publisher.ScanSegments(dir string) (count int, newest time.Time, err error)`

**Upload ordering is the correctness rule of this task** (spec §3.2). Segments first, then the media playlists that name them, then the master that names those. Reverse any of it and the player 404s on the newest segment — an intermittent-looking bug with a wholly deterministic cause.

**`Progress` is what the supervisor's watchdog reads.** It counts files on disk, not uploads, so a MinIO outage does not get diagnosed as a wedged encoder.

- [ ] **Step 1: Write the failing test**

Create `services/media/transcoder/internal/publisher/publisher_test.go`:

```go
package publisher_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/publisher"
)

type recordingUploader struct {
	mu   sync.Mutex
	keys []string
	fail error
}

func (u *recordingUploader) PutFile(_ context.Context, key, _, _ string) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.fail != nil {
		return u.fail
	}
	u.keys = append(u.keys, key)
	return nil
}

func (u *recordingUploader) uploaded() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.keys...)
}

func write(t *testing.T, dir, rel, content string) string {
	t.Helper()
	full := filepath.Join(dir, rel)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return full
}

func newPublisher(dir string, up publisher.Uploader) *publisher.Publisher {
	return publisher.New(publisher.Options{
		Dir:      dir,
		Prefix:   "live/demo",
		Uploader: up,
		Interval: 10 * time.Millisecond,
		Log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func indexOf(keys []string, suffix string) int {
	for i, k := range keys {
		if strings.HasSuffix(k, suffix) {
			return i
		}
	}
	return -1
}

func TestSegmentsUploadBeforeTheirPlaylist(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "1080p/seg_00001.ts", "segment bytes")
	write(t, dir, "1080p/index.m3u8", "#EXTM3U")
	write(t, dir, "master.m3u8", "#EXTM3U")

	up := &recordingUploader{}
	if err := newPublisher(dir, up).Sync(context.Background()); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}

	keys := up.uploaded()
	seg, media, master := indexOf(keys, "seg_00001.ts"), indexOf(keys, "1080p/index.m3u8"), indexOf(keys, "master.m3u8")
	if seg < 0 || media < 0 || master < 0 {
		t.Fatalf("not everything was uploaded: %v", keys)
	}
	// Publishing a playlist that names a segment nobody can fetch yet
	// is a 404 on the live edge — the deterministic bug that looks
	// intermittent.
	if !(seg < media && media < master) {
		t.Fatalf("upload order was %v, want segment, then media playlist, then master", keys)
	}
}

func TestKeysAreNamespacedByPrefix(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "720p/seg_00002.ts", "x")

	up := &recordingUploader{}
	if err := newPublisher(dir, up).Sync(context.Background()); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}

	if got := up.uploaded()[0]; got != "live/demo/720p/seg_00002.ts" {
		t.Fatalf("key = %q, want live/demo/720p/seg_00002.ts", got)
	}
}

func TestPartialFilesAreSkipped(t *testing.T) {
	dir := t.TempDir()
	// ffmpeg's temp_file flag writes this and renames on completion.
	// Uploading it produces a truncated segment the player cannot
	// decode, and a rename later means it is never corrected.
	write(t, dir, "1080p/seg_00003.ts.tmp", "half a segment")

	up := &recordingUploader{}
	if err := newPublisher(dir, up).Sync(context.Background()); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}
	if len(up.uploaded()) != 0 {
		t.Fatalf("uploaded %v, want nothing — the file was still being written", up.uploaded())
	}
}

func TestSegmentsUploadOnce(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "1080p/seg_00001.ts", "segment bytes")

	up := &recordingUploader{}
	p := newPublisher(dir, up)
	for i := 0; i < 3; i++ {
		if err := p.Sync(context.Background()); err != nil {
			t.Fatalf("Sync() error = %v", err)
		}
	}
	if got := len(up.uploaded()); got != 1 {
		t.Fatalf("uploaded %d times, want 1 — a segment's bytes never change", got)
	}
	if p.Uploaded() != 1 {
		t.Fatalf("Uploaded() = %d, want 1", p.Uploaded())
	}
}

func TestPlaylistsReuploadWhenTheyChange(t *testing.T) {
	dir := t.TempDir()
	path := write(t, dir, "1080p/index.m3u8", "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:0\n")

	up := &recordingUploader{}
	p := newPublisher(dir, up)
	if err := p.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// A live playlist is rewritten every segment; treating it like a
	// segment would freeze the stream at whatever it said first.
	if err := os.WriteFile(path, []byte("#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := p.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	if got := len(up.uploaded()); got != 2 {
		t.Fatalf("playlist uploaded %d times, want 2", got)
	}
}

func TestProgressCountsFilesNotUploads(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "1080p/seg_00001.ts", "a")
	write(t, dir, "720p/seg_00001.ts", "b")
	write(t, dir, "1080p/index.m3u8", "#EXTM3U")

	// The uploader is broken; the encoder is not. The watchdog must
	// not mistake one for the other.
	up := &recordingUploader{fail: context.DeadlineExceeded}
	p := newPublisher(dir, up)
	_ = p.Sync(context.Background())

	count, newest := p.Progress()
	if count != 2 {
		t.Fatalf("Progress() count = %d, want 2 segments (playlists do not count)", count)
	}
	if newest.IsZero() {
		t.Fatal("Progress() newest is zero despite segments on disk")
	}
}

func TestSyncReportsUploadFailures(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "1080p/seg_00001.ts", "a")

	up := &recordingUploader{fail: context.DeadlineExceeded}
	if err := newPublisher(dir, up).Sync(context.Background()); err == nil {
		t.Fatal("Sync() reported success despite a failed upload")
	}
}

func TestFailedUploadsAreRetriedNextPass(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "1080p/seg_00001.ts", "a")

	up := &recordingUploader{fail: context.DeadlineExceeded}
	p := newPublisher(dir, up)
	_ = p.Sync(context.Background())

	up.mu.Lock()
	up.fail = nil
	up.mu.Unlock()

	if err := p.Sync(context.Background()); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}
	if got := len(up.uploaded()); got != 1 {
		t.Fatalf("uploaded %d, want 1 — a failed upload must not be marked done", got)
	}
}

func TestRunStopsWithTheContext(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "1080p/seg_00001.ts", "a")

	up := &recordingUploader{}
	p := newPublisher(dir, up)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run() did not return after its context was cancelled")
	}
}
```

- [ ] **Step 2: Run it and watch it fail**

```bash
go test ./services/media/transcoder/internal/publisher/... -v
```

Expected: FAIL — no such package.

- [ ] **Step 3: Write the publisher**

Create `services/media/transcoder/internal/publisher/publisher.go`:

```go
// Package publisher moves ffmpeg's output directory into object
// storage, in an order the player can follow.
package publisher

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/store"
)

// Uploader is the part of the object store this package needs. Narrow
// on purpose: it is the seam tests substitute.
type Uploader interface {
	PutFile(ctx context.Context, key, localPath, contentType string) error
}

// Options configures one session's publisher.
type Options struct {
	// Dir is ffmpeg's output directory.
	Dir string

	// Prefix is the object-key namespace, e.g. "live/<channel-slug>".
	Prefix string

	Uploader Uploader

	// Interval is how often Run scans. It lands directly in the
	// latency breakdown, so it is configuration rather than a constant.
	Interval time.Duration

	Log *slog.Logger
}

// Publisher uploads what ffmpeg writes.
type Publisher struct {
	opts Options

	// mu guards the upload bookkeeping. Sync may be called from Run's
	// goroutine and once more from the session's teardown.
	mu   sync.Mutex
	done map[string]string // relative path -> the version already stored

	uploaded atomic.Uint64
}

// New returns a publisher that has uploaded nothing.
func New(o Options) *Publisher {
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if o.Interval <= 0 {
		o.Interval = 200 * time.Millisecond
	}
	return &Publisher{opts: o, done: make(map[string]string)}
}

// Run scans and uploads until ctx is cancelled.
func (p *Publisher) Run(ctx context.Context) {
	ticker := time.NewTicker(p.opts.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.Sync(ctx); err != nil && !errors.Is(err, context.Canceled) {
				// Not fatal: the next pass retries whatever failed.
				// A segment lost to a blip is a gap in the playlist,
				// not a reason to end a broadcast.
				p.opts.Log.Warn("publish pass failed", "error", err)
			}
		}
	}
}

// Sync performs one upload pass.
//
// The ordering is the correctness rule: segments, then the media
// playlists that name them, then the master that names those. Publish a
// playlist first and the player 404s on the newest segment.
func (p *Publisher) Sync(ctx context.Context) error {
	segments, media, master, err := p.scan()
	if err != nil {
		return err
	}

	var errs []error
	for _, group := range [][]string{segments, media, master} {
		for _, rel := range group {
			if err := p.upload(ctx, rel); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// scan partitions the output directory into the three upload groups.
func (p *Publisher) scan() (segments, media, master []string, err error) {
	err = filepath.WalkDir(p.opts.Dir, func(full string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		// ffmpeg's temp_file flag writes name.tmp and renames on
		// completion. Uploading one produces a truncated segment that
		// is never corrected, because the rename is not a new write.
		if strings.HasSuffix(d.Name(), ".tmp") {
			return nil
		}

		rel, err := filepath.Rel(p.opts.Dir, full)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)

		switch {
		case strings.HasSuffix(rel, ".ts"):
			segments = append(segments, rel)
		case rel == "master.m3u8":
			master = append(master, rel)
		case strings.HasSuffix(rel, ".m3u8"):
			media = append(media, rel)
		}
		return nil
	})
	if err != nil {
		return nil, nil, nil, err
	}

	// Deterministic within a group, so a failure is reproducible.
	sort.Strings(segments)
	sort.Strings(media)
	return segments, media, master, nil
}

// upload stores one file if its current version has not been stored.
func (p *Publisher) upload(ctx context.Context, rel string) error {
	full := filepath.Join(p.opts.Dir, filepath.FromSlash(rel))
	info, err := os.Stat(full)
	if err != nil {
		// The file was renamed or rotated away between scan and stat.
		// Nothing to do; the next pass sees the truth.
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	version := version(info)

	p.mu.Lock()
	stored := p.done[rel]
	p.mu.Unlock()

	// A segment's bytes never change, so its version never changes and
	// it uploads once. A playlist is rewritten every segment, so its
	// version moves and it uploads again — which is exactly right.
	if stored == version {
		return nil
	}

	key := path.Join(p.opts.Prefix, rel)
	if err := p.opts.Uploader.PutFile(ctx, key, full, store.ContentType(key)); err != nil {
		// Deliberately not recorded as done: the next pass retries.
		return err
	}

	p.mu.Lock()
	p.done[rel] = version
	p.mu.Unlock()
	p.uploaded.Add(1)
	return nil
}

func version(info fs.FileInfo) string {
	return info.ModTime().UTC().Format(time.RFC3339Nano) + ":" + strconv.FormatInt(info.Size(), 10)
}

// Uploaded is how many objects have been stored.
func (p *Publisher) Uploaded() uint64 { return p.uploaded.Load() }

// Progress reports what is on disk: how many segments exist and when
// the newest appeared.
//
// It counts files, not uploads, on purpose. The encoder watchdog reads
// this, and a MinIO outage must not be diagnosed as a wedged encoder.
func (p *Publisher) Progress() (int, time.Time) {
	count, newest, err := ScanSegments(p.opts.Dir)
	if err != nil {
		p.opts.Log.Warn("could not scan for progress", "error", err)
	}
	return count, newest
}

// ScanSegments counts finished segments under dir and reports the
// newest modification time.
func ScanSegments(dir string) (int, time.Time, error) {
	var (
		count  int
		newest time.Time
	)
	err := filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".ts") {
			return nil
		}
		count++
		info, err := d.Info()
		if err != nil {
			return nil
		}
		if info.ModTime().After(newest) {
			newest = info.ModTime()
		}
		return nil
	})
	return count, newest, err
}
```

- [ ] **Step 4: Run the tests**

```bash
go test ./services/media/transcoder/internal/publisher/... -race -count=1 -v
```

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add services/media/transcoder/internal/publisher
git commit -m "feat(transcoder): publish output to MinIO, segments before playlists"
```

---

### Task 9: One session, fully isolated

**Files:**

- Create: `services/media/transcoder/internal/session/session.go`
- Test: `services/media/transcoder/internal/session/session_test.go`

**Interfaces:**

- Consumes: `packages/go/flv` (Task 3), `encoder` (Tasks 5–6), `publisher` (Task 8), `metrics` (Task 4).
- Produces:
  - `type session.Options struct { ID, ChannelSlug, WorkRoot, FFmpegBin string; Ladder []encoder.Rendition; SegmentDuration time.Duration; ListSize int; StallTimeout, RestartBackoff time.Duration; MaxRestarts int; Uploader publisher.Uploader; PollInterval time.Duration; Bucket, PublicBaseURL string; StartEncoder encoder.StartFunc; Log *slog.Logger }`
  - `type session.Summary struct { Renditions []string; FramesReceived, SegmentsUploaded uint64; EncoderRestarts uint32; PlaybackURL string }`
  - `func session.New(o Options) (*Session, error)`
  - `(*Session).Start(ctx) error`, `.Write(kind flv.TagType, timestampMS uint32, body []byte) error`, `.Close(ctx) (Summary, error)`, `.PlaybackURL() string`

**Spec §3.5, per-stream isolation:** each session gets its own process, temp directory, supervisor goroutine, publisher goroutine, and metric labels. One wedged encoder must be survivable by every other stream.

**The prelude includes the FLV file header, not just the sequence headers.** A restarted ffmpeg reads a brand-new stream from a brand-new stdin. Replaying only the codec configuration gives it tags with no container, and it exits immediately with a message about an invalid stream — which reads as a codec bug and is a framing one.

- [ ] **Step 1: Write the failing test**

Create `services/media/transcoder/internal/session/session_test.go`:

```go
package session_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/packages/go/flv"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/encoder"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/session"
)

// fakeEncoder records everything written to it, standing in for ffmpeg.
type fakeEncoder struct {
	mu      sync.Mutex
	written bytes.Buffer
	closed  bool
	exit    chan error
	once    sync.Once
}

func newFakeEncoder() *fakeEncoder { return &fakeEncoder{exit: make(chan error, 1)} }

func (f *fakeEncoder) Write(b []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.written.Write(b)
}

func (f *fakeEncoder) CloseInput() error {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	f.once.Do(func() { f.exit <- nil; close(f.exit) })
	return nil
}

func (f *fakeEncoder) Wait() error { return <-f.exit }

func (f *fakeEncoder) Kill() error {
	f.once.Do(func() { f.exit <- nil; close(f.exit) })
	return nil
}

func (f *fakeEncoder) bytesWritten() []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]byte(nil), f.written.Bytes()...)
}

type noopUploader struct{}

func (noopUploader) PutFile(context.Context, string, string, string) error { return nil }

func newSession(t *testing.T, enc **fakeEncoder) *session.Session {
	t.Helper()
	s, err := session.New(session.Options{
		ID:              "sess-1",
		ChannelSlug:     "demo",
		WorkRoot:        t.TempDir(),
		Ladder:          encoder.DefaultLadder(),
		SegmentDuration: 2 * time.Second,
		ListSize:        3,
		StallTimeout:    time.Hour, // the watchdog is Task 6's subject, not this one's
		RestartBackoff:  time.Millisecond,
		MaxRestarts:     2,
		Uploader:        noopUploader{},
		PollInterval:    50 * time.Millisecond,
		Bucket:          "dougtv-hls",
		PublicBaseURL:   "http://localhost:9000",
		StartEncoder: func(context.Context, int) (encoder.Process, error) {
			e := newFakeEncoder()
			*enc = e
			return e, nil
		},
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return s
}

func TestNewCreatesOneDirectoryPerRendition(t *testing.T) {
	root := t.TempDir()
	s, err := session.New(session.Options{
		ID: "sess-1", ChannelSlug: "demo", WorkRoot: root,
		Ladder: encoder.DefaultLadder(), SegmentDuration: 2 * time.Second, ListSize: 3,
		Uploader: noopUploader{}, Bucket: "dougtv-hls", PublicBaseURL: "http://localhost:9000",
		StartEncoder: func(context.Context, int) (encoder.Process, error) { return newFakeEncoder(), nil },
		Log:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { _, _ = s.Close(context.Background()) })

	for _, name := range []string{"1080p", "720p", "480p"} {
		// ffmpeg will not create the variant directories itself; a
		// missing one makes it fail on the first segment, minutes into
		// a broadcast that looked fine.
		if _, err := os.Stat(filepath.Join(s.Dir(), name)); err != nil {
			t.Errorf("rendition directory %s: %v", name, err)
		}
	}
}

func TestStartWritesTheFLVHeaderFirst(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	t.Cleanup(func() { _, _ = s.Close(context.Background()) })

	got := enc.bytesWritten()
	if !bytes.HasPrefix(got, flv.FileHeader(true, true)) {
		t.Fatalf("first bytes = %v, want the FLV file header", got[:min(13, len(got))])
	}
}

func TestWriteEncodesTags(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = s.Close(context.Background()) })

	body := []byte{0x17, 0x01, 0xAA, 0xBB}
	if err := s.Write(flv.TagVideo, 1234, body); err != nil {
		t.Fatalf("Write() error = %v", err)
	}

	want := flv.Tag(flv.TagVideo, 1234, body)
	if !bytes.Contains(enc.bytesWritten(), want) {
		t.Fatal("the encoded tag did not reach the encoder")
	}
}

func TestPreludeCarriesTheHeaderAndTheSequenceHeaders(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = s.Close(context.Background()) })

	videoConfig := []byte{0x17, 0x00, 0x01, 0x02}
	audioConfig := []byte{0xAF, 0x00, 0x12, 0x10}
	if err := s.Write(flv.TagVideo, 0, videoConfig); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(flv.TagAudio, 0, audioConfig); err != nil {
		t.Fatal(err)
	}

	prelude := s.Prelude()
	// A restarted ffmpeg reads a brand-new stream. Codec configuration
	// with no container in front of it makes it exit immediately.
	if !bytes.HasPrefix(prelude, flv.FileHeader(true, true)) {
		t.Error("prelude does not start with the FLV file header")
	}
	if !bytes.Contains(prelude, flv.Tag(flv.TagVideo, 0, videoConfig)) {
		t.Error("prelude is missing the video sequence header")
	}
	if !bytes.Contains(prelude, flv.Tag(flv.TagAudio, 0, audioConfig)) {
		t.Error("prelude is missing the audio sequence header")
	}
}

func TestCloseSummarisesTheSession(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(flv.TagVideo, 1, []byte{0x17, 0x01}); err != nil {
		t.Fatal(err)
	}

	summary, err := s.Close(ctx)
	if err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	if len(summary.Renditions) != 3 || summary.Renditions[0] != "1080p" {
		t.Errorf("Renditions = %v, want the three ladder names", summary.Renditions)
	}
	if summary.FramesReceived != 1 {
		t.Errorf("FramesReceived = %d, want 1", summary.FramesReceived)
	}
	if summary.PlaybackURL != "http://localhost:9000/dougtv-hls/live/demo/master.m3u8" {
		t.Errorf("PlaybackURL = %q", summary.PlaybackURL)
	}
	if !enc.closed {
		t.Error("Close() did not close the encoder's stdin, so its final segment was never flushed")
	}
}

func TestCloseRemovesTheWorkingDirectory(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)
	dir := s.Dir()

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// A pod that leaks a directory per broadcast fills its emptyDir and
	// starts failing days later, for reasons nobody connects to this.
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("work directory still exists after Close(): %v", err)
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	// Both the RPC's end and the server's shutdown can reach Close.
	if _, err := s.Close(ctx); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
}

func TestWriteAfterCloseIsRefused(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(flv.TagVideo, 1, []byte{0x17}); err == nil {
		t.Fatal("Write() succeeded after Close()")
	}
}

func TestNextSegmentNumberContinuesAfterARestart(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "1080p"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"seg_00000.ts", "seg_00001.ts", "seg_00007.ts"} {
		if err := os.WriteFile(filepath.Join(dir, "1080p", name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	// Reusing numbers overwrites segments a player may still be
	// fetching, which shows up as a corrupted frame rather than a 404.
	if got := session.NextSegmentNumber(dir, "1080p"); got != 8 {
		t.Fatalf("NextSegmentNumber = %d, want 8", got)
	}
	if got := session.NextSegmentNumber(dir, "720p"); got != 0 {
		t.Fatalf("NextSegmentNumber on an empty rendition = %d, want 0", got)
	}
}
```

- [ ] **Step 2: Run it and watch it fail**

```bash
go test ./services/media/transcoder/internal/session/... -v
```

Expected: FAIL — no such package.

- [ ] **Step 3: Write the session**

Create `services/media/transcoder/internal/session/session.go`:

```go
// Package session owns one publisher's transcode: its directory, its
// encoder, its publisher goroutine, and its summary.
//
// Everything here is per-session on purpose. One wedged encoder must be
// survivable by every other stream, which it only is if nothing is
// shared but the object store.
package session

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/douglasedward/dougtv/packages/go/flv"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/encoder"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/metrics"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/publisher"
)

// Options configures one session.
type Options struct {
	// ID is control's session id. It may be empty — session
	// bookkeeping fails open in ingest, so a live publisher can have
	// no row. It is used for the directory name and for logs, never
	// for the playback URL.
	ID          string
	ChannelSlug string

	WorkRoot  string
	FFmpegBin string

	Ladder          []encoder.Rendition
	SegmentDuration time.Duration
	ListSize        int

	StallTimeout   time.Duration
	RestartBackoff time.Duration
	MaxRestarts    int

	Uploader     publisher.Uploader
	PollInterval time.Duration

	Bucket        string
	PublicBaseURL string

	// StartEncoder is the seam tests substitute. Nil means the real
	// ffmpeg binary.
	StartEncoder encoder.StartFunc

	Log *slog.Logger
}

// Summary is what the media RPC returns when the stream ends.
type Summary struct {
	Renditions       []string
	FramesReceived   uint64
	SegmentsUploaded uint64
	EncoderRestarts  uint32
	PlaybackURL      string
}

// Session is one live transcode.
type Session struct {
	opts   Options
	dir    string
	prefix string

	sup   *encoder.Supervisor
	pub   *publisher.Publisher
	cache flv.Cache

	frames atomic.Uint64

	cancelPublisher context.CancelFunc
	publisherDone   chan struct{}

	mu      sync.Mutex
	started bool
	closed  bool
	summary Summary
}

// slugPattern keeps an attacker-controlled stream name out of the
// filesystem and out of object keys. The slug comes from control, but
// defence in depth is cheap here.
var slugPattern = regexp.MustCompile(`[^a-zA-Z0-9_-]+`)

// New creates the session's directory tree. It starts nothing.
func New(o Options) (*Session, error) {
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if len(o.Ladder) == 0 {
		o.Ladder = encoder.DefaultLadder()
	}
	if o.FFmpegBin == "" {
		o.FFmpegBin = "ffmpeg"
	}
	slug := slugPattern.ReplaceAllString(o.ChannelSlug, "-")
	if slug == "" {
		return nil, fmt.Errorf("session: channel slug is required")
	}

	id := slugPattern.ReplaceAllString(o.ID, "-")
	if id == "" {
		id = strconv.FormatInt(time.Now().UnixNano(), 36)
	}

	dir := filepath.Join(o.WorkRoot, slug+"-"+id)
	for _, r := range o.Ladder {
		// ffmpeg does not create the variant directories itself, and
		// discovers they are missing only when it writes its first
		// segment — two seconds into what looked like a healthy start.
		if err := os.MkdirAll(filepath.Join(dir, r.Name), 0o755); err != nil {
			return nil, fmt.Errorf("session: work dir: %w", err)
		}
	}

	s := &Session{
		opts:   o,
		dir:    dir,
		prefix: path.Join("live", slug),
	}
	s.pub = publisher.New(publisher.Options{
		Dir:      dir,
		Prefix:   s.prefix,
		Uploader: o.Uploader,
		Interval: o.PollInterval,
		Log:      o.Log.With("session", o.ID, "channel", slug),
	})
	return s, nil
}

// Dir is the session's working directory.
func (s *Session) Dir() string { return s.dir }

// PlaybackURL is the master playlist a player fetches.
//
// Keyed by channel, not by session: the player resolves a URL from a
// slug alone, and there is no VOD in this phase for an old session's
// playlist to be worth keeping.
func (s *Session) PlaybackURL() string {
	return strings.TrimSuffix(s.opts.PublicBaseURL, "/") + "/" +
		path.Join(s.opts.Bucket, s.prefix, "master.m3u8")
}

// Prelude is the byte sequence a freshly started encoder needs before
// it can decode anything: the FLV file header, then whatever sequence
// headers the publisher has sent.
func (s *Session) Prelude() []byte {
	out := flv.FileHeader(true, true)
	for _, e := range s.cache.Prelude() {
		out = flv.AppendTag(out, e.Type, e.TimestampMS, e.Body)
	}
	return out
}

// Start launches the encoder and the publisher.
func (s *Session) Start(ctx context.Context) error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return fmt.Errorf("session: already started")
	}
	s.started = true
	s.mu.Unlock()

	start := s.opts.StartEncoder
	if start == nil {
		start = encoder.FFmpegStarter(s.opts.FFmpegBin, s.ffmpegArgs, s.opts.Log)
	}

	s.sup = encoder.NewSupervisor(encoder.SupervisorOptions{
		Start:        start,
		Prelude:      s.Prelude,
		Progress:     s.pub.Progress,
		StallTimeout: s.opts.StallTimeout,
		Backoff:      s.opts.RestartBackoff,
		MaxRestarts:  s.opts.MaxRestarts,
		Log:          s.opts.Log.With("session", s.opts.ID),
	})
	if err := s.sup.Start(ctx); err != nil {
		return err
	}

	// The container header goes in before any tag, or ffmpeg has tags
	// with nothing to put them in.
	if _, err := s.sup.Write(flv.FileHeader(true, true)); err != nil {
		return fmt.Errorf("session: write flv header: %w", err)
	}

	// context.WithoutCancel: the publisher must outlive the RPC's
	// context so the final flush after a disconnect still uploads.
	pubCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	s.cancelPublisher = cancel
	s.publisherDone = make(chan struct{})
	go func() {
		defer close(s.publisherDone)
		s.pub.Run(pubCtx)
	}()

	if metrics.SessionsActive != nil {
		metrics.SessionsActive.Add(ctx, 1, metric.WithAttributes(attribute.String("channel", s.opts.ChannelSlug)))
	}
	return nil
}

// ffmpegArgs builds the argument list for attempt n. A restart appends
// to the existing playlist and continues the segment numbering.
func (s *Session) ffmpegArgs(restart int) []string {
	startNumber := 0
	if restart > 0 {
		startNumber = NextSegmentNumber(s.dir, s.opts.Ladder[0].Name)
	}
	return encoder.Args(encoder.Options{
		Ladder:          s.opts.Ladder,
		SegmentDuration: s.opts.SegmentDuration,
		ListSize:        s.opts.ListSize,
		OutDir:          s.dir,
		StartNumber:     startNumber,
		Resuming:        restart > 0,
	})
}

// Write encodes one frame as an FLV tag and hands it to the encoder.
//
// It blocks when the encoder is slow. That is the whole backpressure
// design: the block propagates through the gRPC receive loop into
// HTTP/2 flow control and lands in ingest's bounded pipeline, which is
// the one component with a drop policy.
func (s *Session) Write(kind flv.TagType, timestampMS uint32, body []byte) error {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return fmt.Errorf("session: closed")
	}

	s.cache.Observe(kind, timestampMS, body)

	if _, err := s.sup.Write(flv.Tag(kind, timestampMS, body)); err != nil {
		return fmt.Errorf("session: write frame: %w", err)
	}
	s.frames.Add(1)
	if metrics.FramesReceived != nil {
		metrics.FramesReceived.Add(context.Background(), 1,
			metric.WithAttributes(attribute.String("channel", s.opts.ChannelSlug)))
	}
	return nil
}

// Close flushes the encoder, uploads whatever it produced, and removes
// the working directory. Safe to call more than once: both the RPC and
// the server's shutdown path can reach it.
func (s *Session) Close(ctx context.Context) (Summary, error) {
	s.mu.Lock()
	if s.closed {
		summary := s.summary
		s.mu.Unlock()
		return summary, nil
	}
	s.closed = true
	s.mu.Unlock()

	var closeErr error
	if s.sup != nil {
		// Closing stdin first is what makes ffmpeg write its final
		// segment instead of abandoning it.
		closeErr = s.sup.Close(ctx)
	}

	// Stop the polling loop, then do one last pass by hand: the final
	// segment and playlist appear after ffmpeg exits, and the loop may
	// not have ticked since.
	if s.cancelPublisher != nil {
		s.cancelPublisher()
		<-s.publisherDone
	}
	if err := s.pub.Sync(ctx); err != nil {
		s.opts.Log.Warn("final publish pass failed", "error", err, "session", s.opts.ID)
	}

	summary := Summary{
		Renditions:       encoder.RenditionNames(s.opts.Ladder),
		FramesReceived:   s.frames.Load(),
		SegmentsUploaded: s.pub.Uploaded(),
		PlaybackURL:      s.PlaybackURL(),
	}
	if s.sup != nil {
		summary.EncoderRestarts = uint32(s.sup.Restarts())
	}

	s.mu.Lock()
	s.summary = summary
	s.mu.Unlock()

	if metrics.SessionsActive != nil {
		metrics.SessionsActive.Add(ctx, -1, metric.WithAttributes(attribute.String("channel", s.opts.ChannelSlug)))
	}

	// A pod that leaks a directory per broadcast fills its emptyDir and
	// starts failing days later, for reasons nobody connects to this.
	if err := os.RemoveAll(s.dir); err != nil {
		s.opts.Log.Warn("could not remove work dir", "dir", s.dir, "error", err)
	}
	return summary, closeErr
}

var segmentPattern = regexp.MustCompile(`^seg_(\d+)\.ts$`)

// NextSegmentNumber returns one past the highest segment index already
// written for a rendition.
//
// Restarting at zero would overwrite segments a player may still be
// fetching, which surfaces as a corrupted frame rather than a 404 and
// is correspondingly harder to trace.
func NextSegmentNumber(dir, rendition string) int {
	entries, err := os.ReadDir(filepath.Join(dir, rendition))
	if err != nil {
		return 0
	}

	highest := -1
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		m := segmentPattern.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		n, err := strconv.Atoi(m[1])
		if err != nil {
			continue
		}
		if n > highest {
			highest = n
		}
	}
	return highest + 1
}
```

- [ ] **Step 4: Run the tests**

```bash
go test ./services/media/transcoder/internal/session/... -race -count=1 -v
```

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add services/media/transcoder/internal/session
git commit -m "feat(transcoder): per-session encoder, publisher and summary"
```

---

### Task 10: The `IngestMedia` RPC, and `main` wired for real

**Files:**

- Create: `services/media/transcoder/internal/server/server.go`
- Test: `services/media/transcoder/internal/server/server_test.go`
- Modify: `services/media/transcoder/cmd/transcoder/main.go`

**Interfaces:**

- Consumes: `mediav1` (Task 1), `session` (Task 9), `store` (Task 7), `config` (Task 4).
- Produces:
  - `type server.Stream interface { Start(context.Context) error; Write(flv.TagType, uint32, []byte) error; Close(context.Context) (session.Summary, error) }`
  - `type server.Options struct { NewStream func(*mediav1.StreamOpen) (Stream, error); Log *slog.Logger }`
  - `func server.New(o Options) *Server` implementing `mediav1.MediaServiceServer`

**Protocol rules, enforced rather than assumed:** the first message must be `open`; a second `open` is `InvalidArgument`; a frame before `open` is `FailedPrecondition`. A stream that violates them is a client bug, and a server that tolerates client bugs makes them somebody else's mystery later.

- [ ] **Step 1: Write the failing test**

Create `services/media/transcoder/internal/server/server_test.go`:

```go
package server_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mediav1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/media/v1"
	"github.com/douglasedward/dougtv/packages/go/flv"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/server"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/session"
)

// fakeStream is a MediaService_IngestMediaServer that replays a
// scripted sequence of messages. No network, no bufconn — the interface
// is small enough to implement.
type fakeStream struct {
	mediav1.MediaService_IngestMediaServer

	msgs []*mediav1.IngestMediaRequest
	i    int
	sent *mediav1.IngestMediaResponse
	err  error
}

func (f *fakeStream) Recv() (*mediav1.IngestMediaRequest, error) {
	if f.err != nil {
		return nil, f.err
	}
	if f.i >= len(f.msgs) {
		return nil, io.EOF
	}
	m := f.msgs[f.i]
	f.i++
	return m, nil
}

func (f *fakeStream) SendAndClose(res *mediav1.IngestMediaResponse) error {
	f.sent = res
	return nil
}

func (f *fakeStream) Context() context.Context { return context.Background() }

type recordedWrite struct {
	kind flv.TagType
	ts   uint32
	body []byte
}

type fakeSession struct {
	started bool
	closed  bool
	writes  []recordedWrite
	writeErr error
}

func (s *fakeSession) Start(context.Context) error { s.started = true; return nil }

func (s *fakeSession) Write(kind flv.TagType, ts uint32, body []byte) error {
	if s.writeErr != nil {
		return s.writeErr
	}
	s.writes = append(s.writes, recordedWrite{kind, ts, body})
	return nil
}

func (s *fakeSession) Close(context.Context) (session.Summary, error) {
	s.closed = true
	return session.Summary{
		Renditions:     []string{"1080p", "720p", "480p"},
		FramesReceived: uint64(len(s.writes)),
		PlaybackURL:    "http://localhost:9000/dougtv-hls/live/demo/master.m3u8",
	}, nil
}

func open(slug string) *mediav1.IngestMediaRequest {
	return &mediav1.IngestMediaRequest{
		Payload: &mediav1.IngestMediaRequest_Open{
			Open: &mediav1.StreamOpen{SessionId: "sess-1", ChannelSlug: slug, ChannelId: "chan-1"},
		},
	}
}

func frame(kind mediav1.FrameKind, ts uint32, body []byte) *mediav1.IngestMediaRequest {
	return &mediav1.IngestMediaRequest{
		Payload: &mediav1.IngestMediaRequest_Frame{
			Frame: &mediav1.MediaFrame{Kind: kind, TimestampMs: ts, Payload: body},
		},
	}
}

func newServer(sess *fakeSession) *server.Server {
	return server.New(server.Options{
		NewStream: func(*mediav1.StreamOpen) (server.Stream, error) { return sess, nil },
		Log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func TestIngestMediaForwardsFrames(t *testing.T) {
	sess := &fakeSession{}
	stream := &fakeStream{msgs: []*mediav1.IngestMediaRequest{
		open("demo"),
		frame(mediav1.FrameKind_FRAME_KIND_METADATA, 0, []byte("onMetaData")),
		frame(mediav1.FrameKind_FRAME_KIND_VIDEO, 10, []byte{0x17, 0x00}),
		frame(mediav1.FrameKind_FRAME_KIND_AUDIO, 20, []byte{0xAF, 0x00}),
	}}

	if err := newServer(sess).IngestMedia(stream); err != nil {
		t.Fatalf("IngestMedia() error = %v", err)
	}

	if !sess.started {
		t.Error("the session was never started")
	}
	if len(sess.writes) != 3 {
		t.Fatalf("forwarded %d frames, want 3", len(sess.writes))
	}
	// The FLV tag types are what the encoder needs; the proto enum is
	// what the wire carries. This mapping is the only place they meet.
	wantKinds := []flv.TagType{flv.TagScript, flv.TagVideo, flv.TagAudio}
	for i, want := range wantKinds {
		if sess.writes[i].kind != want {
			t.Errorf("write %d kind = %d, want %d", i, sess.writes[i].kind, want)
		}
	}
	if sess.writes[1].ts != 10 {
		t.Errorf("timestamp = %d, want 10", sess.writes[1].ts)
	}
}

func TestIngestMediaReturnsTheSummary(t *testing.T) {
	sess := &fakeSession{}
	stream := &fakeStream{msgs: []*mediav1.IngestMediaRequest{
		open("demo"),
		frame(mediav1.FrameKind_FRAME_KIND_VIDEO, 1, []byte{0x17}),
	}}

	if err := newServer(sess).IngestMedia(stream); err != nil {
		t.Fatalf("IngestMedia() error = %v", err)
	}
	if !sess.closed {
		t.Error("the session was not closed when the stream ended")
	}
	if stream.sent == nil {
		t.Fatal("no summary was returned")
	}
	if len(stream.sent.GetRenditions()) != 3 {
		t.Errorf("renditions = %v, want three", stream.sent.GetRenditions())
	}
	if stream.sent.GetPlaybackUrl() == "" {
		t.Error("the summary carries no playback URL")
	}
}

func TestFirstMessageMustBeOpen(t *testing.T) {
	sess := &fakeSession{}
	stream := &fakeStream{msgs: []*mediav1.IngestMediaRequest{
		frame(mediav1.FrameKind_FRAME_KIND_VIDEO, 1, []byte{0x17}),
	}}

	err := newServer(sess).IngestMedia(stream)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("code = %s, want FailedPrecondition", status.Code(err))
	}
	if sess.started {
		t.Error("a session was created for a stream that never opened")
	}
}

func TestSecondOpenIsRefused(t *testing.T) {
	sess := &fakeSession{}
	stream := &fakeStream{msgs: []*mediav1.IngestMediaRequest{open("demo"), open("demo")}}

	err := newServer(sess).IngestMedia(stream)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %s, want InvalidArgument", status.Code(err))
	}
	if !sess.closed {
		t.Error("the session was left running after the stream was refused")
	}
}

func TestOpenWithoutASlugIsRefused(t *testing.T) {
	sess := &fakeSession{}
	stream := &fakeStream{msgs: []*mediav1.IngestMediaRequest{
		{Payload: &mediav1.IngestMediaRequest_Open{Open: &mediav1.StreamOpen{SessionId: "s"}}},
	}}

	// The slug is what the playback URL is built from. Without it there
	// is nowhere for the output to go.
	err := newServer(sess).IngestMedia(stream)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %s, want InvalidArgument", status.Code(err))
	}
}

func TestAWriteFailureEndsTheStream(t *testing.T) {
	sess := &fakeSession{writeErr: errors.New("encoder gone")}
	stream := &fakeStream{msgs: []*mediav1.IngestMediaRequest{
		open("demo"),
		frame(mediav1.FrameKind_FRAME_KIND_VIDEO, 1, []byte{0x17}),
	}}

	err := newServer(sess).IngestMedia(stream)
	if status.Code(err) != codes.Internal {
		t.Fatalf("code = %s, want Internal", status.Code(err))
	}
	// ingest treats this as its downstream failing and terminates the
	// RTMP session — spec §3.4, fail closed.
	if !sess.closed {
		t.Error("the session was not closed after a write failure")
	}
}
```

- [ ] **Step 2: Run it and watch it fail**

```bash
go test ./services/media/transcoder/internal/server/... -v
```

Expected: FAIL — no such package.

- [ ] **Step 3: Write the server**

Create `services/media/transcoder/internal/server/server.go`:

```go
// Package server implements the media RPC.
package server

import (
	"context"
	"errors"
	"io"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/douglasedward/dougtv/packages/go/flv"
	mediav1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/media/v1"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/session"
)

// Stream is the part of a session this package drives. Narrow on
// purpose: it is the seam tests substitute.
type Stream interface {
	Start(ctx context.Context) error
	Write(kind flv.TagType, timestampMS uint32, body []byte) error
	Close(ctx context.Context) (session.Summary, error)
}

// Options configures the server.
type Options struct {
	NewStream func(open *mediav1.StreamOpen) (Stream, error)
	Log       *slog.Logger
}

// Server implements mediav1.MediaServiceServer.
type Server struct {
	mediav1.UnimplementedMediaServiceServer
	opts Options
}

// New returns a server.
func New(o Options) *Server {
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &Server{opts: o}
}

// IngestMedia receives one publisher's frames.
//
// The receive loop writes to ffmpeg synchronously and never buffers.
// When the encoder is slow this blocks, we stop calling Recv, the
// HTTP/2 receive window fills, ingest's Send blocks, and ingest's
// bounded pipeline starts dropping to the next keyframe. That chain is
// the design: exactly one component decides what to discard, and it is
// the one closest to the publisher.
func (s *Server) IngestMedia(stream mediav1.MediaService_IngestMediaServer) error {
	ctx := stream.Context()

	var (
		live Stream
		slug string
	)
	defer func() {
		if live != nil {
			// context.WithoutCancel: the RPC's context is already dead
			// by the time a disconnect brings us here, and the final
			// flush and upload still have to happen.
			if _, err := live.Close(context.WithoutCancel(ctx)); err != nil {
				s.opts.Log.Warn("session close failed", "error", err, "channel", slug)
			}
		}
	}()

	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			// The publisher went away mid-stream. Not an error worth
			// reporting as one — the deferred Close still flushes.
			s.opts.Log.Info("media stream ended", "error", err, "channel", slug)
			return nil
		}

		switch payload := msg.GetPayload().(type) {
		case *mediav1.IngestMediaRequest_Open:
			if live != nil {
				return status.Error(codes.InvalidArgument, "stream already opened")
			}
			open := payload.Open
			if open.GetChannelSlug() == "" {
				return status.Error(codes.InvalidArgument, "channel_slug is required")
			}
			slug = open.GetChannelSlug()

			live, err = s.opts.NewStream(open)
			if err != nil {
				s.opts.Log.Error("could not create session", "error", err, "channel", slug)
				return status.Error(codes.Internal, "could not start transcode")
			}
			if err := live.Start(ctx); err != nil {
				s.opts.Log.Error("could not start session", "error", err, "channel", slug)
				return status.Error(codes.Internal, "could not start transcode")
			}
			s.opts.Log.Info("transcoding", "channel", slug, "session", open.GetSessionId(),
				"ingest_node", open.GetIngestNode())

		case *mediav1.IngestMediaRequest_Frame:
			if live == nil {
				return status.Error(codes.FailedPrecondition, "media before open")
			}
			f := payload.Frame
			kind, ok := tagType(f.GetKind())
			if !ok {
				// An unknown kind is a contract mismatch, not a reason
				// to end a broadcast. Skip it and keep going.
				s.opts.Log.Warn("unknown frame kind", "kind", f.GetKind(), "channel", slug)
				continue
			}
			if err := live.Write(kind, f.GetTimestampMs(), f.GetPayload()); err != nil {
				s.opts.Log.Error("could not write frame", "error", err, "channel", slug)
				return status.Error(codes.Internal, "transcode failed")
			}

		default:
			return status.Error(codes.InvalidArgument, "empty payload")
		}
	}

	if live == nil {
		return status.Error(codes.FailedPrecondition, "stream closed without opening")
	}

	summary, err := live.Close(context.WithoutCancel(ctx))
	live = nil // the deferred Close has nothing left to do
	if err != nil {
		s.opts.Log.Warn("session close reported an error", "error", err, "channel", slug)
	}

	return stream.SendAndClose(&mediav1.IngestMediaResponse{
		Renditions:       summary.Renditions,
		FramesReceived:   summary.FramesReceived,
		SegmentsUploaded: summary.SegmentsUploaded,
		EncoderRestarts:  summary.EncoderRestarts,
		PlaybackUrl:      summary.PlaybackURL,
	})
}

// tagType maps the wire enum to FLV's tag types. The only place the two
// vocabularies meet.
func tagType(k mediav1.FrameKind) (flv.TagType, bool) {
	switch k {
	case mediav1.FrameKind_FRAME_KIND_AUDIO:
		return flv.TagAudio, true
	case mediav1.FrameKind_FRAME_KIND_VIDEO:
		return flv.TagVideo, true
	case mediav1.FrameKind_FRAME_KIND_METADATA:
		return flv.TagScript, true
	default:
		return 0, false
	}
}
```

- [ ] **Step 4: Run the server tests**

```bash
go test ./services/media/transcoder/internal/server/... -race -count=1 -v
```

Expected: PASS.

- [ ] **Step 5: Wire `main.go`**

In `services/media/transcoder/cmd/transcoder/main.go`, replace the comment `// Task 10 registers MediaService here.` with the real wiring, and add the imports it needs:

```go
	// 4a. Object store. New() does not contact MinIO, so an
	//     unreachable bucket does not stop the service from starting —
	//     it makes uploads fail and sessions end, which is visible.
	uploader, err := store.New(store.Config{
		Endpoint:  cfg.MinIOEndpoint,
		AccessKey: cfg.MinIOAccessKey,
		SecretKey: cfg.MinIOSecretKey,
		Bucket:    cfg.MinIOBucket,
		UseSSL:    cfg.MinIOUseSSL,
		Timeout:   cfg.UploadTimeout,
	})
	if err != nil {
		return err
	}

	mediaSrv := server.New(server.Options{
		NewStream: func(open *mediav1.StreamOpen) (server.Stream, error) {
			return session.New(session.Options{
				ID:              open.GetSessionId(),
				ChannelSlug:     open.GetChannelSlug(),
				WorkRoot:        cfg.WorkDir,
				FFmpegBin:       cfg.FFmpegBin,
				Ladder:          encoder.DefaultLadder(),
				SegmentDuration: cfg.SegmentDuration,
				ListSize:        cfg.HLSListSize,
				StallTimeout:    cfg.StallTimeout,
				RestartBackoff:  cfg.RestartBackoff,
				MaxRestarts:     cfg.MaxRestarts,
				Uploader:        uploader,
				PollInterval:    cfg.UploadPollInterval,
				Bucket:          cfg.MinIOBucket,
				PublicBaseURL:   cfg.PublicBaseURL,
				Log:             slog.Default(),
			})
		},
		Log: slog.Default(),
	})
	mediav1.RegisterMediaServiceServer(grpcSrv, mediaSrv)
```

Imports to add:

```go
	mediav1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/media/v1"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/encoder"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/server"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/session"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/store"
```

Note the type mismatch you will hit: `session.New` returns `(*session.Session, error)`, and `NewStream` wants `(server.Stream, error)`. Go does not convert that automatically in a return statement of this shape — wrap it:

```go
			s, err := session.New(session.Options{ /* as above */ })
			if err != nil {
				return nil, err
			}
			return s, nil
```

- [ ] **Step 6: Build and run the whole service**

```bash
go build ./services/media/transcoder/...
go vet ./services/media/transcoder/...
MINIO_ACCESS_KEY=dougtv MINIO_SECRET_KEY=dougtv-secret \
  WORK_DIR=/tmp/transcode-dev go run ./services/media/transcoder/cmd/transcoder &
sleep 2
curl -fsS localhost:8080/readyz; echo
kill %1
```

Expected: readiness `ok`, then `stopped cleanly`.

- [ ] **Step 7: Commit**

```bash
git add services/media/transcoder
git commit -m "feat(transcoder): the IngestMedia RPC and full service wiring"
```

---

### Task 11: `transcoder`'s image, manifests and make targets

**Files:**

- Create: `services/media/transcoder/Dockerfile`
- Create: `infra/k8s/services/transcoder/{deployment,service,kustomization}.yaml`
- Modify: `Makefile`
- Modify: `.env.example`

**Interfaces:**

- Consumes: the built binary.
- Produces: `k3d-dougtv-registry:5000/transcoder:dev`, a `transcoder` Service on 50052, and `make run-transcoder` / `make deploy-transcoder`.

**This is deviation 1 in practice.** Alpine rather than distroless because the service executes ffmpeg. Everything else about the posture is unchanged: numeric non-root user, read-only root filesystem, all capabilities dropped, an `emptyDir` for the work directory.

- [ ] **Step 1: Write the Dockerfile**

Create `services/media/transcoder/Dockerfile`:

```dockerfile
# syntax=docker/dockerfile:1
FROM golang:1.26-alpine AS builder
WORKDIR /src

# Dependency layer — cached until go.mod/go.sum change.
COPY go.mod go.sum ./
RUN go mod download

# Source layers, narrowest first.
COPY packages/go ./packages/go
COPY packages/proto/gen/go ./packages/proto/gen/go
COPY services/media/transcoder ./services/media/transcoder

ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags="-s -w" \
      -o /out/transcoder \
      ./services/media/transcoder/cmd/transcoder

# Not distroless, unlike every other Go service here: this one executes
# ffmpeg, and distroless/static has no ffmpeg, no dynamic loader and no
# shell. The alternative — a third-party static ffmpeg, or building it
# from source in CI — is more surface to trust, not less.
FROM alpine:3.21
RUN apk add --no-cache ffmpeg
COPY --from=builder /out/transcoder /usr/local/bin/transcoder
# Numeric, not a name: with runAsNonRoot the kubelet must verify the
# user is non-root before starting the container and cannot resolve
# names from the image's /etc/passwd. 65532 matches the distroless
# nonroot uid the other Go services use.
USER 65532:65532
EXPOSE 8080 50052
ENTRYPOINT ["/usr/local/bin/transcoder"]
```

- [ ] **Step 2: Build it and check what you got**

```bash
docker build -f services/media/transcoder/Dockerfile -t transcoder:probe .
docker run --rm --entrypoint ffmpeg transcoder:probe -version | head -1
docker run --rm --entrypoint id transcoder:probe
docker image inspect transcoder:probe --format '{{.Size}}' | awk '{print $1/1024/1024 " MB"}'
```

Expected: an ffmpeg version line, `uid=65532 gid=65532`, and a size in the 150–250 MB range — an order of magnitude above the 26 MB Go images, and entirely ffmpeg. Record the number; it goes in the results doc as the cost of deviation 1.

Do this when the observability stack is **not** running. See the Global Constraints.

- [ ] **Step 3: Write the manifests**

Create `infra/k8s/services/transcoder/deployment.yaml`:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: transcoder
  namespace: dougtv
  labels:
    app.kubernetes.io/name: transcoder
    app.kubernetes.io/part-of: dougtv
spec:
  # One replica in Phase 1b. A media stream is pinned to whichever pod
  # accepted it, and there is no scheduling story yet — two replicas
  # would only make which pod encodes a coin toss.
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: transcoder
  template:
    metadata:
      labels:
        app.kubernetes.io/name: transcoder
    spec:
      # Matches ingest: a live broadcast is given time to end rather
      # than being cut off. SHUTDOWN_TIMEOUT stays below this.
      terminationGracePeriodSeconds: 75
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: transcoder
          image: k3d-dougtv-registry:5000/transcoder:dev
          imagePullPolicy: IfNotPresent
          ports:
            - name: grpc
              containerPort: 50052
            - name: http
              containerPort: 8080
          envFrom:
            - secretRef:
                name: minio-credentials
          env:
            - name: PORT
              value: '8080'
            - name: GRPC_PORT
              value: '50052'
            - name: SHUTDOWN_TIMEOUT
              value: '60s'
            - name: DRAIN_DELAY
              value: '5s'
            - name: WORK_DIR
              value: '/work'
            - name: SEGMENT_DURATION
              value: '2s'
            - name: HLS_LIST_SIZE
              value: '3'
            - name: ENCODER_STALL_TIMEOUT
              value: '6s'
            - name: ENCODER_MAX_RESTARTS
              value: '3'
            - name: UPLOAD_POLL_INTERVAL
              value: '200ms'
            # What the browser is told to fetch. The in-cluster service
            # name does not resolve from a laptop, so this is the
            # port-forwarded address in local runs.
            - name: MINIO_PUBLIC_BASE_URL
              value: 'http://localhost:9000'
            - name: SERVICE_VERSION
              value: 'dev'
            - name: ENVIRONMENT
              value: 'local'
            - name: OTEL_EXPORTER_OTLP_ENDPOINT
              value: 'otel-collector-opentelemetry-collector.observability.svc.cluster.local:4317'
            - name: OTEL_TRACES_SAMPLER_ARG
              value: '1.0'
          volumeMounts:
            - name: work
              mountPath: /work
          livenessProbe:
            httpGet:
              path: /healthz
              port: http
            initialDelaySeconds: 2
            periodSeconds: 10
            timeoutSeconds: 2
          readinessProbe:
            httpGet:
              path: /readyz
              port: http
            initialDelaySeconds: 1
            periodSeconds: 5
            timeoutSeconds: 2
          resources:
            requests:
              # Three x264 encodes is the heaviest workload this project
              # runs. The request is honest about that; the limit is
              # what keeps one stream from starving the node.
              cpu: 500m
              memory: 512Mi
            limits:
              cpu: '3'
              memory: 2Gi
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ['ALL']
      volumes:
        # ffmpeg needs somewhere writable, and the root filesystem is
        # read-only by policy.
        - name: work
          emptyDir:
            sizeLimit: 2Gi
```

Create `infra/k8s/services/transcoder/service.yaml`:

```yaml
apiVersion: v1
kind: Service
metadata:
  name: transcoder
  namespace: dougtv
  labels:
    app.kubernetes.io/name: transcoder
spec:
  selector:
    app.kubernetes.io/name: transcoder
  ports:
    - name: grpc
      port: 50052
      targetPort: grpc
    - name: http
      port: 8080
      targetPort: http
```

Create `infra/k8s/services/transcoder/kustomization.yaml`:

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: dougtv
resources:
  - deployment.yaml
  - service.yaml
```

- [ ] **Step 4: Point `ingest` at it**

In `infra/k8s/services/ingest/deployment.yaml`, add to the container's `env:` list:

```yaml
- name: TRANSCODER_GRPC_ADDR
  value: 'transcoder.dougtv.svc.cluster.local:50052'
- name: TRANSCODER_CONNECT_TIMEOUT
  value: '2s'
- name: TRANSCODER_RETRY_WINDOW
  value: '2s'
```

These are read by the config change in Task 13; setting them now keeps the manifest and the code in the same shape.

- [ ] **Step 5: Validate**

```bash
kubectl kustomize infra/k8s/services/transcoder >/dev/null && echo OK
kubectl kustomize infra/k8s/services/ingest >/dev/null && echo OK
```

Expected: `OK` twice.

- [ ] **Step 6: Add the make targets**

In the `Makefile`, add `run-transcoder` and `deploy-transcoder` to `.PHONY`, and the targets themselves:

```make
run-transcoder: ## Run transcoder natively against local MinIO
	MINIO_ENDPOINT=localhost:9000 \
	MINIO_ACCESS_KEY=dougtv \
	MINIO_SECRET_KEY=dougtv-secret \
	MINIO_BUCKET=dougtv-hls \
	MINIO_PUBLIC_BASE_URL=http://localhost:9000 \
	WORK_DIR=$${TMPDIR:-/tmp}/dougtv-transcode \
	go run ./services/media/transcoder/cmd/transcoder

deploy-transcoder: ## Build, import and deploy transcoder
	docker build -f services/media/transcoder/Dockerfile -t $(REGISTRY)/transcoder:dev .
	k3d image import $(REGISTRY)/transcoder:dev -c $(CLUSTER)
	kubectl apply -k infra/k8s/services/transcoder
	# The tag never changes, so `apply` alone is a no-op and the pods keep
	# running the previously imported image. Force them to re-create.
	kubectl -n dougtv rollout restart deploy/transcoder
	kubectl -n dougtv rollout status deploy/transcoder --timeout=120s
```

Also extend `deploy-control` so MinIO and its bucket come up with the base. `infra/k8s/base` already contains `minio.yaml` after Task 2, so the existing `kubectl apply -k infra/k8s/base` line creates all of it; what is missing is waiting for it. Insert immediately after the existing `kubectl -n dougtv rollout status deploy/postgres` line:

```make
	kubectl -n dougtv rollout status deploy/minio --timeout=120s
	# A completed Job is immutable, so `apply` over it fails rather than
	# re-running. Delete and recreate — the same reason control-migrate is.
	kubectl -n dougtv delete job minio-init --ignore-not-found
	kubectl apply -f infra/k8s/base/minio.yaml
	kubectl -n dougtv wait --for=condition=complete job/minio-init --timeout=120s
```

- [ ] **Step 7: Record the new configuration**

Append to `.env.example`:

```bash
# ---- transcoder ----
GRPC_PORT=50052
WORK_DIR=/tmp/dougtv-transcode
FFMPEG_BIN=ffmpeg
SEGMENT_DURATION=2s
HLS_LIST_SIZE=3
# Three segment durations. A watchdog that fires faster than a segment
# can be produced restarts a healthy encoder forever.
ENCODER_STALL_TIMEOUT=6s
ENCODER_MAX_RESTARTS=3
ENCODER_RESTART_BACKOFF=2s
# How often the publisher scans ffmpeg's output. Lands directly in the
# latency breakdown.
UPLOAD_POLL_INTERVAL=200ms
UPLOAD_TIMEOUT=5s

# ---- ingest -> transcoder ----
TRANSCODER_GRPC_ADDR=localhost:50052
TRANSCODER_CONNECT_TIMEOUT=2s
# One retry inside this window, then the RTMP session is terminated.
# Buffering live video through a transcoder outage accumulates frames
# nobody will watch.
TRANSCODER_RETRY_WINDOW=2s
```

- [ ] **Step 8: Commit**

```bash
git add services/media/transcoder/Dockerfile infra/k8s Makefile .env.example
git commit -m "feat(infra): transcoder image, manifests and deploy targets"
```

---

# Part C — `ingest` talks to `transcoder`

The seam Phase 1a left behind gets its real implementation. Nothing in `internal/rtmp` changes shape: `Options.NewSink` was designed for exactly this.

### Task 12: The transcoder sink — one retry, then fail closed

**Files:**

- Create: `services/edge/ingest/internal/transcoder/sink.go`
- Test: `services/edge/ingest/internal/transcoder/sink_test.go`
- Modify: `services/edge/ingest/internal/metrics/metrics.go`

**Interfaces:**

- Consumes: `mediav1` (Task 1), `packages/go/flv` (Task 3), `pipeline` (Phase 1a).
- Produces:
  - `type transcoder.Options struct { Client mediav1.MediaServiceClient; Open *mediav1.StreamOpen; ConnectTimeout, RetryWindow time.Duration; Log *slog.Logger }`
  - `func transcoder.NewSink(o Options) *Sink` implementing `pipeline.Sink`
  - `(*Sink).Renditions() []string`, `.Summary() *mediav1.IngestMediaResponse`
  - `metrics.DownstreamReconnects`, `metrics.DownstreamFailures` instruments

**Spec §3.4 is the whole design here.** If the stream breaks, retry once inside `RetryWindow`. If that fails, return an error — the pipeline records it, `conn.run` sees `pipe.Err()`, and the RTMP session ends with `downstream_failure`. Buffering live video through a transcoder outage accumulates frames nobody will watch, and delivering them late is worse than not delivering them.

**A reconnected stream starts with a replay.** The new transcoder session gets a fresh ffmpeg, which needs the sequence headers the publisher sent minutes ago and will never send again.

- [ ] **Step 1: Add the instruments**

In `services/edge/ingest/internal/metrics/metrics.go`, add to the `var` block:

```go
	// DownstreamReconnects counts media streams re-established after a
	// break. Non-zero means some viewer saw a discontinuity.
	DownstreamReconnects metric.Int64Counter

	// DownstreamFailures counts sessions ended because the transcoder
	// could not be reached even after the retry.
	DownstreamFailures metric.Int64Counter
```

and to `Init`, before the final `return nil`:

```go
	if DownstreamReconnects, err = meter.Int64Counter(
		"ingest_downstream_reconnects",
		metric.WithDescription("Media streams re-established after a break"),
	); err != nil {
		return err
	}
	if DownstreamFailures, err = meter.Int64Counter(
		"ingest_downstream_failures",
		metric.WithDescription("Sessions ended because the transcoder was unreachable"),
	); err != nil {
		return err
	}
```

- [ ] **Step 2: Write the failing test**

Create `services/edge/ingest/internal/transcoder/sink_test.go`:

```go
package transcoder_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	mediav1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/media/v1"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/pipeline"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/transcoder"
)

// fakeClientStream implements the client side of IngestMedia. Only the
// methods the sink uses are real; the rest come from the embedded
// interface and would panic if called, which is the point.
type fakeClientStream struct {
	mediav1.MediaService_IngestMediaClient

	mu       sync.Mutex
	sent     []*mediav1.IngestMediaRequest
	sendErr  error
	closeRes *mediav1.IngestMediaResponse
	closeErr error
}

func (f *fakeClientStream) Send(m *mediav1.IngestMediaRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sendErr != nil {
		return f.sendErr
	}
	f.sent = append(f.sent, m)
	return nil
}

func (f *fakeClientStream) CloseAndRecv() (*mediav1.IngestMediaResponse, error) {
	if f.closeErr != nil {
		return nil, f.closeErr
	}
	if f.closeRes != nil {
		return f.closeRes, nil
	}
	return &mediav1.IngestMediaResponse{Renditions: []string{"1080p", "720p", "480p"}}, nil
}

func (f *fakeClientStream) messages() []*mediav1.IngestMediaRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*mediav1.IngestMediaRequest(nil), f.sent...)
}

// fakeClient hands out streams in a scripted order.
type fakeClient struct {
	mediav1.MediaServiceClient

	mu      sync.Mutex
	streams []*fakeClientStream
	opened  int
	openErr error
}

func (c *fakeClient) IngestMedia(context.Context, ...grpc.CallOption) (mediav1.MediaService_IngestMediaClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.openErr != nil {
		return nil, c.openErr
	}
	if c.opened >= len(c.streams) {
		return nil, errors.New("no more scripted streams")
	}
	s := c.streams[c.opened]
	c.opened++
	return s, nil
}

func (c *fakeClient) openCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opened
}

func newSink(client mediav1.MediaServiceClient) *transcoder.Sink {
	return transcoder.NewSink(transcoder.Options{
		Client: client,
		Open: &mediav1.StreamOpen{
			SessionId: "sess-1", ChannelId: "chan-1", ChannelSlug: "demo", IngestNode: "node-1",
		},
		ConnectTimeout: 100 * time.Millisecond,
		RetryWindow:    100 * time.Millisecond,
		Log:            slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func videoFrame(keyframe bool, body []byte) pipeline.Frame {
	return pipeline.Frame{Kind: pipeline.KindVideo, Timestamp: 10, Keyframe: keyframe, Payload: body}
}

func TestFirstWriteOpensTheStreamWithMetadata(t *testing.T) {
	stream := &fakeClientStream{}
	client := &fakeClient{streams: []*fakeClientStream{stream}}
	s := newSink(client)

	if err := s.Write(context.Background(), videoFrame(true, []byte{0x17, 0x01})); err != nil {
		t.Fatalf("Write() error = %v", err)
	}

	msgs := stream.messages()
	if len(msgs) != 2 {
		t.Fatalf("sent %d messages, want open + frame", len(msgs))
	}
	open := msgs[0].GetOpen()
	if open == nil {
		t.Fatal("the first message was not the open")
	}
	if open.GetChannelSlug() != "demo" || open.GetSessionId() != "sess-1" {
		t.Errorf("open = %+v", open)
	}
	if msgs[1].GetFrame().GetKind() != mediav1.FrameKind_FRAME_KIND_VIDEO {
		t.Errorf("frame kind = %v", msgs[1].GetFrame().GetKind())
	}
	if !msgs[1].GetFrame().GetKeyframe() {
		t.Error("the keyframe flag was not carried through")
	}
}

func TestASendFailureReconnectsOnceAndReplaysHeaders(t *testing.T) {
	broken := &fakeClientStream{}
	fresh := &fakeClientStream{}
	client := &fakeClient{streams: []*fakeClientStream{broken, fresh}}
	s := newSink(client)

	ctx := context.Background()
	// Sequence headers first, exactly as a publisher sends them.
	if err := s.Write(ctx, pipeline.Frame{Kind: pipeline.KindMetadata, Payload: []byte("onMetaData")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(ctx, videoFrame(true, []byte{0x17, 0x00, 0x01})); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(ctx, pipeline.Frame{Kind: pipeline.KindAudio, Payload: []byte{0xAF, 0x00, 0x12}}); err != nil {
		t.Fatal(err)
	}

	broken.mu.Lock()
	broken.sendErr = errors.New("transport is closing")
	broken.mu.Unlock()

	if err := s.Write(ctx, videoFrame(false, []byte{0x27, 0x01})); err != nil {
		t.Fatalf("Write() after a break error = %v — the first failure must be retried", err)
	}
	if client.openCount() != 2 {
		t.Fatalf("streams opened = %d, want 2", client.openCount())
	}

	msgs := fresh.messages()
	if msgs[0].GetOpen() == nil {
		t.Fatal("the reconnected stream did not open")
	}
	// A fresh transcoder session means a fresh ffmpeg. Without the
	// replayed headers it produces nothing and reports no error.
	var kinds []mediav1.FrameKind
	for _, m := range msgs[1:] {
		kinds = append(kinds, m.GetFrame().GetKind())
	}
	want := []mediav1.FrameKind{
		mediav1.FrameKind_FRAME_KIND_METADATA,
		mediav1.FrameKind_FRAME_KIND_VIDEO,
		mediav1.FrameKind_FRAME_KIND_AUDIO,
		mediav1.FrameKind_FRAME_KIND_VIDEO, // the frame that triggered the retry
	}
	if len(kinds) != len(want) {
		t.Fatalf("replayed %v, want %v", kinds, want)
	}
	for i := range want {
		if kinds[i] != want[i] {
			t.Fatalf("replayed %v, want %v", kinds, want)
		}
	}
}

func TestASecondFailureFailsClosed(t *testing.T) {
	first := &fakeClientStream{sendErr: errors.New("gone")}
	second := &fakeClientStream{sendErr: errors.New("still gone")}
	client := &fakeClient{streams: []*fakeClientStream{first, second}}
	s := newSink(client)

	err := s.Write(context.Background(), videoFrame(true, []byte{0x17, 0x01}))
	if err == nil {
		t.Fatal("Write() succeeded despite both attempts failing")
	}
	// The pipeline records this, conn.run sees pipe.Err(), and the RTMP
	// session ends with downstream_failure. Buffering through an
	// outage would accumulate frames nobody will watch.
	if !errors.Is(err, transcoder.ErrDownstream) {
		t.Fatalf("error = %v, want ErrDownstream", err)
	}
}

func TestRetryHappensOncePerSession(t *testing.T) {
	first := &fakeClientStream{}
	second := &fakeClientStream{}
	client := &fakeClient{streams: []*fakeClientStream{first, second}}
	s := newSink(client)

	ctx := context.Background()
	if err := s.Write(ctx, videoFrame(true, []byte{0x17, 0x00})); err != nil {
		t.Fatal(err)
	}

	first.mu.Lock()
	first.sendErr = errors.New("break one")
	first.mu.Unlock()
	if err := s.Write(ctx, videoFrame(false, []byte{0x27, 0x01})); err != nil {
		t.Fatalf("the first break should have been retried: %v", err)
	}

	second.mu.Lock()
	second.sendErr = errors.New("break two")
	second.mu.Unlock()
	// A stream that breaks repeatedly is not a blip. Retrying forever
	// would hide a broken transcoder behind a stuttering broadcast.
	if err := s.Write(ctx, videoFrame(false, []byte{0x27, 0x01})); err == nil {
		t.Fatal("a second break was retried; the budget is one per session")
	}
}

func TestOpenFailureFailsClosed(t *testing.T) {
	client := &fakeClient{openErr: errors.New("connection refused")}
	s := newSink(client)

	if err := s.Write(context.Background(), videoFrame(true, []byte{0x17})); err == nil {
		t.Fatal("Write() succeeded with no transcoder to write to")
	}
}

func TestCloseReturnsTheSummary(t *testing.T) {
	stream := &fakeClientStream{closeRes: &mediav1.IngestMediaResponse{
		Renditions:  []string{"1080p", "720p"},
		PlaybackUrl: "http://localhost:9000/dougtv-hls/live/demo/master.m3u8",
	}}
	client := &fakeClient{streams: []*fakeClientStream{stream}}
	s := newSink(client)

	ctx := context.Background()
	if err := s.Write(ctx, videoFrame(true, []byte{0x17})); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	if got := s.Renditions(); len(got) != 2 || got[0] != "1080p" {
		t.Fatalf("Renditions() = %v", got)
	}
}

func TestCloseWithoutAStreamIsHarmless(t *testing.T) {
	client := &fakeClient{}
	s := newSink(client)

	// A publish that was rejected, or one that never sent a frame,
	// still reaches Close through the pipeline's teardown.
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if got := s.Renditions(); len(got) != 0 {
		t.Fatalf("Renditions() = %v, want empty", got)
	}
}
```

- [ ] **Step 3: Run it and watch it fail**

```bash
go test ./services/edge/ingest/internal/transcoder/... -v
```

Expected: FAIL — no such package.

- [ ] **Step 4: Write the sink**

Create `services/edge/ingest/internal/transcoder/sink.go`:

```go
// Package transcoder is ingest's client for the media RPC.
//
// The failure direction is spec §3.4: one retry inside a short window,
// then terminate the RTMP session. Buffering live video through a
// transcoder outage accumulates frames nobody will watch, and
// delivering them late is worse than not delivering them at all.
package transcoder

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/douglasedward/dougtv/packages/go/flv"
	mediav1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/media/v1"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/metrics"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/pipeline"
)

// ErrDownstream means the transcoder could not be reached, including
// after the one permitted retry. The caller ends the session.
var ErrDownstream = errors.New("transcoder: downstream unavailable")

// Options configures one session's sink.
type Options struct {
	Client mediav1.MediaServiceClient

	// Open is the first message on every stream this sink establishes,
	// including a re-established one.
	Open *mediav1.StreamOpen

	// ConnectTimeout bounds establishing the stream.
	ConnectTimeout time.Duration

	// RetryWindow bounds the single reconnection attempt.
	RetryWindow time.Duration

	Log *slog.Logger
}

// Sink streams frames to transcoder. It satisfies pipeline.Sink.
type Sink struct {
	opts Options

	// The pipeline calls Write from exactly one goroutine and Close
	// from another, so the stream pointer and the summary are guarded.
	mu      sync.Mutex
	stream  mediav1.MediaService_IngestMediaClient
	retried bool
	closed  bool
	summary *mediav1.IngestMediaResponse

	// cache holds the sequence headers, so a re-established stream can
	// replay them. A fresh transcoder session means a fresh ffmpeg, and
	// the publisher sent its headers once, minutes ago.
	cache flv.Cache
}

// NewSink returns a sink that has not connected to anything. Opening is
// deferred to the first frame so constructing one cannot fail.
func NewSink(o Options) *Sink {
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if o.ConnectTimeout <= 0 {
		o.ConnectTimeout = 2 * time.Second
	}
	if o.RetryWindow <= 0 {
		o.RetryWindow = 2 * time.Second
	}
	return &Sink{opts: o}
}

// Write sends one frame, opening or re-opening the stream as needed.
func (s *Sink) Write(ctx context.Context, f pipeline.Frame) error {
	kind, ok := frameKind(f.Kind)
	if !ok {
		return nil // nothing downstream can do with it
	}
	s.cache.Observe(tagType(f.Kind), f.Timestamp, f.Payload)

	stream, err := s.ensure(ctx)
	if err != nil {
		return err
	}

	msg := &mediav1.IngestMediaRequest{
		Payload: &mediav1.IngestMediaRequest_Frame{
			Frame: &mediav1.MediaFrame{
				Kind:        kind,
				TimestampMs: f.Timestamp,
				Keyframe:    f.Keyframe,
				Payload:     f.Payload,
			},
		},
	}

	if err := stream.Send(msg); err == nil {
		return nil
	}

	// One retry, then fail closed.
	fresh, err := s.reconnect(ctx)
	if err != nil {
		return err
	}
	if err := fresh.Send(msg); err != nil {
		s.recordFailure(ctx)
		return fmt.Errorf("%w: send after reconnect: %w", ErrDownstream, err)
	}
	return nil
}

// ensure returns the current stream, opening one if there is none.
func (s *Sink) ensure(ctx context.Context) (mediav1.MediaService_IngestMediaClient, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: sink closed", ErrDownstream)
	}
	if s.stream != nil {
		stream := s.stream
		s.mu.Unlock()
		return stream, nil
	}
	s.mu.Unlock()

	stream, err := s.open(ctx, false)
	if err != nil {
		s.recordFailure(ctx)
		return nil, err
	}
	return stream, nil
}

// reconnect re-establishes the stream once per session and replays the
// cached sequence headers into it.
func (s *Sink) reconnect(ctx context.Context) (mediav1.MediaService_IngestMediaClient, error) {
	s.mu.Lock()
	if s.retried {
		s.mu.Unlock()
		s.recordFailure(ctx)
		// A stream that breaks twice is not a blip. Retrying forever
		// would hide a broken transcoder behind a stuttering broadcast.
		return nil, fmt.Errorf("%w: already retried once this session", ErrDownstream)
	}
	s.retried = true
	s.stream = nil
	s.mu.Unlock()

	s.opts.Log.Warn("media stream broke, reconnecting once",
		"channel", s.opts.Open.GetChannelSlug(), "session", s.opts.Open.GetSessionId())

	retryCtx, cancel := context.WithTimeout(ctx, s.opts.RetryWindow)
	defer cancel()

	stream, err := s.open(retryCtx, true)
	if err != nil {
		s.recordFailure(ctx)
		return nil, err
	}
	if metrics.DownstreamReconnects != nil {
		metrics.DownstreamReconnects.Add(ctx, 1)
	}
	return stream, nil
}

// open establishes a stream and sends the opening message, replaying
// the cached headers when this is a reconnection.
func (s *Sink) open(ctx context.Context, replay bool) (mediav1.MediaService_IngestMediaClient, error) {
	// context.WithoutCancel, and deliberately no timeout on this
	// context: grpc-go ties the stream's whole lifetime to it, so a
	// WithTimeout context here would tear down a healthy broadcast the
	// moment the timeout elapsed. ConnectTimeout is spent instead on
	// the eager cc.Connect() in main, where it bounds the dial rather
	// than the stream.
	stream, err := s.opts.Client.IngestMedia(context.WithoutCancel(ctx))
	if err != nil {
		return nil, fmt.Errorf("%w: open stream: %w", ErrDownstream, err)
	}

	if err := stream.Send(&mediav1.IngestMediaRequest{
		Payload: &mediav1.IngestMediaRequest_Open{Open: s.opts.Open},
	}); err != nil {
		return nil, fmt.Errorf("%w: send open: %w", ErrDownstream, err)
	}

	if replay {
		for _, e := range s.cache.Prelude() {
			kind, ok := frameKindForTag(e.Type)
			if !ok {
				continue
			}
			if err := stream.Send(&mediav1.IngestMediaRequest{
				Payload: &mediav1.IngestMediaRequest_Frame{
					Frame: &mediav1.MediaFrame{
						Kind:        kind,
						TimestampMs: e.TimestampMS,
						Keyframe:    e.Type == flv.TagVideo,
						Payload:     e.Body,
					},
				},
			}); err != nil {
				return nil, fmt.Errorf("%w: replay sequence headers: %w", ErrDownstream, err)
			}
		}
	}

	s.mu.Lock()
	s.stream = stream
	s.mu.Unlock()
	return stream, nil
}

// Close ends the stream and keeps the summary.
func (s *Sink) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	stream := s.stream
	s.stream = nil
	s.mu.Unlock()

	if stream == nil {
		// A publish that was rejected, or one that sent no frames,
		// still reaches here through the pipeline's teardown.
		return nil
	}

	summary, err := stream.CloseAndRecv()
	if err != nil {
		// Losing the summary costs a renditions column, not a stream.
		s.opts.Log.Warn("could not read the transcode summary", "error", err,
			"channel", s.opts.Open.GetChannelSlug())
		return nil
	}

	s.mu.Lock()
	s.summary = summary
	s.mu.Unlock()

	s.opts.Log.Info("transcode finished",
		"channel", s.opts.Open.GetChannelSlug(),
		"renditions", summary.GetRenditions(),
		"segments", summary.GetSegmentsUploaded(),
		"encoder_restarts", summary.GetEncoderRestarts(),
		"playback_url", summary.GetPlaybackUrl())
	return nil
}

// Renditions is what the transcoder reported producing. Empty until
// Close, and empty forever if the summary never arrived.
func (s *Sink) Renditions() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.summary == nil {
		return nil
	}
	return s.summary.GetRenditions()
}

// Summary is the full response, for callers that want more than the
// renditions.
func (s *Sink) Summary() *mediav1.IngestMediaResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.summary
}

func (s *Sink) recordFailure(ctx context.Context) {
	if metrics.DownstreamFailures != nil {
		metrics.DownstreamFailures.Add(ctx, 1)
	}
}

func frameKind(k pipeline.FrameKind) (mediav1.FrameKind, bool) {
	switch k {
	case pipeline.KindAudio:
		return mediav1.FrameKind_FRAME_KIND_AUDIO, true
	case pipeline.KindVideo:
		return mediav1.FrameKind_FRAME_KIND_VIDEO, true
	case pipeline.KindMetadata:
		return mediav1.FrameKind_FRAME_KIND_METADATA, true
	default:
		return mediav1.FrameKind_FRAME_KIND_UNSPECIFIED, false
	}
}

func frameKindForTag(t flv.TagType) (mediav1.FrameKind, bool) {
	switch t {
	case flv.TagAudio:
		return mediav1.FrameKind_FRAME_KIND_AUDIO, true
	case flv.TagVideo:
		return mediav1.FrameKind_FRAME_KIND_VIDEO, true
	case flv.TagScript:
		return mediav1.FrameKind_FRAME_KIND_METADATA, true
	default:
		return mediav1.FrameKind_FRAME_KIND_UNSPECIFIED, false
	}
}

func tagType(k pipeline.FrameKind) flv.TagType {
	switch k {
	case pipeline.KindAudio:
		return flv.TagAudio
	case pipeline.KindVideo:
		return flv.TagVideo
	default:
		return flv.TagScript
	}
}
```

- [ ] **Step 5: Run the tests**

```bash
go test ./services/edge/ingest/internal/transcoder/... -race -count=1 -v
```

Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add services/edge/ingest/internal/transcoder services/edge/ingest/internal/metrics
git commit -m "feat(ingest): stream frames to transcoder, retrying once then failing closed"
```

---

### Task 13: Wire the sink in, and carry renditions to `control`

**Files:**

- Modify: `services/edge/ingest/internal/config/config.go`
- Modify: `services/edge/ingest/internal/config/config_test.go`
- Modify: `services/edge/ingest/internal/auth/auth.go`
- Modify: `services/edge/ingest/internal/auth/auth_test.go`
- Modify: `services/edge/ingest/internal/rtmp/conn.go`
- Modify: `services/edge/ingest/internal/rtmp/server_test.go`
- Modify: `services/edge/ingest/cmd/ingest/main.go`

**Interfaces:**

- Consumes: `transcoder.NewSink` (Task 12).
- Produces:
  - `config.Config` gains `TranscoderAddr string`, `TranscoderConnectTimeout, TranscoderRetryWindow time.Duration`
  - `Authenticator.EndSession(ctx, sessionID string, reason session.EndReason, renditions []string) error`
  - `conn` keeps the sink it created, so `finish` can read the summary

**`DiscardSink` stops being the default.** It stays in the package: `rtmp`'s own tests use it, and it is what makes `NewServer` usable without a transcoder.

- [ ] **Step 1: Extend the config, test first**

Add to `services/edge/ingest/internal/config/config_test.go`:

```go
func TestTranscoderDefaults(t *testing.T) {
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.TranscoderAddr != "localhost:50052" {
		t.Errorf("TranscoderAddr = %q, want localhost:50052", cfg.TranscoderAddr)
	}
	if cfg.TranscoderRetryWindow != 2*time.Second {
		t.Errorf("TranscoderRetryWindow = %s, want 2s", cfg.TranscoderRetryWindow)
	}
}

func TestTranscoderRetryWindowMustBePositive(t *testing.T) {
	t.Setenv("TRANSCODER_RETRY_WINDOW", "0s")
	// An unbounded — or instantaneous — retry is not a declared
	// failure direction, and this hop is required to have one.
	if _, err := config.Load(); err == nil {
		t.Fatal("Load() accepted a non-positive TRANSCODER_RETRY_WINDOW")
	}
}
```

Run it: `go test ./services/edge/ingest/internal/config/... -run Transcoder -v`. Expected: FAIL.

- [ ] **Step 2: Add the fields**

In `services/edge/ingest/internal/config/config.go`, add to the `Config` struct after `SessionTimeout`:

```go
	// TranscoderAddr is the media RPC endpoint, host:port.
	TranscoderAddr string

	// TranscoderConnectTimeout budgets establishing the media stream.
	TranscoderConnectTimeout time.Duration

	// TranscoderRetryWindow bounds the single reconnection attempt
	// after a stream break. Spec §3.4: one retry, then the RTMP
	// session is terminated.
	TranscoderRetryWindow time.Duration
```

and in `Load`, before the final `return`:

```go
	transcoderConnect, err := envcfg.DurationOr("TRANSCODER_CONNECT_TIMEOUT", 2*time.Second)
	if err != nil {
		return Config{}, err
	}
	transcoderRetry, err := envcfg.DurationOr("TRANSCODER_RETRY_WINDOW", 2*time.Second)
	if err != nil {
		return Config{}, err
	}
	if transcoderConnect <= 0 || transcoderRetry <= 0 {
		return Config{}, fmt.Errorf(
			"config: TRANSCODER_CONNECT_TIMEOUT and TRANSCODER_RETRY_WINDOW must be positive, got %s and %s — every synchronous dependency declares a bound",
			transcoderConnect, transcoderRetry)
	}
```

with these added to the returned struct:

```go
		TranscoderAddr:           envcfg.StringOr("TRANSCODER_GRPC_ADDR", "localhost:50052"),
		TranscoderConnectTimeout: transcoderConnect,
		TranscoderRetryWindow:    transcoderRetry,
```

Run `go test ./services/edge/ingest/internal/config/... -v`. Expected: PASS.

- [ ] **Step 3: Carry renditions on `EndSession`, test first**

Add to `services/edge/ingest/internal/auth/auth_test.go` (adapting to whatever the file's existing fake service is named — it already implements `streamv1.StreamServiceClient`):

```go
func TestEndSessionCarriesRenditions(t *testing.T) {
	svc := &fakeStreamService{} // the fake already in this file
	c := auth.NewWithService(svc, 200*time.Millisecond, 500*time.Millisecond, auth.NewBreaker(5, time.Second))

	err := c.EndSession(context.Background(), "sess-1", session.EndPublisherDisconnected, []string{"1080p", "720p"})
	if err != nil {
		t.Fatalf("EndSession() error = %v", err)
	}
	// The transcoder is the only component that knows what it actually
	// produced, and its summary arrives when the stream ends — so this
	// is the call that records it.
	if got := svc.lastEndSession.GetRenditions(); len(got) != 2 || got[0] != "1080p" {
		t.Fatalf("renditions = %v, want [1080p 720p]", got)
	}
}
```

If the existing fake does not retain the last `EndSessionRequest`, add a `lastEndSession *streamv1.EndSessionRequest` field to it and record the argument.

Run it. Expected: FAIL — wrong number of arguments.

- [ ] **Step 4: Change the signature**

In `services/edge/ingest/internal/auth/auth.go`:

```go
// EndSession closes a session row, recording what the transcoder
// produced. Best effort by design.
func (c *Client) EndSession(ctx context.Context, sessionID string, reason session.EndReason, renditions []string) error {
	ctx, cancel := context.WithTimeout(ctx, c.sessionTimeout)
	defer cancel()

	started := time.Now()
	_, err := c.svc.EndSession(ctx, &streamv1.EndSessionRequest{
		SessionId:  sessionID,
		Reason:     protoReason(reason),
		Renditions: renditions,
	})
```

The rest of the method is unchanged.

- [ ] **Step 5: Update the `Authenticator` interface and `finish`**

In `services/edge/ingest/internal/rtmp/conn.go`:

```go
type Authenticator interface {
	ValidateStreamKey(ctx context.Context, key string) (auth.Channel, error)
	StartSession(ctx context.Context, channelID, node string) (string, error)
	EndSession(ctx context.Context, sessionID string, reason session.EndReason, renditions []string) error
}
```

Add a field to `conn`:

```go
	// sink is kept so finish can read the transcode summary. The
	// pipeline owns writing to it; this is a read-only reference.
	sink pipeline.Sink
```

In `handlePublish`, replace the pipeline construction:

```go
	c.sink = c.opts.NewSink(c.sess)
	c.pipe = pipeline.New(c.sink, c.opts.BufferFrames, c.log)
	c.pipe.Start(ctx)
```

And in `finish`, gather the renditions before reporting. The close must happen first — the summary only exists once the stream has been closed and the transcoder has answered:

```go
// finish runs exactly once per connection, whatever ended it.
func (c *conn) finish(ctx context.Context) {
	reason, _ := c.sess.End(session.EndPublisherDisconnected)

	if c.pipe != nil {
		// Close first: the transcode summary does not exist until the
		// media stream has been closed and answered.
		if err := c.pipe.Close(ctx); err != nil {
			c.log.Warn("pipeline close failed", "error", err)
		}
		if dropped := c.pipe.Dropped(); dropped > 0 {
			c.log.Warn("session dropped frames", "dropped", dropped, "session", c.sess.ID)
		}
		if metrics.SessionsActive != nil {
			metrics.SessionsActive.Add(ctx, -1)
		}
	}

	var renditions []string
	// Not every sink reports renditions — DiscardSink does not, and
	// rtmp's own tests use it.
	if reporter, ok := c.sink.(interface{ Renditions() []string }); ok {
		renditions = reporter.Renditions()
	}

	if c.sess.ID != "" {
		if err := c.opts.Auth.EndSession(ctx, c.sess.ID, reason, renditions); err != nil {
			c.log.Error("could not close session row", "error", err, "session", c.sess.ID)
		}
	}
}
```

- [ ] **Step 6: Fix the existing fakes**

`services/edge/ingest/internal/rtmp/server_test.go` has a fake authenticator whose `EndSession` now has the wrong signature. Update it, and add an assertion while you are there:

```go
func (a *fakeAuth) EndSession(_ context.Context, sessionID string, reason session.EndReason, renditions []string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ended = append(a.ended, endedSession{id: sessionID, reason: reason, renditions: renditions})
	return nil
}
```

Adapt the field names to whatever the file already uses; the point is that the recorded call now carries renditions.

- [ ] **Step 7: Run the ingest suite**

```bash
go test ./services/edge/ingest/... -race -count=1
```

Expected: PASS. Anything still failing is a fake with the old signature.

- [ ] **Step 8: Wire `main.go`**

In `services/edge/ingest/cmd/ingest/main.go`, after the control client block, add the transcoder client:

```go
	// 2b. transcoder client. Same lazy-dial trap as control: without
	//     Connect() the first frame of the first broadcast after a
	//     rollout pays connection setup, and a media stream that is
	//     slow to establish looks like a transcoder fault.
	tcc, err := grpc.NewClient(cfg.TranscoderAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	)
	if err != nil {
		return fmt.Errorf("dial transcoder: %w", err)
	}
	teardown.Add("transcoder-client", func(context.Context) error { return tcc.Close() })
	tcc.Connect()

	mediaClient := mediav1.NewMediaServiceClient(tcc)
```

and replace the `NewSink` option:

```go
		NewSink: func(s *session.Session) pipeline.Sink {
			return transcoder.NewSink(transcoder.Options{
				Client: mediaClient,
				Open: &mediav1.StreamOpen{
					SessionId:   s.ID,
					ChannelId:   s.ChannelID,
					ChannelSlug: s.ChannelSlug,
					IngestNode:  cfg.IngestNode,
				},
				ConnectTimeout: cfg.TranscoderConnectTimeout,
				RetryWindow:    cfg.TranscoderRetryWindow,
				Log:            slog.Default(),
			})
		},
```

Imports to add:

```go
	mediav1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/media/v1"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/transcoder"
```

- [ ] **Step 9: Run the pair together, by hand**

Three terminals. This is the loop spec §8.3 prescribes, and the first time video actually moves.

```bash
# 1
make infra-up && make migrate && make seed     # note the stream key
# 2
make run-control
# 3
make run-transcoder
# 4
make run-ingest
# 5
ffmpeg -re -f lavfi -i "testsrc=size=1280x720:rate=30" -f lavfi -i "sine=frequency=440" \
  -t 20 -c:v libx264 -preset ultrafast -tune zerolatency -c:a aac -b:a 128k \
  -f flv "rtmp://localhost:1935/live/<the seeded key>"
```

Then check that anything landed:

```bash
curl -fsS http://localhost:9000/dougtv-hls/live/<slug>/master.m3u8
curl -fsS http://localhost:9000/dougtv-hls/live/<slug>/720p/index.m3u8 | head -20
```

Expected: a master playlist naming three variants, and a media playlist with `#EXT-X-PROGRAM-DATE-TIME` lines. If the master 404s, read the transcoder's logs first — the most likely causes are a missing bucket policy (Task 2, step 3) and ffmpeg exiting because the FLV header never reached it.

- [ ] **Step 10: Commit**

```bash
git add services/edge/ingest
git commit -m "feat(ingest): stream to transcoder and record renditions on the session"
```

---

# Part D — Persistence and the player

### Task 14: `control` records what was produced

**Files:**

- Modify: `services/control/src/modules/stream-session/stream-session.service.ts`
- Modify: `services/control/src/modules/stream-session/stream.grpc.controller.ts`
- Modify: `services/control/test/stream-session.int-spec.ts`
- Modify: `services/control/test/stream-grpc.int-spec.ts`

**Interfaces:**

- Consumes: `streamv1.EndSessionRequest.renditions` (Task 1).
- Produces: `StreamSessionService.end(sessionId: string, reason: EndReason, renditions?: string[]): Promise<void>`

**No migration.** `stream_session.renditions` already exists with a `[]` default, put there by Phase 1a precisely so this would be a data change rather than a schema change against a live table.

- [ ] **Step 1: Write the failing test**

Add to `services/control/test/stream-session.int-spec.ts`, inside the existing describe block:

```ts
it('records the renditions the transcoder produced', async () => {
  const sessionId = await service.start(channelId, 'node-1');

  await service.end(sessionId, 'publisher_disconnected', ['1080p', '720p', '480p']);

  const [row] = await db.select().from(sessions).where(eq(sessions.id, sessionId));
  expect(row.renditions).toEqual(['1080p', '720p', '480p']);
  expect(row.endReason).toBe('publisher_disconnected');
});

it('leaves renditions empty when the session never reached the transcoder', async () => {
  const sessionId = await service.start(channelId, 'node-1');

  // A downstream failure before the first segment, or a session that
  // ended before the summary arrived. The column stays [] rather
  // than becoming null, so consumers never branch on two empties.
  await service.end(sessionId, 'downstream_failure');

  const [row] = await db.select().from(sessions).where(eq(sessions.id, sessionId));
  expect(row.renditions).toEqual([]);
});

it('does not overwrite renditions on a second end', async () => {
  const sessionId = await service.start(channelId, 'node-1');
  await service.end(sessionId, 'read_timeout', ['1080p']);

  // The isNull(endedAt) predicate makes end() idempotent; a racing
  // shutdown path must not blank what the real ending recorded.
  await service.end(sessionId, 'server_shutdown', []);

  const [row] = await db.select().from(sessions).where(eq(sessions.id, sessionId));
  expect(row.renditions).toEqual(['1080p']);
  expect(row.endReason).toBe('read_timeout');
});
```

Make sure `eq` and `sessions` are imported at the top of the file if they are not already.

- [ ] **Step 2: Run it and watch it fail**

```bash
pnpm --filter @dougtv/control test:int -- -t 'renditions'
```

Expected: FAIL — `end()` takes two arguments.

- [ ] **Step 3: Record them**

In `services/control/src/modules/stream-session/stream-session.service.ts`:

```ts
  /**
   * Closes a live session. Idempotent by construction: the `isNull`
   * predicate means a second call matches no rows.
   *
   * `ingest` can reach this from both its read loop and its shutdown
   * path, and the first reason recorded is the true one — a later
   * server_shutdown must not overwrite the read_timeout that actually
   * ended the stream, nor blank the renditions it recorded.
   *
   * Renditions arrive here rather than at start() because the
   * transcoder is the only component that knows what it produced, and
   * its summary is the response to a client-streaming RPC — so it does
   * not exist until the stream ends.
   */
  async end(sessionId: string, reason: EndReason, renditions: string[] = []): Promise<void> {
    await this.db
      .update(sessions)
      .set({ endedAt: new Date(), endReason: reason, renditions })
      .where(and(eq(sessions.id, sessionId), isNull(sessions.endedAt)));
  }
```

- [ ] **Step 4: Pass them through the controller**

In `services/control/src/modules/stream-session/stream.grpc.controller.ts`:

```ts
interface EndSessionRequest {
  sessionId: string;
  reason?: string;
  renditions?: string[];
}
```

```ts
  @GrpcMethod(SERVICE_NAME, 'EndSession')
  async endSession(request: EndSessionRequest): Promise<Record<string, never>> {
    const reason = END_REASONS[request.reason ?? ''] ?? 'publisher_disconnected';
    // proto3 repeated fields arrive as [] when unset, but a hand-built
    // client can still omit them.
    await this.sessions.end(request.sessionId, reason, request.renditions ?? []);
    return {};
  }
```

- [ ] **Step 5: Assert it over the wire too**

Add to `services/control/test/stream-grpc.int-spec.ts`, using whatever client helper the file already builds:

```ts
it('persists renditions sent on EndSession', async () => {
  const { sessionId } = await client.startSession({ channelId, ingestNode: 'node-1' });

  await client.endSession({
    sessionId,
    reason: 'END_REASON_PUBLISHER_DISCONNECTED',
    renditions: ['1080p', '720p', '480p'],
  });

  const [row] = await db.select().from(sessions).where(eq(sessions.id, sessionId));
  expect(row.renditions).toEqual(['1080p', '720p', '480p']);
});
```

- [ ] **Step 6: Run the integration suite**

```bash
pnpm --filter @dougtv/proto build
pnpm --filter @dougtv/control test:int
```

Expected: PASS. If `renditions` arrives `undefined` over gRPC, the generated proto is stale — regenerate.

- [ ] **Step 7: Commit**

```bash
git add services/control
git commit -m "feat(control): persist the renditions a session produced"
```

---

### Task 15: `POST /api/v1/playback-metrics`

**Files:**

- Create: `services/control/src/modules/analytics-api/playback-metrics.ts`
- Create: `services/control/src/modules/analytics-api/playback-metrics.controller.ts`
- Modify: `services/control/src/modules/analytics-api/analytics-api.module.ts`
- Modify: `services/control/src/modules/analytics-api/index.ts`
- Modify: `services/control/src/main.ts`
- Modify: `services/control/package.json`
- Create: `services/control/test/playback-metrics.int-spec.ts`

**Interfaces:**

- Consumes: `@opentelemetry/api` metrics.
- Produces:
  - `POST /api/v1/playback-metrics` accepting `{ channelSlug, latencySeconds, bufferSeconds?, rendition? }`, returning 204
  - `playback_latency_seconds` and `playback_buffer_seconds` histograms
  - `function parsePlaybackMetric(body: unknown): PlaybackMetric | null`

**Spec §4.4 puts this on `control`** because it is the only tier with an HTTP surface the browser can reach, and it now has a metrics pipeline to record into. It lands in the existing `analytics-api` module rather than a new one.

**The input is attacker-controlled.** It arrives from a browser with no authentication, so it is validated, clamped, and reduced to a bounded label set before it touches a metric. An unclamped `latencySeconds` from a hostile client would poison the series this phase publishes; an unbounded `channelSlug` label would be a cardinality bomb.

- [ ] **Step 1: Add the dependency**

```bash
pnpm --filter @dougtv/control add @opentelemetry/api
```

It is already present transitively through the SDK; declaring it directly is the same rule that `buf` broke in Phase 0 — anything you import is a dependency you declare.

- [ ] **Step 2: Write the failing validation test**

Create `services/control/src/modules/analytics-api/playback-metrics.spec.ts`:

```ts
import { parsePlaybackMetric, MAX_LATENCY_SECONDS } from './playback-metrics';

describe('parsePlaybackMetric', () => {
  it('accepts a well-formed report', () => {
    expect(
      parsePlaybackMetric({
        channelSlug: 'demo',
        latencySeconds: 7.4,
        bufferSeconds: 5.1,
        rendition: '720p',
      }),
    ).toEqual({ channelSlug: 'demo', latencySeconds: 7.4, bufferSeconds: 5.1, rendition: '720p' });
  });

  it('rejects a missing or non-numeric latency', () => {
    expect(parsePlaybackMetric({ channelSlug: 'demo' })).toBeNull();
    expect(parsePlaybackMetric({ channelSlug: 'demo', latencySeconds: 'soon' })).toBeNull();
    expect(parsePlaybackMetric({ channelSlug: 'demo', latencySeconds: Number.NaN })).toBeNull();
  });

  it('rejects a latency outside anything physical', () => {
    // The endpoint is unauthenticated. One hostile report of 1e9
    // seconds would move every percentile in the series this phase
    // publishes.
    expect(parsePlaybackMetric({ channelSlug: 'demo', latencySeconds: -1 })).toBeNull();
    expect(
      parsePlaybackMetric({ channelSlug: 'demo', latencySeconds: MAX_LATENCY_SECONDS + 1 }),
    ).toBeNull();
  });

  it('rejects a slug that is not a slug', () => {
    // channelSlug becomes a metric label. Free-form text here is a
    // cardinality bomb with a public endpoint in front of it.
    expect(parsePlaybackMetric({ channelSlug: 'a'.repeat(200), latencySeconds: 1 })).toBeNull();
    expect(parsePlaybackMetric({ channelSlug: 'not a slug!', latencySeconds: 1 })).toBeNull();
    expect(parsePlaybackMetric({ latencySeconds: 1 })).toBeNull();
  });

  it('drops a rendition outside the known ladder', () => {
    const parsed = parsePlaybackMetric({
      channelSlug: 'demo',
      latencySeconds: 1,
      rendition: 'ultra-4k-please',
    });
    expect(parsed?.rendition).toBe('unknown');
  });

  it('tolerates a missing buffer reading', () => {
    expect(parsePlaybackMetric({ channelSlug: 'demo', latencySeconds: 2 })).toEqual({
      channelSlug: 'demo',
      latencySeconds: 2,
      bufferSeconds: undefined,
      rendition: 'unknown',
    });
  });

  it('rejects anything that is not an object', () => {
    expect(parsePlaybackMetric(null)).toBeNull();
    expect(parsePlaybackMetric('{}')).toBeNull();
  });
});
```

- [ ] **Step 3: Run it and watch it fail**

```bash
pnpm --filter @dougtv/control test -- -t parsePlaybackMetric
```

Expected: FAIL — module not found.

- [ ] **Step 4: Write the validation and the instruments**

Create `services/control/src/modules/analytics-api/playback-metrics.ts`:

```ts
import { metrics } from '@opentelemetry/api';

/**
 * Nothing physical is slower than this. The endpoint is
 * unauthenticated, so a single hostile report would otherwise move
 * every percentile in the series this phase publishes.
 */
export const MAX_LATENCY_SECONDS = 600;

/** Matches the ladder in the transcoder. Anything else is 'unknown'. */
const KNOWN_RENDITIONS = new Set(['1080p', '720p', '480p']);

const SLUG = /^[a-z0-9][a-z0-9-]{0,63}$/;

export interface PlaybackMetric {
  channelSlug: string;
  latencySeconds: number;
  bufferSeconds: number | undefined;
  rendition: string;
}

/**
 * Parses one browser report, or returns null.
 *
 * Every field here becomes either a metric value or a metric label, and
 * all of it comes from an unauthenticated public endpoint — so the
 * shape is checked, the value is clamped to something physical, and the
 * label set is closed.
 */
export function parsePlaybackMetric(body: unknown): PlaybackMetric | null {
  if (typeof body !== 'object' || body === null) return null;
  const raw = body as Record<string, unknown>;

  const channelSlug = raw.channelSlug;
  if (typeof channelSlug !== 'string' || !SLUG.test(channelSlug)) return null;

  const latencySeconds = raw.latencySeconds;
  if (typeof latencySeconds !== 'number' || !Number.isFinite(latencySeconds)) return null;
  if (latencySeconds < 0 || latencySeconds > MAX_LATENCY_SECONDS) return null;

  const rawBuffer = raw.bufferSeconds;
  const bufferSeconds =
    typeof rawBuffer === 'number' && Number.isFinite(rawBuffer) && rawBuffer >= 0
      ? rawBuffer
      : undefined;

  const rawRendition = raw.rendition;
  const rendition =
    typeof rawRendition === 'string' && KNOWN_RENDITIONS.has(rawRendition)
      ? rawRendition
      : 'unknown';

  return { channelSlug, latencySeconds, bufferSeconds, rendition };
}

const meter = metrics.getMeter('control');

/**
 * The published number. Spec §6: a live series with p50 and p99 that
 * can be watched degrading under load, rather than one figure measured
 * once by hand.
 */
const latency = meter.createHistogram('playback_latency_seconds', {
  description: 'Glass-to-glass latency as computed by the player from EXT-X-PROGRAM-DATE-TIME',
  unit: 's',
});

const buffer = meter.createHistogram('playback_buffer_seconds', {
  description: 'How much media the player has ahead of its playhead',
  unit: 's',
});

export function recordPlaybackMetric(m: PlaybackMetric): void {
  const attributes = { channel: m.channelSlug, rendition: m.rendition };
  latency.record(m.latencySeconds, attributes);
  if (m.bufferSeconds !== undefined) {
    buffer.record(m.bufferSeconds, attributes);
  }
}
```

- [ ] **Step 5: Write the controller**

Create `services/control/src/modules/analytics-api/playback-metrics.controller.ts`:

```ts
import { BadRequestException, Body, Controller, HttpCode, Post } from '@nestjs/common';
import { parsePlaybackMetric, recordPlaybackMetric } from './playback-metrics';

@Controller('api/v1')
export class PlaybackMetricsController {
  /**
   * The player posts here every few seconds. 204 rather than a body:
   * there is nothing useful to say back, and a response the player
   * ignores is bytes on every viewer's connection.
   */
  @Post('playback-metrics')
  @HttpCode(204)
  record(@Body() body: unknown): void {
    const metric = parsePlaybackMetric(body);
    if (metric === null) {
      throw new BadRequestException('malformed playback metric');
    }
    recordPlaybackMetric(metric);
  }
}
```

Update `services/control/src/modules/analytics-api/analytics-api.module.ts`:

```ts
import { Module } from '@nestjs/common';
import { PlaybackMetricsController } from './playback-metrics.controller';

@Module({
  controllers: [PlaybackMetricsController],
})
export class AnalyticsApiModule {}
```

and `services/control/src/modules/analytics-api/index.ts`:

```ts
export { AnalyticsApiModule } from './analytics-api.module';
export { parsePlaybackMetric, recordPlaybackMetric, MAX_LATENCY_SECONDS } from './playback-metrics';
export type { PlaybackMetric } from './playback-metrics';
```

- [ ] **Step 6: Let the browser reach it**

In `services/control/src/main.ts`, after `const app = await NestFactory.create(AppModule);`:

```ts
// The player runs on a different origin (the Next dev server, or the
// web pod) and posts latency reports here. Without this every report
// fails preflight and the series is silently empty.
app.enableCors({
  origin: process.env.CORS_ORIGIN ?? '*',
  methods: ['GET', 'POST'],
});
```

- [ ] **Step 7: Write the HTTP-level test**

Create `services/control/test/playback-metrics.int-spec.ts`:

```ts
import request from 'supertest';
import { Test } from '@nestjs/testing';
import type { INestApplication } from '@nestjs/common';
import { AppModule } from '../src/app.module';
import { startPostgres, type TestDatabase } from './support/postgres';

describe('POST /api/v1/playback-metrics', () => {
  let pg: TestDatabase;
  let app: INestApplication;

  beforeAll(async () => {
    pg = await startPostgres();
    process.env.DATABASE_URL = pg.url;

    const moduleRef = await Test.createTestingModule({ imports: [AppModule] }).compile();
    app = moduleRef.createNestApplication();
    await app.init();
  });

  afterAll(async () => {
    await app.close();
    await pg.stop();
  });

  it('accepts a well-formed report', async () => {
    await request(app.getHttpServer())
      .post('/api/v1/playback-metrics')
      .send({ channelSlug: 'demo', latencySeconds: 7.2, bufferSeconds: 4.8, rendition: '720p' })
      .expect(204);
  });

  it('rejects a malformed one', async () => {
    await request(app.getHttpServer())
      .post('/api/v1/playback-metrics')
      .send({ channelSlug: 'demo', latencySeconds: 'quite fast' })
      .expect(400);
  });

  it('rejects an absurd latency', async () => {
    await request(app.getHttpServer())
      .post('/api/v1/playback-metrics')
      .send({ channelSlug: 'demo', latencySeconds: 1e9 })
      .expect(400);
  });
});
```

- [ ] **Step 8: Run everything for `control`**

```bash
pnpm --filter @dougtv/control test
pnpm --filter @dougtv/control test:int
pnpm lint
```

Expected: PASS, and no boundary violations — the controller imports only from within its own module, which is what the root ESLint pass checks.

- [ ] **Step 9: Commit**

```bash
git add services/control
git commit -m "feat(control): playback metrics endpoint and the latency histogram"
```

---

### Task 16: The player

**Files:**

- Modify: `apps/web/package.json`
- Create: `apps/web/vitest.config.ts`
- Create: `apps/web/src/lib/latency.ts`
- Create: `apps/web/src/lib/latency.test.ts`
- Create: `apps/web/src/components/player.tsx`
- Create: `apps/web/src/app/watch/[slug]/page.tsx`
- Modify: `apps/web/src/app/page.tsx`
- Modify: `.env.example`

**Interfaces:**

- Consumes: the master playlist in MinIO, `POST /api/v1/playback-metrics` (Task 15).
- Produces:
  - `function computeLatencySeconds(playingDate: Date | null, nowMs: number): number | null`
  - `function bufferAheadSeconds(buffered: TimeRangesLike | null, currentTime: number): number`
  - `<Player slug={string} />`
  - route `/watch/[slug]`

**This is deviation 4.** `apps/web` gets `vitest`, because the latency arithmetic is the number this phase publishes and it deserves a test rather than a squint.

**Plain HLS, not LL-HLS** (spec §5). Three two-second segments put glass-to-glass in the 6–10 second range. The exit criterion asks for latency measured and documented, not minimised — an honest 8 seconds with every second accounted for is worth more than a fragile 3.

- [ ] **Step 1: Add the dependencies**

```bash
pnpm --filter @dougtv/web add hls.js
pnpm --filter @dougtv/web add -D vitest
```

Add the script to `apps/web/package.json`:

```json
    "test": "vitest run",
```

Create `apps/web/vitest.config.ts`:

```ts
import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    // The player itself needs a browser; the arithmetic it publishes
    // does not. Only the latter is tested here.
    include: ['src/lib/**/*.test.ts'],
    environment: 'node',
  },
});
```

- [ ] **Step 2: Write the failing test**

Create `apps/web/src/lib/latency.test.ts`:

```ts
import { describe, expect, it } from 'vitest';
import { bufferAheadSeconds, computeLatencySeconds } from './latency';

describe('computeLatencySeconds', () => {
  it('is the wall-clock gap between now and the frame being shown', () => {
    // hls.js derives playingDate from EXT-X-PROGRAM-DATE-TIME, which
    // the transcoder stamps on every segment. That stamp is the only
    // thing tying playback position back to real time.
    const now = Date.parse('2026-08-20T12:00:08.000Z');
    const playing = new Date('2026-08-20T12:00:00.000Z');

    expect(computeLatencySeconds(playing, now)).toBeCloseTo(8, 3);
  });

  it('is null when the stream carries no program date time', () => {
    // Better to publish nothing than to publish a zero that looks like
    // a spectacular result.
    expect(computeLatencySeconds(null, Date.now())).toBeNull();
  });

  it('is null when the clock disagrees with the stream', () => {
    // A viewer whose clock is behind the encoder's produces a negative
    // latency. That is a clock-skew observation, not a measurement of
    // this pipeline, and it must not enter the series.
    const now = Date.parse('2026-08-20T12:00:00.000Z');
    const playing = new Date('2026-08-20T12:00:05.000Z');

    expect(computeLatencySeconds(playing, now)).toBeNull();
  });

  it('is null for an implausibly large gap', () => {
    const now = Date.parse('2026-08-20T12:00:00.000Z');
    const playing = new Date('2026-08-20T10:00:00.000Z');

    expect(computeLatencySeconds(playing, now)).toBeNull();
  });
});

describe('bufferAheadSeconds', () => {
  const ranges = (spans: Array<[number, number]>) => ({
    length: spans.length,
    start: (i: number) => spans[i][0],
    end: (i: number) => spans[i][1],
  });

  it('measures from the playhead to the end of the range containing it', () => {
    expect(bufferAheadSeconds(ranges([[0, 12]]), 4)).toBeCloseTo(8, 3);
  });

  it('picks the range the playhead is actually in', () => {
    expect(
      bufferAheadSeconds(
        ranges([
          [0, 4],
          [10, 20],
        ]),
        12,
      ),
    ).toBeCloseTo(8, 3);
  });

  it('is zero when the playhead is in a gap', () => {
    expect(
      bufferAheadSeconds(
        ranges([
          [0, 4],
          [10, 20],
        ]),
        6,
      ),
    ).toBe(0);
  });

  it('is zero with nothing buffered', () => {
    expect(bufferAheadSeconds(ranges([]), 0)).toBe(0);
    expect(bufferAheadSeconds(null, 0)).toBe(0);
  });
});
```

- [ ] **Step 3: Run it and watch it fail**

```bash
pnpm --filter @dougtv/web test
```

Expected: FAIL — cannot resolve `./latency`.

- [ ] **Step 4: Write the arithmetic**

Create `apps/web/src/lib/latency.ts`:

```ts
/**
 * Anything beyond this is a broken clock or a stale playlist, not a
 * slow pipeline. Reporting it would poison the percentiles.
 */
const MAX_PLAUSIBLE_SECONDS = 600;

export interface TimeRangesLike {
  readonly length: number;
  start(index: number): number;
  end(index: number): number;
}

/**
 * Glass-to-glass latency, in seconds, or null when it cannot be known.
 *
 * `playingDate` is hls.js's reading of EXT-X-PROGRAM-DATE-TIME at the
 * current playback position — the wall-clock time the transcoder
 * stamped on the frame now on screen. Subtracting it from now gives
 * everything the pipeline spent: encode, package, upload, fetch, and
 * the player's own buffer.
 *
 * Returning null rather than a number is deliberate. A viewer with a
 * skewed clock produces a negative or absurd figure, and a zero
 * published as a measurement looks like a spectacular result.
 */
export function computeLatencySeconds(playingDate: Date | null, nowMs: number): number | null {
  if (playingDate === null) return null;

  const seconds = (nowMs - playingDate.getTime()) / 1000;
  if (!Number.isFinite(seconds) || seconds < 0 || seconds > MAX_PLAUSIBLE_SECONDS) {
    return null;
  }
  return seconds;
}

/**
 * How much media the player holds ahead of its playhead.
 *
 * Reported alongside latency because the two together locate the time:
 * a large buffer with high latency means the player is being cautious,
 * while a small buffer with high latency means the pipeline is slow.
 */
export function bufferAheadSeconds(buffered: TimeRangesLike | null, currentTime: number): number {
  if (buffered === null) return 0;

  for (let i = 0; i < buffered.length; i++) {
    if (currentTime >= buffered.start(i) && currentTime <= buffered.end(i)) {
      return buffered.end(i) - currentTime;
    }
  }
  return 0;
}
```

- [ ] **Step 5: Run the test**

```bash
pnpm --filter @dougtv/web test
```

Expected: PASS.

- [ ] **Step 6: Write the player component**

Create `apps/web/src/components/player.tsx`:

```tsx
'use client';

import { useCallback, useEffect, useRef, useState } from 'react';
import type Hls from 'hls.js';
import { bufferAheadSeconds, computeLatencySeconds } from '../lib/latency';

const HLS_BASE = process.env.NEXT_PUBLIC_HLS_BASE_URL ?? 'http://localhost:9000/dougtv-hls';
const CONTROL_URL = process.env.NEXT_PUBLIC_CONTROL_URL ?? 'http://localhost:3000';

/**
 * Often enough to see a degradation while it is happening, rarely
 * enough that ten thousand viewers are not a load test of control.
 */
const REPORT_INTERVAL_MS = 5000;

interface Level {
  index: number;
  height: number;
}

export function Player({ slug }: { slug: string }): React.ReactElement {
  const videoRef = useRef<HTMLVideoElement>(null);
  const hlsRef = useRef<Hls | null>(null);

  const [levels, setLevels] = useState<Level[]>([]);
  const [currentLevel, setCurrentLevel] = useState(-1);
  const [latency, setLatency] = useState<number | null>(null);
  const [error, setError] = useState<string | null>(null);

  const src = `${HLS_BASE}/live/${slug}/master.m3u8`;

  useEffect(() => {
    const video = videoRef.current;
    if (video === null) return;

    let cancelled = false;
    let hls: Hls | null = null;

    // hls.js is imported dynamically: it touches browser globals at
    // module scope, and Next renders this file on the server first.
    void import('hls.js').then(({ default: HlsClass }) => {
      if (cancelled) return;

      if (!HlsClass.isSupported()) {
        // Safari plays HLS natively and has no MSE for hls.js to use.
        // Latency there comes from video.getStartDate(); the quality
        // selector is the browser's own.
        video.src = src;
        return;
      }

      hls = new HlsClass({ enableWorker: true });
      hlsRef.current = hls;
      hls.loadSource(src);
      hls.attachMedia(video);

      hls.on(HlsClass.Events.MANIFEST_PARSED, (_event, data) => {
        setLevels(data.levels.map((l, index) => ({ index, height: l.height })));
        void video.play().catch(() => {
          // Autoplay is routinely blocked; the controls are there.
        });
      });

      hls.on(HlsClass.Events.LEVEL_SWITCHED, (_event, data) => {
        setCurrentLevel(data.level);
      });

      hls.on(HlsClass.Events.ERROR, (_event, data) => {
        if (!data.fatal) return;
        // A live stream that has not started yet 404s its playlist.
        // That is the normal state before a broadcaster connects, so
        // it is reported as a message rather than thrown.
        setError(`${data.type}: ${data.details}`);
      });
    });

    return () => {
      cancelled = true;
      hls?.destroy();
      hlsRef.current = null;
    };
  }, [src]);

  const report = useCallback(() => {
    const video = videoRef.current;
    if (video === null) return;

    const playingDate = hlsRef.current?.playingDate ?? null;
    const seconds = computeLatencySeconds(playingDate, Date.now());
    setLatency(seconds);
    if (seconds === null) return;

    const body = {
      channelSlug: slug,
      latencySeconds: seconds,
      bufferSeconds: bufferAheadSeconds(video.buffered, video.currentTime),
      rendition: levels.find((l) => l.index === currentLevel)?.height
        ? `${levels.find((l) => l.index === currentLevel)?.height}p`
        : undefined,
    };

    // keepalive so a report in flight survives the viewer navigating
    // away, and a swallowed rejection so a metrics endpoint being down
    // never interrupts playback.
    void fetch(`${CONTROL_URL}/api/v1/playback-metrics`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
      keepalive: true,
    }).catch(() => undefined);
  }, [slug, levels, currentLevel]);

  useEffect(() => {
    const id = setInterval(report, REPORT_INTERVAL_MS);
    return () => clearInterval(id);
  }, [report]);

  return (
    <div>
      <video ref={videoRef} controls playsInline style={{ width: '100%', maxWidth: 960 }} />

      <div>
        <label htmlFor="quality">Quality </label>
        <select
          id="quality"
          value={currentLevel}
          onChange={(e) => {
            const level = Number(e.target.value);
            setCurrentLevel(level);
            if (hlsRef.current !== null) {
              // -1 hands the decision back to hls.js's ABR, which is
              // the default the spec asks to leave on.
              hlsRef.current.currentLevel = level;
            }
          }}
        >
          <option value={-1}>Auto</option>
          {levels.map((l) => (
            <option key={l.index} value={l.index}>
              {l.height}p
            </option>
          ))}
        </select>
      </div>

      <p>Latency: {latency === null ? '—' : `${latency.toFixed(1)}s`}</p>
      {error !== null && <p role="alert">{error}</p>}
    </div>
  );
}
```

- [ ] **Step 7: Write the route**

Create `apps/web/src/app/watch/[slug]/page.tsx`:

```tsx
import { Player } from '../../../components/player';

// Next 15 hands route params to a server component as a promise.
export default async function WatchPage({
  params,
}: {
  params: Promise<{ slug: string }>;
}): Promise<React.ReactElement> {
  const { slug } = await params;

  return (
    <main>
      <h1>{slug}</h1>
      <Player slug={slug} />
    </main>
  );
}
```

And give the home page a way in — `apps/web/src/app/page.tsx`:

```tsx
import Link from 'next/link';

export default function HomePage() {
  return (
    <main>
      <h1>DougTV</h1>
      <p>
        <Link href="/watch/demo">Watch the demo channel</Link>
      </p>
    </main>
  );
}
```

- [ ] **Step 8: Record the player's configuration**

Append to `.env.example`:

```bash
# ---- apps/web ----
# Where the browser fetches HLS from. Includes the bucket.
NEXT_PUBLIC_HLS_BASE_URL=http://localhost:9000/dougtv-hls
# Where the player posts its latency reports.
NEXT_PUBLIC_CONTROL_URL=http://localhost:3000
```

- [ ] **Step 9: Typecheck, lint and build**

```bash
pnpm --filter @dougtv/web test
pnpm --filter @dougtv/web typecheck
pnpm lint
pnpm --filter @dougtv/web build
```

Expected: PASS throughout. The most likely failure is a type mismatch on `hls.playingDate`, which hls.js types as `Date | null`; `computeLatencySeconds` takes exactly that.

- [ ] **Step 10: Watch a stream in a browser**

With the four processes from Task 13 step 9 still running, and ffmpeg publishing:

```bash
pnpm --filter @dougtv/web dev
open http://localhost:3000/watch/<slug>   # Next's own port; control is on 3000 too — see below
```

`control` also defaults to 3000. Run one of them elsewhere for this check:

```bash
PORT=3100 make run-control
NEXT_PUBLIC_CONTROL_URL=http://localhost:3100 pnpm --filter @dougtv/web dev
```

Expected: video plays, the selector offers 1080p/720p/480p, and the latency readout settles somewhere in the 6–10 second range. Confirm the reports are landing:

```bash
# control's logs should show POSTs; if not, it is CORS.
curl -i -X OPTIONS http://localhost:3100/api/v1/playback-metrics \
  -H 'Origin: http://localhost:3000' -H 'Access-Control-Request-Method: POST'
```

- [ ] **Step 11: Commit**

```bash
git add apps/web .env.example
git commit -m "feat(web): hls.js player with a quality selector and latency reporting"
```

---

# Part E — Prove it

### Task 17: `make stream-test` asserts the whole path

**Files:**

- Modify: `scripts/stream-test.sh`

**Interfaces:**

- Consumes: everything.
- Produces: an end-to-end assertion that runs without OBS, so CI can run it.

**Spec §7's end-to-end row:** ffmpeg publishes a synthetic `lavfi` source; the test asserts segments land in MinIO, the master playlist parses, and all three variants are present. The Phase 1a assertions stay — this extends the script rather than replacing it.

- [ ] **Step 1: Extend the script**

In `scripts/stream-test.sh`, add to the configuration block near the top:

```bash
HLS_BASE="${HLS_BASE:-http://localhost:9000/dougtv-hls}"
CHANNEL_SLUG="${CHANNEL_SLUG:-}"
```

Then, after the existing `end_reason` check and before the invalid-key check, insert:

```bash
echo "==> the channel slug for the session"
if [ -z "$CHANNEL_SLUG" ]; then
  CHANNEL_SLUG=$(psql_q "SELECT c.slug
                           FROM channel.channels c
                           JOIN stream_session.sessions s ON s.channel_id = c.id
                          ORDER BY s.started_at DESC
                          LIMIT 1" | tr -d '[:space:]')
fi
[ -n "$CHANNEL_SLUG" ] || fail "could not determine the channel slug"
echo "    slug = $CHANNEL_SLUG"

echo "==> the master playlist is published"
master=$(curl -fsS "$HLS_BASE/live/$CHANNEL_SLUG/master.m3u8") \
  || fail "master.m3u8 was not readable at $HLS_BASE/live/$CHANNEL_SLUG/master.m3u8"
grep -q '^#EXTM3U' <<<"$master" || fail "master.m3u8 is not a playlist"

echo "==> all three renditions are present"
for rendition in 1080p 720p 480p; do
  grep -q "$rendition/index.m3u8" <<<"$master" \
    || fail "master.m3u8 does not reference $rendition"

  media=$(curl -fsS "$HLS_BASE/live/$CHANNEL_SLUG/$rendition/index.m3u8") \
    || fail "$rendition/index.m3u8 was not readable"

  # PROGRAM-DATE-TIME is what the player computes latency from. A
  # playlist without it publishes no latency series at all.
  grep -q 'EXT-X-PROGRAM-DATE-TIME' <<<"$media" \
    || fail "$rendition/index.m3u8 carries no EXT-X-PROGRAM-DATE-TIME"

  segment=$(grep -m1 '\.ts$' <<<"$media") \
    || fail "$rendition/index.m3u8 lists no segments"

  # Every playlist entry must be fetchable. A 404 here is the
  # segment-before-playlist ordering rule having been broken.
  curl -fsS -o /dev/null "$HLS_BASE/live/$CHANNEL_SLUG/$rendition/$segment" \
    || fail "$rendition/$segment is listed in the playlist but not stored"
  echo "    $rendition ok ($segment)"
done

echo "==> the session recorded its renditions"
renditions=$(psql_q "SELECT renditions FROM stream_session.sessions ORDER BY started_at DESC LIMIT 1")
grep -q '1080p' <<<"$renditions" \
  || fail "the session row has no renditions: $renditions"
echo "    renditions = $renditions"
```

Finally, update the script's header comment to say what it now checks:

```bash
# Phase 1b exit criterion, as an assertion.
#
# Publishes a synthetic stream to a running ingest with ffmpeg, then
# checks that:
#   1. a valid key is accepted and a session row is opened;
#   2. the master playlist and all three renditions are published;
#   3. every segment a playlist lists is actually fetchable;
#   4. the session row is closed, with a reason and its renditions;
#   5. an invalid key is rejected and creates no row.
#
# Assumes control, ingest, transcoder and MinIO are already running.
```

- [ ] **Step 2: Give the publish enough time to produce segments**

Two-second segments and a three-segment playlist mean the previous `DURATION=8` is marginal. Raise the default:

```bash
DURATION="${DURATION:-15}"
```

and increase the settle time after ffmpeg exits from `sleep 2` to:

```bash
# The final segment is written when ffmpeg's stdin closes, and the
# publisher's poll interval plus one upload has to elapse after that.
sleep 4
```

- [ ] **Step 3: Run it against the local stack**

With all four processes running:

```bash
export STREAM_KEY=<the seeded key>
./scripts/stream-test.sh
```

Expected: `PASS`, with each rendition reported ok. A failure on the segment fetch is the ordering rule in Task 8 — check the publisher's logs before suspecting MinIO.

- [ ] **Step 4: Commit**

```bash
git add scripts/stream-test.sh
git commit -m "test: assert the published HLS ladder end to end"
```

---

### Task 18: CI and the in-cluster smoke run

**Files:**

- Modify: `.github/workflows/ci.yml`
- Modify: `.github/workflows/deploy-smoke.yml`

**Interfaces:**

- Consumes: everything built so far.
- Produces: `transcoder`'s image built on every PR, the Go integration tests run, and the whole delivery path reproduced on a runner with real headroom.

**This is where the in-cluster path gets proven**, because this laptop cannot do it — the 6 GB Colima VM was measured at load average 64 building one Go image beside the observability stack, and three x264 encoders is heavier than that.

- [ ] **Step 1: Build the new image in CI**

In `.github/workflows/ci.yml`, add to the `images` job matrix:

```yaml
- name: transcoder
  dockerfile: services/media/transcoder/Dockerfile
```

- [ ] **Step 2: Run the Go integration tests**

Add a job to `.github/workflows/ci.yml`:

```yaml
go-integration:
  name: Go integration — uploader against real MinIO
  runs-on: ubuntu-latest
  steps:
    - uses: actions/checkout@v4
    - uses: actions/setup-go@v5
      with:
        go-version: '1.26'
        cache: true
    # Behind a build tag so `make test` stays Docker-free; the runner
    # has Docker, so this is where it runs.
    - run: go test -tags integration ./services/media/transcoder/... -count=1
```

- [ ] **Step 3: Extend the smoke run**

In `.github/workflows/deploy-smoke.yml`, after the `Deploy control and ingest` step, add:

```yaml
- name: Deploy transcoder
  run: make deploy-transcoder
```

and change the publish step to forward MinIO as well, since the assertions now fetch from it:

```yaml
- name: Publish and assert the whole delivery path
  env:
    STREAM_KEY: ${{ steps.seed.outputs.key }}
  run: |
    kubectl -n dougtv port-forward svc/ingest 1935:1935 8080:8080 &
    kubectl -n dougtv port-forward svc/postgres 5432:5432 &
    kubectl -n dougtv port-forward svc/minio 9000:9000 &
    # Give the forwards time to establish before ffmpeg dials.
    sleep 8
    ./scripts/stream-test.sh
```

Add a trace assertion for the new service after the ingest one:

```yaml
- name: Assert a transcoder trace reached Tempo
  run: ./infra/observability/smoke-trace.sh transcoder
```

And widen the failure diagnostics:

```yaml
kubectl -n dougtv logs -l app.kubernetes.io/name=transcoder --tail=200 --prefix || true
kubectl -n dougtv logs -l app.kubernetes.io/name=ingest --tail=200 --prefix || true
kubectl -n dougtv logs -l app.kubernetes.io/name=minio --tail=100 --prefix || true
```

- [ ] **Step 4: Check the runner can carry it**

The smoke job encodes three renditions of 720p on a two-core runner. Lower the publish resolution in CI rather than letting it time out — in the `Publish and assert` step, set:

```yaml
env:
  STREAM_KEY: ${{ steps.seed.outputs.key }}
  # A standard runner has two cores. 720p in, three renditions
  # out, is already at its limit; 1080p in is beyond it.
  FFMPEG_INPUT_SIZE: 854x480
```

and make the script honour it, in `scripts/stream-test.sh`:

```bash
INPUT_SIZE="${FFMPEG_INPUT_SIZE:-1280x720}"
```

with the two `testsrc=size=...` occurrences using `$INPUT_SIZE`.

Also raise the job's timeout, since transcoding is now part of it:

```yaml
timeout-minutes: 45
```

- [ ] **Step 5: Push and watch**

```bash
git add .github/workflows scripts/stream-test.sh
git commit -m "ci: build transcoder, run Go integration tests, assert delivery in-cluster"
git push
gh run watch
```

Expected: every job green. This is the first proof that the cluster path works at all — nothing before it has been deployed anywhere.

If `deploy-smoke` fails on the transcoder rollout, read `kubectl describe pod` output in the diagnostics step first: the two most likely causes are the `emptyDir` size limit and the read-only root filesystem meeting a `WORK_DIR` that is not the mounted path.

---

### Task 19: The chaos exercise

**Files:**

- Create: `scripts/chaos-1b.sh`
- Modify: `Makefile`

**Interfaces:**

- Consumes: a running local stack.
- Produces: `make chaos` — spec §8.4's three scenarios, each asserted rather than observed.

**The parent spec requires one chaos exercise per phase.** Phase 1b's three are the failure directions this plan declared: the transcoder dying mid-stream, ffmpeg wedging, and `control` going away during a publish attempt. Each one has a prediction, and the script fails if reality disagrees.

- [ ] **Step 1: Write the script**

Create `scripts/chaos-1b.sh`:

```bash
#!/usr/bin/env bash
#
# Phase 1b chaos exercise — spec §8.4.
#
# Three scenarios, each with a prediction the script checks:
#
#   1. Kill transcoder mid-stream. ingest retries once, then terminates
#      the RTMP session with end_reason = downstream_failure.
#   2. Kill ffmpeg directly. The supervisor restarts it and the playlist
#      carries EXT-X-DISCONTINUITY.
#   3. Take control offline during a publish attempt. The publish is
#      refused inside the 200ms budget — fail closed.
#
# Run against the native local stack (make run-control / run-transcoder
# / run-ingest), not the cluster. Each scenario restarts what it killed.
set -euo pipefail

RTMP_URL="${RTMP_URL:-rtmp://localhost:1935/live}"
HLS_BASE="${HLS_BASE:-http://localhost:9000/dougtv-hls}"
DATABASE_URL="${DATABASE_URL:-postgres://dougtv:dougtv@localhost:5432/dougtv}"
STREAM_KEY="${STREAM_KEY:?STREAM_KEY must be set — run \`make seed\` and export it}"
CHANNEL_SLUG="${CHANNEL_SLUG:-demo}"

psql_q() { psql "$DATABASE_URL" -tAc "$1"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
note() { echo; echo "==> $*"; }

publish_background() {
  ffmpeg -hide_banner -loglevel error \
    -re -f lavfi -i "testsrc=size=1280x720:rate=30" \
    -f lavfi -i "sine=frequency=440" \
    -t "${1:-60}" \
    -c:v libx264 -preset ultrafast -tune zerolatency \
    -c:a aac -b:a 128k \
    -f flv "$RTMP_URL/$STREAM_KEY" >/dev/null 2>&1 &
  echo $!
}

pid_of() { pgrep -f "$1" | head -1; }

# ---------------------------------------------------------------- 1
note "Scenario 1: transcoder dies mid-stream"
echo "    prediction: ingest retries once, then ends the session with downstream_failure"

ffmpeg_pid=$(publish_background 40)
sleep 8

transcoder_pid=$(pid_of 'cmd/transcoder|/usr/local/bin/transcoder') \
  || fail "transcoder is not running"
kill -9 "$transcoder_pid"
echo "    killed transcoder (pid $transcoder_pid)"

# The retry window plus the read loop noticing.
sleep 10
wait "$ffmpeg_pid" 2>/dev/null || true

reason=$(psql_q "SELECT end_reason FROM stream_session.sessions ORDER BY started_at DESC LIMIT 1" | tr -d '[:space:]')
[ "$reason" = "downstream_failure" ] \
  || fail "end_reason = '$reason', want downstream_failure — the fail-closed direction did not hold"
echo "    PASS: session ended with $reason"

echo "    restart transcoder now (make run-transcoder), then press enter"
read -r _

# ---------------------------------------------------------------- 2
note "Scenario 2: ffmpeg wedges and is replaced"
echo "    prediction: the supervisor restarts it and the playlist carries EXT-X-DISCONTINUITY"

ffmpeg_pub=$(publish_background 60)
sleep 12

# The transcoder's own ffmpeg, not the publisher's: it is the one
# reading from a pipe rather than from lavfi.
encoder_pid=$(pgrep -f 'ffmpeg.*pipe:0' | head -1) \
  || fail "no transcoding ffmpeg found — is a stream actually live?"
kill -9 "$encoder_pid"
echo "    killed the encoder (pid $encoder_pid)"

sleep 15
playlist=$(curl -fsS "$HLS_BASE/live/$CHANNEL_SLUG/720p/index.m3u8") \
  || fail "the media playlist disappeared after the restart"

grep -q 'EXT-X-DISCONTINUITY' <<<"$playlist" \
  || fail "no EXT-X-DISCONTINUITY after a restart — a player would stall on the timeline break"
echo "    PASS: the playlist announces the discontinuity"

kill "$ffmpeg_pub" 2>/dev/null || true
wait "$ffmpeg_pub" 2>/dev/null || true

# ---------------------------------------------------------------- 3
note "Scenario 3: control is offline during a publish attempt"
echo "    prediction: the publish is refused, inside the 200ms budget"

control_pid=$(pid_of 'nest start|dist/main') || fail "control is not running"
kill -STOP "$control_pid"
echo "    suspended control (pid $control_pid)"

start=$(date +%s%N)
if ffmpeg -hide_banner -loglevel error \
     -f lavfi -i "testsrc=size=320x240:rate=15" -t 3 \
     -c:v libx264 -preset ultrafast \
     -f flv "$RTMP_URL/$STREAM_KEY" >/dev/null 2>&1; then
  kill -CONT "$control_pid"
  fail "the publish was accepted with control unreachable — validation must fail closed"
fi
elapsed_ms=$(( ($(date +%s%N) - start) / 1000000 ))
kill -CONT "$control_pid"
echo "    resumed control"

# Generous compared with the 200ms budget: this measures ffmpeg's whole
# connect-and-be-refused round trip, not the RPC.
[ "$elapsed_ms" -lt 5000 ] \
  || fail "the rejection took ${elapsed_ms}ms — the timeout did not bound it"
echo "    PASS: refused in ${elapsed_ms}ms"

echo
echo "PASS: all three scenarios behaved as predicted"
```

Make it executable:

```bash
chmod +x scripts/chaos-1b.sh
```

- [ ] **Step 2: Add the make target**

Add `chaos` to `.PHONY` and:

```make
chaos: ## Phase 1b chaos exercise — spec §8.4, three scenarios
	./scripts/chaos-1b.sh
```

- [ ] **Step 3: Run it**

With the native stack up and a seeded key exported:

```bash
export STREAM_KEY=<the seeded key>
export CHANNEL_SLUG=<the seeded slug>
make chaos
```

Expected: three `PASS` lines. **Record what actually happened, including anything that surprised you** — the results doc in Task 21 has a section for it, and a chaos exercise whose only output is "it passed" was not worth running.

If scenario 1 reports `publisher_disconnected` rather than `downstream_failure`, the read loop noticed the socket before the pipeline error surfaced. That is a real finding about ordering, not a test bug — write it down, and check `conn.run`'s `pipe.Err()` placement.

- [ ] **Step 4: Commit**

```bash
git add scripts/chaos-1b.sh Makefile
git commit -m "test: chaos exercise for the transcode and delivery failure directions"
```

---

### Task 20: The Phase 1 dashboard

**Files:**

- Create: `infra/observability/dashboards/phase-1-media-pipeline.json`

**Interfaces:**

- Consumes: every instrument declared in this plan and in Phase 1a.
- Produces: a committed dashboard, per the parent spec's "dashboards as artifacts".

**Every panel here is a metric this plan created.** If a panel has no data after a stream, either the instrument is not being recorded or its name is wrong — which is exactly what the dashboard is for.

- [ ] **Step 1: Write the dashboard**

Create `infra/observability/dashboards/phase-1-media-pipeline.json`:

```json
{
  "title": "Phase 1 — Media Pipeline",
  "uid": "dougtv-phase-1",
  "tags": ["dougtv", "phase-1"],
  "timezone": "browser",
  "schemaVersion": 39,
  "refresh": "10s",
  "time": { "from": "now-30m", "to": "now" },
  "panels": [
    {
      "type": "timeseries",
      "title": "Playback latency p50 / p99",
      "description": "The published number. Computed by the player from EXT-X-PROGRAM-DATE-TIME and reported to control.",
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "gridPos": { "h": 8, "w": 12, "x": 0, "y": 0 },
      "targets": [
        {
          "expr": "histogram_quantile(0.50, sum by (le) (rate(playback_latency_seconds_bucket[5m])))",
          "legendFormat": "p50"
        },
        {
          "expr": "histogram_quantile(0.99, sum by (le) (rate(playback_latency_seconds_bucket[5m])))",
          "legendFormat": "p99"
        }
      ]
    },
    {
      "type": "timeseries",
      "title": "Segment upload duration p50 / p99",
      "description": "If this dominates the latency breakdown, an origin service becomes justifiable — with a measurement behind it.",
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "gridPos": { "h": 8, "w": 12, "x": 12, "y": 0 },
      "targets": [
        {
          "expr": "histogram_quantile(0.50, sum by (le, kind) (rate(segment_upload_duration_seconds_bucket[5m])))",
          "legendFormat": "p50 {{kind}}"
        },
        {
          "expr": "histogram_quantile(0.99, sum by (le, kind) (rate(segment_upload_duration_seconds_bucket[5m])))",
          "legendFormat": "p99 {{kind}}"
        }
      ]
    },
    {
      "type": "stat",
      "title": "Active publishers",
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "gridPos": { "h": 5, "w": 6, "x": 0, "y": 8 },
      "targets": [{ "expr": "sum(rtmp_sessions_active)", "legendFormat": "rtmp" }]
    },
    {
      "type": "stat",
      "title": "Active transcodes",
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "gridPos": { "h": 5, "w": 6, "x": 6, "y": 8 },
      "targets": [{ "expr": "sum(transcoder_sessions_active)", "legendFormat": "transcoding" }]
    },
    {
      "type": "timeseries",
      "title": "Frames dropped by the bounded pipeline",
      "description": "Non-zero means ingest's buffer filled and it dropped to the next keyframe — the backpressure policy doing its job.",
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "gridPos": { "h": 8, "w": 12, "x": 12, "y": 8 },
      "targets": [
        {
          "expr": "sum(rate(ingest_frames_dropped_total[5m]))",
          "legendFormat": "dropped/s"
        }
      ]
    },
    {
      "type": "timeseries",
      "title": "Encoder restarts by cause",
      "description": "Every restart puts an EXT-X-DISCONTINUITY in front of a viewer.",
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "gridPos": { "h": 8, "w": 12, "x": 0, "y": 13 },
      "targets": [
        {
          "expr": "sum by (cause) (rate(encoder_restarts_total[5m]))",
          "legendFormat": "{{cause}}"
        }
      ]
    },
    {
      "type": "timeseries",
      "title": "Downstream reconnects and failures",
      "description": "ingest -> transcoder. A failure here ends a broadcast: spec §3.4, fail closed.",
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "gridPos": { "h": 8, "w": 12, "x": 12, "y": 16 },
      "targets": [
        {
          "expr": "sum(rate(ingest_downstream_reconnects_total[5m]))",
          "legendFormat": "reconnects/s"
        },
        {
          "expr": "sum(rate(ingest_downstream_failures_total[5m]))",
          "legendFormat": "failures/s"
        }
      ]
    },
    {
      "type": "timeseries",
      "title": "Publish rejections by reason",
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "gridPos": { "h": 8, "w": 12, "x": 0, "y": 21 },
      "targets": [
        {
          "expr": "sum by (reason) (rate(ingest_publish_rejected_total[5m]))",
          "legendFormat": "{{reason}}"
        }
      ]
    },
    {
      "type": "timeseries",
      "title": "Player buffer depth p50",
      "description": "Read with latency: a deep buffer with high latency is a cautious player, a shallow one is a slow pipeline.",
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "gridPos": { "h": 8, "w": 12, "x": 12, "y": 24 },
      "targets": [
        {
          "expr": "histogram_quantile(0.50, sum by (le) (rate(playback_buffer_seconds_bucket[5m])))",
          "legendFormat": "p50"
        }
      ]
    }
  ]
}
```

- [ ] **Step 2: Check the metric names against reality**

The `_total` suffixes above are what the Prometheus exporter appends to counters; the instruments themselves are declared without them. Confirm rather than trust:

```bash
# with the native stack running and a stream published
kubectl -n observability port-forward svc/kube-prometheus-stack-prometheus 9090:9090 &
curl -fsS 'http://localhost:9090/api/v1/label/__name__/values' \
  | tr ',' '\n' | grep -E 'playback_|segment_upload|encoder_restarts|ingest_|transcoder_'
```

Expected: every name used in the dashboard appears. Any that does not is either a naming mistake or an instrument that has never recorded — fix whichever it is before moving on.

- [ ] **Step 3: Load it in Grafana**

```bash
kubectl -n observability port-forward svc/kube-prometheus-stack-grafana 3001:80 &
# then http://localhost:3001 (admin / dougtv) -> Dashboards -> Import -> upload the JSON
```

Expected: panels render, and after a publish, at least the session-count and upload-duration panels carry data.

- [ ] **Step 4: Commit**

```bash
git add infra/observability/dashboards/phase-1-media-pipeline.json
git commit -m "feat(observability): Phase 1 media pipeline dashboard"
```

---

### Task 21: Measure it, calibrate it, and write it down

**Files:**

- Create: `docs/measuring-phase-1b.md`
- Create: `docs/phase-1b-results.md`
- Modify: `CLAUDE.md`
- Modify: `README.md`
- Modify: `docs/superpowers/plans/2026-08-20-phase-1b-transcode-and-delivery.md` (tick the boxes)

**Interfaces:**

- Consumes: everything.
- Produces: the phase's exit criterion, discharged — "OBS to browser at three renditions, glass-to-glass measured, with a per-stage breakdown".

**Spec §6 requires all three mechanisms, and this task runs all three.** The continuous series is already shipping. What remains is the calibration — a photograph — and the breakdown that locates the time.

- [ ] **Step 1: Write down the method before taking any number**

Create `docs/measuring-phase-1b.md`, modelled on `docs/measuring-phase-1a.md`: for each figure, the exact command, the environment, the sample size, and what it does not cover. Write it first, so the numbers cannot be chosen after the fact.

Cover at least:

- **Latency series** — where it comes from (the player, from `EXT-X-PROGRAM-DATE-TIME`), how it reaches Grafana, and its known biases: it includes the player's own buffer, and it is one viewer on the same machine as the encoder.
- **Calibration** — the clock-in-frame method in step 3 below.
- **Per-stage breakdown** — which span or metric supplies each stage.
- **Environment** — machine, ffmpeg version, whether the observability stack was running (it changes the numbers), input resolution, and preset.

- [ ] **Step 2: Take the continuous measurement**

Run the native stack, publish for five minutes, and watch the dashboard.

```bash
export STREAM_KEY=<key>
DURATION=300 ./scripts/stream-test.sh &
# open the player at /watch/<slug> and leave it playing
```

Record p50 and p99 `playback_latency_seconds` from Grafana over the run, plus buffer depth, upload duration, and any restarts.

- [ ] **Step 3: Calibrate — the photograph**

Spans and stamps can both be wrong in the same direction; a photograph cannot.

```bash
# A visible millisecond clock as the source.
ffmpeg -re -f lavfi -i "testsrc=size=1280x720:rate=30" \
  -vf "drawtext=text='%{localtime\:%H\\\\\\:%M\\\\\\:%S}.%{eif\:mod(n\,30)*33\:d\:3}':fontsize=48:fontcolor=white:x=40:y=40" \
  -f lavfi -i "sine=frequency=440" \
  -t 120 -c:v libx264 -preset ultrafast -tune zerolatency -c:a aac \
  -f flv "rtmp://localhost:1935/live/$STREAM_KEY"
```

Put the player and a system clock side by side on screen, take one screenshot, and read the difference. Save it as `docs/images/phase-1b-calibration.png` and reference it from the results.

Compare with the automated series. **If they disagree by more than a segment duration, the series is wrong** — say so in the results and find out why before publishing the number.

- [ ] **Step 4: Take the breakdown**

For one segment, account for every second between the publisher and the screen:

| Stage                     | Where the number comes from                                                                               |
| ------------------------- | --------------------------------------------------------------------------------------------------------- |
| `rtmp.receive` → pipeline | the `rtmp.connection` span in Tempo                                                                       |
| encode + package          | segment duration plus ffmpeg's own lag: compare a segment's `EXT-X-PROGRAM-DATE-TIME` with its file mtime |
| publish poll              | `UPLOAD_POLL_INTERVAL` — a known constant, up to 200ms                                                    |
| upload                    | `segment_upload_duration_seconds`                                                                         |
| playlist visibility       | up to one poll interval plus one upload                                                                   |
| player buffer             | `playback_buffer_seconds`                                                                                 |

The stages must roughly sum to the measured latency. **If they do not, the gap is the finding** — an unaccounted three seconds is more interesting than a tidy total, and it is what the whole exercise is for.

- [ ] **Step 5: Write the results**

Create `docs/phase-1b-results.md`, following `docs/phase-1a-results.md`'s structure exactly — it is the format that made 1a's results useful:

- Header: date, plan, spec, method, exit criterion, and a plain verdict.
- **What was measured** — the table, with budgets and verdicts.
- **The latency breakdown** — stage by stage, summing (or not) to the measured figure.
- **Calibration** — the photograph, and whether it agreed.
- **Encoders verified** — ffmpeg, and OBS if it is installed by now. `docs/phase-1a-results.md` left OBS unverified; the parent spec's exit criterion names it, so either verify it here or restate plainly that it is still open.
- **What broke first** — the single most valuable section in the 1a results. Whatever cost the most time goes here.
- **What surprised me.**
- **The chaos exercise** — what each scenario actually did, not just that it passed.
- **What is not proven** — the honest limits: one viewer, one machine, one channel, a synthetic source, no CDN, no LL-HLS.
- **What Phase 2 should know** — this is what the next plan reads first. At minimum: whether the MinIO PUT dominates (and therefore whether an origin service is now justified by measurement), how HTTP/2 flow control and the bounded pipeline actually interacted under a stalled encoder, and what the `ingest_frames_dropped_total` counter finally read against a consumer that could genuinely stall — the number Phase 1a could not produce.

- [ ] **Step 6: Update the project's own documentation**

In `CLAUDE.md`:

- Phase table: mark **1b ✅ Done**, and mark **2** as ⬜ Next.
- Commands: add `make run-transcoder`, `make deploy-transcoder`, `make chaos`, and note that `make test-int` now runs Go integration tests too.
- Add to the conventions section anything this phase established that is easy to undo by accident. Candidates, each of which cost real time to get right:
  - **`-hls_flags +temp_file` is load-bearing.** Without it the publisher uploads segments ffmpeg is still writing.
  - **Segments upload before the playlists that name them.** Reversing it 404s the live edge.
  - **A restarted ffmpeg needs the FLV file header _and_ the sequence headers replayed.** Codec configuration with no container makes it exit immediately.
  - **`transcoder`'s image is Alpine, not distroless**, because it executes ffmpeg — with the numeric UID rule unchanged.
  - **Playlists are served `no-cache`; segments are immutable.**
- Update the "what Phase 1a left behind" section so it describes 1b's state instead.

In `README.md`: the new services, the new commands, and how to watch a stream locally.

- [ ] **Step 7: Tick the plan**

Go through this plan and check every box. Phase 0's and Phase 1a's plans were both left entirely unticked, which is why neither records what happened and why `docs/phase-*-results.md` had to exist to say so. Ticking as you go costs nothing; reconstructing afterwards costs an afternoon.

- [ ] **Step 8: Run everything, one last time**

```bash
make lint
make test
make test-int
```

Expected: all green. Then, per `superpowers:verification-before-completion`, paste the actual output into the results doc rather than asserting it passed.

- [ ] **Step 9: Commit and push**

```bash
git add docs CLAUDE.md README.md
git commit -m "docs: Phase 1b results, the latency breakdown, and updated guidance"
git push
gh run watch
```

---

## Self-review

Checked against `docs/superpowers/specs/2026-08-20-phase-1-media-pipeline-design.md`, §3 through §9 (§1, §2 and §4.1–§4.3 were Phase 1a's).

| Spec section | Requirement                                                                                            | Task       |
| ------------ | ------------------------------------------------------------------------------------------------------ | ---------- |
| §3.1         | One ffmpeg, three renditions, 2s segments, keyframes pinned                                            | 5          |
| §3.2         | Temp dir → Go uploader → MinIO; segment before playlist                                                | 7, 8       |
| §3.3         | Supervise output not liveness; restart with discontinuity; bounded budget                              | 6          |
| §3.4         | `ingest → transcoder` retries once, then fails closed                                                  | 12         |
| §3.5         | Per-stream isolation: process, directory, goroutine, labels                                            | 9          |
| §4.1         | `stream_session.renditions` populated                                                                  | 14         |
| §4.4         | `control` owns `POST /api/v1/playback-metrics`                                                         | 15         |
| §5           | Master + three variants in MinIO; hls.js player; CORS; public bucket                                   | 2, 16      |
| §6           | Continuous series, calibration photograph, per-stage breakdown                                         | 15, 16, 21 |
| §7           | testcontainers against real MinIO; end-to-end `make stream-test`                                       | 7, 17      |
| §8.1         | `encoder_restarts`, `segment_upload_duration_seconds`, `playback_latency_seconds`; committed dashboard | 4, 15, 20  |
| §8.2         | MinIO in Compose and k8s; `deploy-smoke` extended                                                      | 2, 18      |
| §8.3         | Native development loop; cluster proven in CI                                                          | 13, 18     |
| §8.4         | Three chaos scenarios                                                                                  | 19         |

Two spec items are deliberately not implemented, and both are named in the deviations section: renditions travel on `EndSession` rather than a new RPC (§4.1's _when_, not its _what_), and `transcoder` ships on Alpine rather than distroless.

Everything in §10 stays out of scope: no auth, no LL-HLS, no recording, no thumbnails, no NATS, no adaptive backpressure, no loadgen.

---

## Execution

Twenty-one tasks. Parts A–B build `transcoder` against nothing; Part C rewires `ingest`; Part D adds persistence and the player; Part E proves it and writes it down.

The first moment video actually moves end to end is **Task 13, step 9**. If something is going to be wrong in a way no unit test caught, it will be wrong there — which is why that step is a manual run with explicit checks rather than a `make` target.
