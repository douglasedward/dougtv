# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Read this first

`dougtv` is a live-streaming platform built as a **learning vehicle and portfolio piece** — no real users, ~50 hrs/week, depth prioritised over breadth. That goal drives every architectural decision here; optimising for shipping speed or operational simplicity will produce the wrong advice.

**Phase 0 is complete** (as of 2026-08-19). The 22-service scaffold is gone. What exists: `services/control` (one NestJS app, ten modules), `services/edge/ws-gateway` (Go, the instrumentation template), `packages/go/{telemetry,health,shutdown}`, `packages/proto`, a k3d cluster definition with k8s manifests, a Helm-installed observability stack, and GitHub Actions CI. `make smoke` asserts the Phase 0 exit criterion: a ws-gateway trace is queryable in Tempo.

Two documents are authoritative for _intent_:

- `docs/superpowers/specs/2026-08-06-dougtv-architecture-reframe-design.md` — target architecture
- `docs/superpowers/plans/2026-08-06-phase-0-foundation.md` — the 16-task plan that has now run

Note the plan's checkboxes were never ticked during execution, so it does not record progress — trust the filesystem over the checkboxes. Phase 1 needs its own plan written before it starts.

## The scaffold's nine defects are all closed

All nine catalogued defects were fixed during Phase 0. Do not re-diagnose them; the interesting part is the shape of the fixes, several of which are load-bearing and easy to undo by accident:

- **`USER` in a Go image must be numeric** (`65532:65532`, not `nonroot:nonroot`). With `runAsNonRoot: true` the kubelet has to verify the user is not root and cannot resolve a name from the image's `/etc/passwd`. Changing it back makes every pod fail with `CreateContainerConfigError`.
- **`control`'s image is built with `pnpm deploy`**, which writes a self-contained tree. Copying the service's own `node_modules` ships symlinks into a store the image never receives. Note `--legacy` is a pnpm 10 flag and is rejected by the pinned pnpm 9.15.0.
- **The OTel Collector chart creates no Service in `mode: daemonset`** unless `service.enabled: true` is set, so exporters resolve to nothing without it.
- **Tempo's query API is on 3200.** 3100 is Loki's port.
- **`make deploy` force-restarts the deployment** because the image tag never changes, so `kubectl apply` alone is a no-op and pods keep serving the previous binary.

Still genuinely absent, deferred by the plan: database migrations (Phase 1, when schema exists) and the services listed in the phase table below.

## Architecture decisions and why they hold

These were argued through deliberately. Reversing one needs a reason, not a preference.

**Service count is allocated by learning-per-hour, not domain tidiness.** 22 services → 7. A separate process must earn its existence with a distinct scaling profile, a distinct runtime, or a hard problem worth isolating.

**Ten NestJS CRUD services collapse into one `services/control` app with ten modules.** The tenth CRUD service teaches nothing the second did, and two of them already shared a Postgres database — every cost of the microservice split with none of the benefit. Boundaries survive as lint-enforced module boundaries (`eslint-plugin-boundaries`): cross-module imports must go through a module's `index.ts`. **Do not suggest re-splitting these into services** unless there's a measurement justifying it.

**Services are created in the phase that builds them, not scaffolded up front.** Empty services teach nothing and read as unapplied judgment. If a service directory doesn't exist, that's deliberate — check the phase table below before creating one.

**The Go depth tier is where the hours go.** `ws-gateway` (backpressure, 10k connections, drain), `ingest` (RTMP lifecycle), `chat` (ordering, fanout — absorbs `presence`), `transcoder` (ffmpeg ladder — absorbs `thumbnail`), `analytics/ingest` (batching, dedup). Python is retained only for `ml/moderation`.

**Protobuf is the single schema source** for both gRPC and events. Hand-written contract types are a bug — the previous TS-only event interfaces were unusable from Go, which was the whole problem.

**k3s, not Docker Swarm.** On macOS that means **k3d** (k3s in Docker) — k3s has no native macOS build. Never run the `get.k3s.io` installer here.

## Conventions that apply to all new code

- **Every service** initialises telemetry, exposes `/healthz` and `/readyz`, and registers a graceful-shutdown sequence. Template: `services/edge/ws-gateway/cmd/ws-gateway/main.go` (after Phase 0 Task 10).
- **Liveness and readiness are different.** Liveness must never depend on anything external, or a dependency blip restarts healthy pods.
- **No unbounded queues.** Every buffer declares a capacity and a documented policy for what happens when it fills. Unbounded Go channels turn a slow consumer into an OOM twenty minutes later and hide the backpressure decision that is the point of the project.
- **One writer per store.** Postgres ← `control`; ClickHouse ← `analytics/ingest`; Redis is ephemeral only, never authoritative; Meilisearch is derived from events, never written directly.
- **Every synchronous dependency declares a timeout, a breaker, and a failure direction.** `ingest → control` key validation fails **closed**; `chat → moderation` fails **open** at 25ms; `ws-gateway → chat` presence fails **open**. Getting this per-dependency call right is most of what designing for partial failure means.
- **Database migrations run as a Kubernetes `Job` before rollout, never as an init container.** An init container runs once per replica, so N replicas race the same migration on every restart.
- **Stream keys are hashed with SHA-256, not a password KDF.** A 32-byte random bearer token has no dictionary to attack, and argon2 would spend most of ingest's 200 ms budget on every publish. Password hashing arrives with passwords.
- **Every gRPC client calls `cc.Connect()` at startup.** `grpc.NewClient` dials lazily, so without it the first RPC pays connection establishment inside its timeout budget — which rejected the first broadcaster after every rollout until it was found.
- **Integration tests use real infrastructure (testcontainers), not mocks.** A mocked NATS encodes beliefs about JetStream; discovering those beliefs are wrong is the point.
- **Phase exit criteria are measurements, not features.** "Chat works" is not a checkpoint; "10k connections, p99 published, postmortem of the first failure" is.
- Conventional Commits. Commit after each plan task.

## The shutdown sequence is load-bearing — do not simplify it

On SIGTERM, `main.go` does this in order, and each step exists for a reason:

1. **`reg.BeginDraining()`** — `/readyz` starts returning 503 `{"status":"draining"}`. `/healthz` deliberately keeps returning 200: a draining pod is shutting down on purpose, not wedged, and failing liveness would have the kubelet restart it mid-drain.
2. **Wait `DRAIN_DELAY` (default 5s), still serving.** Kubernetes only removes a pod from Service endpoints after a readiness probe fails, and that removal takes time to reach every kube-proxy. Close the listener first and requests keep arriving at a dead socket. The process holds this window itself rather than using a preStop hook, because distroless has no shell for `sleep` and an `httpGet` hook returns immediately.
3. **`teardown.Execute`** — hooks run in reverse registration order, so the HTTP server drains before telemetry is torn down and final spans still have somewhere to go.

`DRAIN_DELAY` is spent _inside_ `SHUTDOWN_TIMEOUT` (the teardown sequence gets `SHUTDOWN_TIMEOUT - DRAIN_DELAY`), so `SHUTDOWN_TIMEOUT` stays the single number that must sit below the pod's `terminationGracePeriodSeconds`. Config rejects `DRAIN_DELAY >= SHUTDOWN_TIMEOUT`.

**Telemetry is registered with `AddNonCritical`.** An unreachable collector makes the exporter error on flush, and a service that drained every connection correctly must not exit non-zero because its traces had nowhere to go — telemetry fails open on the way out, consistent with the per-dependency failure-direction rule above. Anything owning user-visible state uses `Add`, whose failure does fail the sequence.

## Phases

Work follows the live-stream path. Each phase gets its own implementation plan written just before it starts. **Phase 1 is split into two plans** — hand-rolled RTMP and the cross-service media stream are each substantial — which is a deliberate amendment to the one-plan-per-phase convention, for this phase only.

| Phase | Scope                                                   | Exit criterion                                           | Status  |
| ----- | ------------------------------------------------------- | -------------------------------------------------------- | ------- |
| 0     | Topology collapse, defect fixes, k3d, observability, CI | Go service deploys via CI, traces queryable in Tempo     | ✅ Done |
| 1a    | RTMP ingest + control persistence and gRPC              | Publisher holds a session; bad key refused <200ms        | ✅ Done |
| 1b    | Transcode ladder → HLS → MinIO → player                 | OBS to browser at three renditions, latency measured     | ⬜ Next |
| 2     | NATS JetStream spine, envelope, idempotent consumers    | Consumer killed and replayed with zero duplicate effects | ⬜      |
| 3     | `ws-gateway` + `chat` under load; moderation hop        | 10k connections, published p99, degradation postmortem   | ⬜      |
| 4     | Events → ClickHouse → live dashboard                    | Sub-second viewer graph under 10k simulated viewers      | ⬜      |

## Commands

The `Makefile` is the entry point; all of these work.

```bash
make test                     # go test -race + pnpm test
make lint                     # pnpm lint + go vet
make cluster-up               # k3d cluster
make observability            # Prometheus, Grafana, Tempo, Loki, OTel Collector
make deploy                   # build, import, deploy ws-gateway
make smoke                    # assert traces reach Tempo — the Phase 0 exit criterion
make cluster-down

make infra-up                 # Postgres/Redis/NATS in Compose, for native development
make migrate                  # apply control's migrations to local Postgres
make seed                     # create a channel and print its stream key (printed once)
make run-control              # control natively, against local Postgres
make run-ingest               # ingest natively, against local control
make test-int                 # control's integration suite against real Postgres (needs Docker)
make stream-test              # publish with ffmpeg and assert the session was recorded
make deploy-control           # build, migrate via Job, deploy
make deploy-ingest            # build, import, deploy
```

`make test` runs without Docker; `make test-int` needs it. testcontainers reads
`DOCKER_HOST` and a fixed list of socket paths but **not** the Docker CLI's
active context, so with Colima it reports "Could not find a working container
runtime strategy" while `docker info` works fine. `services/control/test/support/docker-host.ts`
resolves this as a jest `globalSetup`; it is a no-op on Linux and in CI.

**`pnpm lint` runs the per-package pass and then a root ESLint pass.** The root
pass is the one that enforces module boundaries: `boundaries/elements` patterns
are repo-root-relative, so under turbo's per-package working directory nothing
matches and the rule silently enforces nothing. Do not reduce `lint` back to
`turbo lint`.

`buf` is a workspace devDependency (`@bufbuild/buf` in `packages/proto`), not a system tool. Both `pnpm lint` and `pnpm build` shell out to it, so a `brew`-only `buf` passes locally and fails in CI — that is exactly how it broke the first time. Keep it declared.

`make` deliberately excludes `node_modules` from the Go package list: a vendored Go package with no `go.mod` gets absorbed into this module and would otherwise be built, vetted and tested. Use the same `go list ./... | grep -v /node_modules/` guard in any new target.

Running a single test:

```bash
go test ./packages/go/telemetry/... -run TestFromEnv -v
pnpm --filter @dougtv/control test -- -t 'reports readiness'
```

Local infrastructure (Postgres, Redis, NATS, ClickHouse, Meilisearch):

```bash
docker compose -f infra/compose/docker-compose.infra.yml \
               -f infra/compose/docker-compose.dev.yml up
```

Note `infra/compose/docker-compose.yml` (the production-like stack) is broken and slated for deletion — use the two files above, not that one.

## Phase 0 is done; what it left behind

The plan deviated from the spec in two places and said so inline: Task 1 deleted five services rather than stubbing them, and Task 12 used k3d rather than k3s. Both stand.

Two things the plan asserted that turned out not to work, and were corrected — do not reintroduce either:

- **`kubectl logs --previous` cannot prove a graceful drain after a rollout.** It reads the previous _container_ of a pod that still exists; a rollout deletes the old pods outright and their logs go with them. To assert draining, stream a pod's logs to a file, delete that pod, then grep for `stopped cleanly`. `.github/workflows/deploy-smoke.yml` does it this way.
- **An `httpGet` preStop hook does not delay anything.** It returns in milliseconds, so it is not a substitute for the `sleep 5` used to cover endpoint-removal propagation — and distroless has no shell to run `sleep` with. The deployment therefore has no preStop hook at all; the process owns its drain window. See the shutdown section above.
