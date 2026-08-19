# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Read this first: the repo does not match its own design docs yet

`dougtv` is a live-streaming platform built as a **learning vehicle and portfolio piece** — no real users, ~50 hrs/week, depth prioritised over breadth. That goal drives every architectural decision here; optimising for shipping speed or operational simplicity will produce the wrong advice.

The working tree is still the **original scaffold**: 22 hello-world services, 3 frontends, Docker Swarm. An architecture reframe has been designed and approved but **not implemented**. Two documents are authoritative and supersede anything the code implies:

- `docs/superpowers/specs/2026-08-06-dougtv-architecture-reframe-design.md` — target architecture
- `docs/superpowers/plans/2026-08-06-phase-0-foundation.md` — 16-task plan to get there

**Before proposing changes, check which world you're in.** If Phase 0 hasn't run (`services/control/identity/` still exists → it hasn't), the code is scheduled for deletion and there is little point improving it.

## Do not "fix" these — they are known and scheduled

The scaffold has nine catalogued defects, all addressed in Phase 0 (plan §7). Do not spend time diagnosing them:

1. Go Dockerfiles `COPY go.mod go.sum` — there is no `go.sum` (no Go deps exist yet)
2. NestJS Dockerfiles copy only the service's `node_modules`, which under pnpm is symlinks into a root store that is never copied → images fail at runtime
3. `infra/compose/docker-compose.yml` declares `condition: service_healthy` for services whose healthchecks live in a different file → compose rejects it
4. Twelve packages declare `"lint": "eslint src"` with no eslint dependency and no config anywhere
5. No `.dockerignore`, so `COPY . .` ships `node_modules` into every build context
6. Tailwind in `apps/web` has a config but no `postcss.config`, no `globals.css`, no import → emits nothing
7. `packages/proto/buf.gen.yaml` names a plugin that does not exist (`buf.build/protocolbuffers/ts`; the real one is `bufbuild/es`), and there is no `buf.yaml`
8. NestJS services declare `"test": "jest"` with no jest config
9. No README, CI, migrations, `.env.example`, or health endpoints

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
- **Integration tests use real infrastructure (testcontainers), not mocks.** A mocked NATS encodes beliefs about JetStream; discovering those beliefs are wrong is the point.
- **Phase exit criteria are measurements, not features.** "Chat works" is not a checkpoint; "10k connections, p99 published, postmortem of the first failure" is.
- Conventional Commits. Commit after each plan task.

## Phases

Work follows the live-stream path. Each phase gets its own implementation plan written just before it starts.

| Phase | Scope                                                   | Exit criterion                                           |
| ----- | ------------------------------------------------------- | -------------------------------------------------------- |
| 0     | Topology collapse, defect fixes, k3d, observability, CI | Go service deploys via CI, traces queryable in Tempo     |
| 1     | RTMP ingest → transcode ladder → HLS → player           | OBS to browser at three renditions, latency measured     |
| 2     | NATS JetStream spine, envelope, idempotent consumers    | Consumer killed and replayed with zero duplicate effects |
| 3     | `ws-gateway` + `chat` under load; moderation hop        | 10k connections, published p99, degradation postmortem   |
| 4     | Events → ClickHouse → live dashboard                    | Sub-second viewer graph under 10k simulated viewers      |

## Commands

**Most of these do not work yet** — making them work is Phase 0. Current state noted per command.

```bash
pnpm install                  # works
pnpm build                    # works (Next.js apps only)
pnpm test                     # FAILS — no jest config in any service
pnpm lint                     # FAILS — no eslint dependency or config
go build ./...                # works (trivially — 8 hello-world files)
go test ./...                 # no test files exist
```

After Phase 0, the `Makefile` is the entry point:

```bash
make test                     # go test -race + pnpm test
make lint                     # pnpm lint + go vet
make cluster-up               # k3d cluster
make observability            # Prometheus, Grafana, Tempo, Loki, OTel Collector
make deploy                   # build, import, deploy ws-gateway
make smoke                    # assert traces reach Tempo — the Phase 0 exit criterion
make cluster-down
```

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

## Executing the Phase 0 plan

The plan is written for task-by-task execution with review between tasks — see its header. Each task ends with an independently testable deliverable and a commit. Two tasks deviate from the spec and say so inline: Task 1 deletes five services rather than stubbing them, and Task 12 uses k3d rather than k3s.
