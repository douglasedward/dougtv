# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Read this first

`dougtv` is a live-streaming platform built as a **learning vehicle and portfolio piece**: no real users, ~50 hrs/week, depth prioritised over breadth. That goal drives every architectural decision here; optimising for shipping speed or operational simplicity will produce the wrong advice.

**Before any work, read the files in `context/`.** They are the working context. This file only points at them and holds the commands.

| File                           | Read it for                                                              |
| ------------------------------ | ------------------------------------------------------------------------ |
| `context/progress-tracker.md`  | Current phase, what's done, what's next, open questions. **Start here.** |
| `context/architecture.md`      | Services, boundaries, storage ownership, contracts, invariants           |
| `context/code-standards.md`    | Go/TS/NestJS conventions, the shutdown sequence, fixes not to revert     |
| `context/ai-workflow-rules.md` | How work is scoped, protected files, what "done" means for a task        |
| `context/project-overview.md`  | Goals, the core flow, scope, success criteria per phase                  |
| `context/ui-context.md`        | `apps/web` visual conventions (mostly undecided, on purpose)             |

The specs in `docs/superpowers/specs/` are authoritative for intent. The plans in `docs/superpowers/plans/` are the task lists; their checkboxes are not ticked, so `progress-tracker.md` is the record of progress. When a context file and a spec disagree, the spec wins, and you fix the context file.

Keep `context/` current as you work: `ai-workflow-rules.md` says which file each kind of change updates.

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

`infra/compose/docker-compose.yml` (the production-like stack) is broken and slated for deletion. Use the two files above, not that one.

## Tooling traps

- **`make test` runs without Docker; `make test-int` needs it.** testcontainers reads `DOCKER_HOST` and a fixed list of socket paths but **not** the Docker CLI's active context, so with Colima it reports "Could not find a working container runtime strategy" while `docker info` works fine. `services/control/test/support/docker-host.ts` resolves this as a jest `globalSetup`; it is a no-op on Linux and in CI. Go's `-tags integration` tests have no such helper: export both `DOCKER_HOST="unix://$HOME/.colima/default/docker.sock"` and `TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE="/var/run/docker.sock"` by hand — the second is needed because Ryuk bind-mounts the socket from inside the Colima VM, where it sits at the standard path regardless of where the host sees it (without it: `error while creating mount source path ... operation not supported`).
- **`pnpm lint` runs the per-package pass and then a root ESLint pass.** The root pass is the one that enforces module boundaries: `boundaries/elements` patterns are repo-root-relative, so under turbo's per-package working directory nothing matches and the rule silently enforces nothing. Do not reduce `lint` back to `turbo lint`.
- **`buf` is a workspace devDependency** (`@bufbuild/buf` in `packages/proto`), not a system tool. Both `pnpm lint` and `pnpm build` shell out to it, so a `brew`-only `buf` passes locally and fails in CI. That is exactly how it broke the first time. Keep it declared.
- **`make` excludes `node_modules` from the Go package list.** A vendored Go package with no `go.mod` gets absorbed into this module and would otherwise be built, vetted and tested. Use the same `go list ./... | grep -v /node_modules/` guard in any new target.
- **k3s has no macOS build.** The cluster is k3d (k3s in Docker). Never run the `get.k3s.io` installer here.
- **Do not build images while the observability stack is running locally.** The 6 GB Colima VM hit load average 64 doing that. In-cluster verification belongs in CI.
- **MinIO's images are gone from every public registry** — Docker Hub first, then `quay.io/minio/*` (anonymous pulls return 401) — and `github.com/minio/minio` is archived. The S3 origin is **SeaweedFS** (`chrislusf/seaweedfs`, pinned), per 1b plan deviation 6. Do not reintroduce a MinIO image. `minio-go` stays as the client: it is a generic S3 SDK.
- **Colima shares only `$HOME` into its VM.** A bind mount from outside it (e.g. `/tmp`) arrives in the container as an empty directory, so a config file mounted that way is read as a directory. Copy files in (`docker cp`, testcontainers' `WithFiles`) or keep them under `$HOME`.
