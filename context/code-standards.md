# Code Standards

## General

- **Comments explain why, not what.** The existing code sets the register:
  a comment exists when the reason for a line would otherwise be lost.
- **Every buffer is bounded** and says in a comment what happens when it
  fills.
- **Integration tests use real infrastructure (testcontainers), not mocks.** A
  mocked NATS encodes beliefs about JetStream; discovering those beliefs are
  wrong is the point. `make test` must run without Docker; anything needing
  Docker goes behind `make test-int`.
- **Test-first where behaviour is subtle.** Derive assertions from the
  arithmetic, not intuition. Two of Phase 1a's three test failures were wrong
  tests, e.g. `16<<20` truncating to zero in RTMP's 24-bit length field.
- **Fix root causes.** The nine Phase 0 defects are closed. Do not undo their
  fixes (listed under Load-bearing fixes below).
- Conventional Commits, lowercase after the colon, describing behaviour, not
  the file list. Commit after each plan task. No `Co-Authored-By` trailers, no
  tool-attribution footers.

## Go

- Go 1.26 (`go.mod`, `golang:1.26-alpine` builders, CI). Module
  `github.com/douglasedward/dougtv`.
- Service template: `services/edge/ingest/cmd/ingest/main.go`. Copy its shape
  for every new service.
- Config comes from the environment through `packages/go/envcfg`, is
  validated at startup, and does no I/O.
- **OTel instrument names carry no `_total` suffix.** The Prometheus exporter
  appends it; `x_total` would surface as `x_total_total`.
- `gofmt` clean, `go vet` clean, `go test -race` in `make test`.
- Any new Make target listing Go packages uses
  `go list ./... | grep -v /node_modules/`. A vendored Go package with no
  `go.mod` would otherwise be absorbed into this module.

### The shutdown sequence is load-bearing. Do not simplify it

On SIGTERM, in order:

1. **`reg.BeginDraining()`.** `/readyz` returns 503 `{"status":"draining"}`.
   `/healthz` keeps returning 200: a draining pod is not wedged, and failing
   liveness would get it restarted mid-drain.
2. **Wait `DRAIN_DELAY` (default 5s), still serving.** Endpoint removal takes
   time to reach every kube-proxy. The process holds this window itself:
   there is no preStop hook, because distroless has no shell for `sleep` and an
   `httpGet` hook returns in milliseconds.
3. **`teardown.Execute`.** Hooks run in reverse registration order, so the
   server drains before telemetry is torn down.

`DRAIN_DELAY` is spent inside `SHUTDOWN_TIMEOUT`, which must sit below
`terminationGracePeriodSeconds`. Config rejects `DRAIN_DELAY >= SHUTDOWN_TIMEOUT`.
Telemetry registers with `AddNonCritical` (an unreachable collector must not
fail a clean drain); anything owning user-visible state uses `Add`.

## TypeScript

- `strict: true` via `packages/tsconfig/base.json`.
- Node 22, **pnpm 9.15.0 pinned**. `--legacy` is a pnpm 10 flag and is
  rejected.
- Any binary a pnpm script invokes must be a declared dependency. `buf` is
  `@bufbuild/buf` in `packages/proto`; a brew-only `buf` passes locally and
  fails CI.
- **`make lint` does not run Prettier; CI does** (`pnpm format:check`). Run
  `pnpm format:check` before pushing, or a hand-edited Markdown table fails
  the Node job.
- **Remote buf plugins are pinned** in `packages/proto/buf.gen.yaml`. Unpinned,
  `buf generate` picks up whatever version buf.build serves that day, and CI's
  stale-`gen/` check fails on a header line no `.proto` change caused. Bump a
  pin deliberately, regenerate, and commit both together.

## NestJS (`services/control`)

- One module per domain under `src/modules/<name>/`, public surface in
  `index.ts`. **Cross-module imports go through `index.ts`**, enforced by
  `eslint-plugin-boundaries`.
- `pnpm lint` runs per-package **then a root ESLint pass**. The root pass is
  the one that enforces boundaries, because the patterns are repo-root-relative.
  Never reduce `lint` to `turbo lint`: it reported success while checking
  nothing.
- Schema per module in Postgres; Drizzle migrations in `drizzle/`.
- The CRUD modules are deliberately not covered by tests. Coverage there is
  busywork.

## Next.js (`apps/web`)

- App Router under `src/app`. Tailwind is wired (`globals.css` imported in
  `layout.tsx`).
- Phase 1b adds vitest, for the latency arithmetic only.
- UI conventions: see `ui-context.md`.

## Styling

- Tailwind utility classes. No design tokens are defined yet; see
  `ui-context.md` before adding any.

## API Routes

- gRPC is for callers that cannot proceed without an answer. Everything else
  becomes an event (Phase 2).
- Every endpoint that accepts external input validates it before use.
  `POST /api/v1/playback-metrics` (1b) is the first public HTTP input.
- Every synchronous call declares a budget, breaker and failure direction
  (`architecture.md`, invariant 3).

## Data and Storage

- Metadata in Postgres, written only by `control`. Media in the S3 origin (SeaweedFS), written
  by `transcoder`.
- Migrations never run from an init container; a `Job` runs them before
  rollout.
- Integration tests against Postgres use testcontainers.

## Load-bearing fixes (do not revert)

- Numeric `USER 65532:65532` in every image.
- `control`'s image is built with `pnpm deploy`. Copying its `node_modules`
  ships symlinks into a store the image never receives.
- `control`'s image copies `drizzle/` to `/app/drizzle`, where
  `dist/cli/migrate.js` resolves it. Without it the migrate Job fails on
  every attempt; integration tests cannot catch this, since they run from
  the source tree.
- The OTel Collector chart needs `service.enabled: true` in `mode: daemonset`.
- Tempo's query API is on 3200; 3100 is Loki's.
- `make deploy` force-restarts because the image tag never changes.
- `kubectl logs --previous` cannot prove a drain after a rollout. Stream logs
  to a file, delete the pod, and grep for `stopped cleanly`
  (`deploy-smoke.yml` does this).

## File Organization

- `services/<tier>/<name>/` — one deployable. Go services use
  `cmd/<name>/main.go` + `internal/`.
- `packages/go/<name>/` — Go libraries shared by at least two services.
  Extract at the second consumer, not the first.
- `packages/proto/` — `.proto` sources; `gen/` is generated and committed.
- `infra/k8s/{base,jobs,services/<name>}` — kustomize manifests.
- `docs/superpowers/{specs,plans}/` — design and plan per phase;
  `docs/phase-*-results.md` and `docs/measuring-phase-*.md` — outcomes;
  `docs/adr/` — decision records.
- `context/` — these working-context files.
