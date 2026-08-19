# Phase 0 — Foundation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Collapse the 22-service scaffold to its Phase 0 core, fix every build-breaking defect, and prove out the deploy-and-observe loop end to end — a real Go service, instrumented, deployed to Kubernetes by CI, with its traces visible in Tempo.

**Architecture:** The repo is reduced to exactly two runnable services (`services/control`, a single NestJS app with ten modules; `services/edge/ws-gateway`, a Go HTTP service) plus shared Go libraries and generated protobuf contracts. Everything else is deleted and will be recreated in the phase that needs it. A local k3d cluster (k3s in Docker — k3s has no native macOS build) hosts the services and an OTel Collector → Tempo/Prometheus/Loki stack. CI reproduces that cluster from scratch on every merge and asserts the trace pipeline works.

**Tech Stack:** Go 1.26, NestJS 10 / Node 22, pnpm 9 workspaces, Turborepo, buf v2 + protobuf, Docker, k3d/k3s, kustomize, Helm, OpenTelemetry (Go SDK + Collector), Tempo, Prometheus, Loki, Grafana, GitHub Actions.

**Source spec:** `docs/superpowers/specs/2026-08-06-dougtv-architecture-reframe-design.md`

## Global Constraints

- **Go version:** `1.26` in `go.mod`. Docker builds use `golang:1.26-alpine`. Local toolchain is 1.26.5.
- **Node version:** `>=22`. Docker builds use `node:22-alpine`. Package manager is pinned: `pnpm@9.15.0`.
- **Go module path:** `github.com/douglasedward/dougtv`. Shared Go libraries live under `packages/go/<name>` and import as `github.com/douglasedward/dougtv/packages/go/<name>`.
- **npm scope:** `@dougtv/*`. All workspace packages are `"private": true`.
- **Single writer per store** (spec §3.4). No task may introduce a second writer.
- **No unbounded queues** (spec §5). Every buffer introduced must declare a capacity.
- **Every Go service must** initialise telemetry, expose `/healthz` and `/readyz`, and register a graceful-shutdown sequence. Enforced by review, established as a template in Tasks 6–10.
- **All containers run as non-root.** Go services use `gcr.io/distroless/static-debian12:nonroot`; Node uses the `node` user.
- **Commit after every task.** Conventional Commits format (`feat:`, `fix:`, `chore:`, `docs:`, `refactor:`, `test:`, `ci:`).
- **k3s on macOS means k3d.** Never `curl … get.k3s.io` on this machine; it is Linux-only.

## Plan-level decision requiring sign-off

The spec's target topology is 7 services. **This plan deletes 5 of them rather than leaving them as stubs.** `edge/ingest`, `realtime/chat`, `media/transcoder`, `analytics/ingest`, and `ml/moderation` are removed in Task 1 and recreated in the phase that builds them (1, 3, 1, 4, 3 respectively), generated from the instrumentation template that Tasks 6–10 establish.

Rationale: the spec's central argument is that empty services are liabilities — they teach nothing and read as unapplied judgment. Keeping five `log.Println` stubs to match a diagram would reproduce exactly the problem the reframe exists to fix. The target topology is unchanged; only the moment each service comes into existence is.

---

## File Structure

After Phase 0 the repository contains:

```
.github/workflows/
  ci.yml                          # PR: lint, test, buf, image builds
  deploy-smoke.yml                # main: ephemeral k3d, deploy, assert trace
apps/web/                         # Next.js — untouched except Dockerfile + Tailwind wiring
docs/superpowers/{specs,plans}/
  adr/0001-architecture-reframe.md
infra/
  compose/
    docker-compose.infra.yml      # retained — local deps
    docker-compose.dev.yml        # retained — local overrides
  k8s/
    base/namespace.yaml
    base/kustomization.yaml
    services/ws-gateway/{deployment,service,kustomization}.yaml
  observability/
    install.sh                    # Helm installs, idempotent
    values/{otel-collector,tempo,loki,kube-prometheus-stack}.yaml
    dashboards/phase-0-service-health.json
  k3d/cluster.yaml                # k3d cluster definition
packages/
  go/telemetry/{telemetry.go,config.go,http.go,*_test.go}
  go/health/{health.go,health_test.go}
  go/shutdown/{shutdown.go,shutdown_test.go}
  proto/                          # @dougtv/proto — buf config, .proto sources, generated TS+Go
    buf.yaml
    buf.gen.yaml
    package.json
    dougtv/common/v1/envelope.proto
    dougtv/chat/v1/chat.proto
    dougtv/moderation/v1/moderation.proto
    dougtv/presence/v1/presence.proto
    gen/{go,ts}/
  tsconfig/                       # untouched
services/
  control/                        # single NestJS app
    src/main.ts
    src/app.module.ts
    src/modules/<ten modules>/{<name>.module.ts,index.ts}
    Dockerfile
    package.json
    tsconfig.json
  edge/ws-gateway/                # Go pilot service
    cmd/ws-gateway/main.go
    internal/config/{config.go,config_test.go}
    internal/server/{server.go,server_test.go}
    Dockerfile
eslint.config.mjs                 # flat config, root
.dockerignore
.npmrc
Makefile                          # local dev entrypoints
```

Responsibility boundaries:

- `packages/go/telemetry` owns OTel provider lifecycle and HTTP instrumentation. It knows nothing about any service.
- `packages/go/health` owns readiness/liveness semantics only. No OTel dependency.
- `packages/go/shutdown` owns ordered teardown with a deadline. No OTel, no HTTP.
- `services/edge/ws-gateway/internal/config` is pure env parsing — no I/O, fully testable.
- `services/edge/ws-gateway/internal/server` builds the HTTP handler tree. No process lifecycle.
- `cmd/ws-gateway/main.go` is the only file that wires the above together and the only one that touches signals.

---

## Task 1: Collapse the topology

**Files:**

- Delete: `services/control/{analytics-api,billing,catalog,channel,identity,recommendation}/`
- Delete: `services/control/analytics-ingest/`
- Delete: `services/cross/`
- Delete: `services/media/{recording,stream-session,thumbnail,transcoder}/`
- Delete: `services/realtime/{chat,moderation,notifications,presence}/`
- Delete: `services/edge/ingest/`
- Delete: `apps/broadcaster-studio/`
- Delete: `infra/compose/docker-compose.yml`, `infra/swarm/`
- Delete: `packages/events/`
- Modify: `pnpm-workspace.yaml`

**Interfaces:**

- Consumes: nothing.
- Produces: a repository containing exactly `apps/web`, `services/edge/ws-gateway`, `packages/{proto,tsconfig}`, `infra/compose`. `services/control` is emptied here and rebuilt in Task 5.

- [ ] **Step 1: Verify the current state before deleting**

```bash
git status --porcelain   # must be empty
git ls-files | wc -l     # expect 125
```

- [ ] **Step 2: Delete the collapsed services**

```bash
cd /Users/douglaseduardo/dougtv
git rm -r --quiet \
  services/control/analytics-api services/control/analytics-ingest \
  services/control/billing services/control/catalog services/control/channel \
  services/control/identity services/control/recommendation \
  services/cross \
  services/media \
  services/realtime \
  services/edge/ingest \
  apps/broadcaster-studio \
  packages/events \
  infra/compose/docker-compose.yml \
  infra/swarm
```

- [ ] **Step 3: Confirm what survives**

```bash
git ls-files | grep -E '^(services|apps)/'
```

Expected output — exactly these seven lines:

```
apps/web/Dockerfile
apps/web/next.config.ts
apps/web/package.json
apps/web/src/app/layout.tsx
apps/web/src/app/page.tsx
apps/web/tailwind.config.ts
apps/web/tsconfig.json
services/edge/ws-gateway/Dockerfile
services/edge/ws-gateway/cmd/ws-gateway/main.go
```

(Nine lines; seven for `apps/web`, two for `ws-gateway`.)

- [ ] **Step 4: Narrow the pnpm workspace globs**

Replace `pnpm-workspace.yaml` entirely:

```yaml
packages:
  - 'apps/*'
  - 'services/control'
  - 'packages/proto'
  - 'packages/tsconfig'
```

Rationale: the old `services/**` glob matched every nested directory including Go and Python service dirs, which have no `package.json`. Listing members explicitly makes accidental inclusion impossible.

- [ ] **Step 5: Verify pnpm still resolves the workspace**

```bash
pnpm install --lockfile-only
pnpm ls -r --depth -1
```

Expected: only `dougtv` (root), `@dougtv/web`, `@dougtv/tsconfig`. `@dougtv/proto` and `@dougtv/control` do not exist yet.

- [ ] **Step 6: Commit**

```bash
git add -A
git commit -m "refactor: collapse 22-service scaffold to Phase 0 core

Deletes the ten NestJS CRUD services (rebuilt as modules in
services/control), the Python and Go service stubs (recreated in their
own phases from the instrumentation template), the Swarm stack and the
production-like compose file (superseded by k3s), and the hand-written
event interfaces (replaced by generated protobuf).

Per docs/superpowers/specs/2026-08-06-dougtv-architecture-reframe-design.md"
```

---

## Task 2: Root tooling hygiene

**Files:**

- Create: `.dockerignore`, `.npmrc`, `Makefile`
- Modify: `.gitignore`, `package.json`, `turbo.json`, `go.mod`

**Interfaces:**

- Consumes: Task 1's directory layout.
- Produces: `make` targets used by every later task — `make lint`, `make test`, `make build`, `make cluster-up`, `make cluster-down`, `make deploy`, `make observability`. `pnpm format` and `pnpm format:check` scripts.

- [ ] **Step 1: Create `.dockerignore`**

Without this, `COPY . .` in the Go builds ships `node_modules` and `.next` into every build context.

```
.git
node_modules
**/node_modules
.turbo
**/.turbo
dist
**/dist
.next
**/.next
out
**/out
coverage
**/coverage
__pycache__
**/__pycache__
.venv
*.env
*.env.local
.DS_Store
docs
infra/observability
*.md
```

- [ ] **Step 2: Create `.npmrc`**

Two reasons for the hoisted linker, both load-bearing — do not remove it without addressing both. It lets `pnpm deploy` (control's Dockerfile, Task 11) emit a genuinely self-contained tree, and it makes root devDependencies such as `eslint` resolvable from the `"lint": "eslint src"` scripts inside each workspace package. The cost is losing pnpm's strict dependency isolation.

```
node-linker=hoisted
shamefully-hoist=false
strict-peer-dependencies=false
```

- [ ] **Step 3: Bump the Go version**

Replace `go.mod`:

```
module github.com/douglasedward/dougtv

go 1.26
```

- [ ] **Step 4: Add format scripts to root `package.json`**

Replace the `scripts` block:

```json
  "scripts": {
    "build": "turbo build",
    "dev": "turbo dev",
    "test": "turbo test",
    "lint": "turbo lint",
    "format": "prettier --write \"**/*.{ts,tsx,js,mjs,json,md,yaml,yml}\"",
    "format:check": "prettier --check \"**/*.{ts,tsx,js,mjs,json,md,yaml,yml}\""
  },
```

- [ ] **Step 5: Add a Prettier config**

Create `.prettierrc.json`:

```json
{
  "singleQuote": true,
  "trailingComma": "all",
  "printWidth": 100,
  "semi": true
}
```

Create `.prettierignore`:

```
pnpm-lock.yaml
packages/proto/gen
**/.next
**/dist
```

- [ ] **Step 6: Add a `typecheck` task to `turbo.json`**

Replace `turbo.json`:

```json
{
  "$schema": "https://turbo.build/schema.json",
  "tasks": {
    "build": {
      "dependsOn": ["^build"],
      "outputs": ["dist/**", ".next/**"]
    },
    "dev": {
      "cache": false,
      "persistent": true
    },
    "test": {
      "dependsOn": ["^build"],
      "outputs": ["coverage/**"]
    },
    "lint": {},
    "typecheck": {
      "dependsOn": ["^build"]
    }
  }
}
```

- [ ] **Step 7: Create the `Makefile`**

```makefile
.PHONY: help lint test build fmt cluster-up cluster-down observability deploy smoke clean

CLUSTER := dougtv
REGISTRY := k3d-dougtv-registry:5000

help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-18s\033[0m %s\n", $$1, $$2}'

fmt: ## Format everything
	pnpm format
	go fmt ./...

lint: ## Lint everything
	pnpm lint
	go vet ./...

test: ## Run all tests
	go test ./... -race -count=1
	pnpm test

build: ## Build all workspace packages
	pnpm build
	go build ./...

cluster-up: ## Create the local k3d cluster
	k3d cluster create --config infra/k3d/cluster.yaml

cluster-down: ## Delete the local k3d cluster
	k3d cluster delete $(CLUSTER)

observability: ## Install the observability stack into the cluster
	./infra/observability/install.sh

deploy: ## Build, import and deploy ws-gateway to the local cluster
	docker build -f services/edge/ws-gateway/Dockerfile -t $(REGISTRY)/ws-gateway:dev .
	k3d image import $(REGISTRY)/ws-gateway:dev -c $(CLUSTER)
	kubectl apply -k infra/k8s/services/ws-gateway
	kubectl -n dougtv rollout status deploy/ws-gateway --timeout=90s

smoke: ## Assert the service is healthy and its traces reach Tempo
	./infra/observability/smoke-trace.sh

clean: ## Remove build artifacts
	rm -rf node_modules **/node_modules dist **/dist .turbo **/.turbo .next **/.next
```

- [ ] **Step 8: Verify**

```bash
make help          # prints the target list
go build ./...     # succeeds (no Go files yet — exits 0)
pnpm format:check  # may fail; run `pnpm format` then re-check
```

- [ ] **Step 9: Commit**

```bash
git add -A
git commit -m "chore: add dockerignore, npmrc, prettier config, Makefile; bump Go to 1.26"
```

---

## Task 3: ESLint flat config with module boundaries

**Files:**

- Create: `eslint.config.mjs`
- Modify: root `package.json` (devDependencies)

**Interfaces:**

- Consumes: Task 2's scripts.
- Produces: a working `pnpm lint`. Exports the boundary rule that Task 5's control app depends on: modules under `src/modules/<name>/` may only be imported through their `index.ts`.

Twelve packages currently declare `"lint": "eslint src"` with no eslint dependency and no config anywhere. This task makes that command real.

- [ ] **Step 1: Install linting dependencies at the root**

```bash
pnpm add -Dw eslint@^9 typescript-eslint@^8 @eslint/js@^9 eslint-plugin-boundaries@^5 globals@^15
```

- [ ] **Step 2: Write the flat config**

Create `eslint.config.mjs`:

```js
import js from '@eslint/js';
import tseslint from 'typescript-eslint';
import boundaries from 'eslint-plugin-boundaries';
import globals from 'globals';

export default tseslint.config(
  {
    ignores: [
      '**/dist/**',
      '**/.next/**',
      '**/node_modules/**',
      'packages/proto/gen/**',
      '**/*.config.mjs',
    ],
  },
  js.configs.recommended,
  ...tseslint.configs.recommended,
  {
    languageOptions: {
      globals: { ...globals.node },
    },
    rules: {
      '@typescript-eslint/no-unused-vars': ['error', { argsIgnorePattern: '^_' }],
      '@typescript-eslint/no-explicit-any': 'error',
    },
  },
  // Module boundary enforcement for the consolidated control app.
  // This is what keeps the ten collapsed services extractable later.
  {
    files: ['services/control/src/**/*.ts'],
    plugins: { boundaries },
    settings: {
      'boundaries/elements': [
        { type: 'module-api', pattern: 'services/control/src/modules/*/index.ts', mode: 'full' },
        { type: 'module-internal', pattern: 'services/control/src/modules/*/**', mode: 'full' },
        { type: 'shared', pattern: 'services/control/src/shared/**', mode: 'full' },
        { type: 'root', pattern: 'services/control/src/*.ts', mode: 'full' },
      ],
    },
    rules: {
      'boundaries/element-types': [
        'error',
        {
          default: 'disallow',
          rules: [
            { from: 'root', allow: ['module-api', 'shared'] },
            { from: 'module-api', allow: ['module-internal', 'shared'] },
            {
              from: 'module-internal',
              allow: ['module-internal', 'module-api', 'shared'],
              importKind: 'value',
            },
            { from: 'shared', allow: ['shared'] },
          ],
        },
      ],
    },
  },
);
```

Note on the `module-internal → module-internal` allowance: `eslint-plugin-boundaries` matches on element type, not directory identity, so a module's own files must be permitted to import each other. Cross-module deep imports are caught in Step 4 by the sibling rule below.

- [ ] **Step 3: Add the cross-module deep-import guard**

Append this config object to the array in `eslint.config.mjs`, after the boundaries block:

```js
  {
    files: ['services/control/src/modules/*/**/*.ts'],
    rules: {
      'no-restricted-imports': [
        'error',
        {
          patterns: [
            {
              group: ['../*/[!i]*', '../*/*/**', '../../modules/*/[!i]*'],
              message:
                'Import another module only through its public index.ts (e.g. `../channel`). Deep imports across modules defeat the boundary that keeps this app extractable.',
            },
          ],
        },
      ],
    },
  },
```

- [ ] **Step 4: Add the root lint script**

In root `package.json`, add to `scripts`:

```json
    "lint:root": "eslint .",
```

- [ ] **Step 5: Verify the config parses**

```bash
pnpm eslint --print-config apps/web/src/app/page.tsx > /dev/null && echo "config OK"
pnpm eslint .
```

Expected: `config OK`, then eslint runs and reports zero errors (nothing violates the rules yet).

- [ ] **Step 6: Commit**

```bash
git add -A
git commit -m "chore: add eslint flat config with control module boundary enforcement"
```

---

## Task 4: Protobuf contracts as the single schema source

**Files:**

- Create: `packages/proto/buf.yaml`, `packages/proto/package.json`
- Create: `packages/proto/dougtv/common/v1/envelope.proto`
- Move: `packages/proto/chat.proto` → `packages/proto/dougtv/chat/v1/chat.proto`
- Move: `packages/proto/moderation.proto` → `packages/proto/dougtv/moderation/v1/moderation.proto`
- Move: `packages/proto/presence.proto` → `packages/proto/dougtv/presence/v1/presence.proto`
- Modify: `packages/proto/buf.gen.yaml`
- Delete: `packages/proto/gen/{go,ts}/.gitkeep`

**Interfaces:**

- Consumes: Task 1 (deleted `packages/events`).
- Produces: npm package `@dougtv/proto` exporting generated TypeScript from `gen/ts`, and Go package `github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/...`. The `EventEnvelope` message defined here is consumed by Phase 2.

Three defects are fixed here: `buf.gen.yaml:11` names a plugin that does not exist (`buf.build/protocolbuffers/ts`), there is no `buf.yaml` so there is no lint or breaking-change checking, and the flat `.proto` layout violates buf's STANDARD lint rule requiring directory structure to match package name.

- [ ] **Step 1: Install buf**

```bash
brew install bufbuild/buf/buf
buf --version
```

- [ ] **Step 2: Restructure the proto directory**

```bash
cd /Users/douglaseduardo/dougtv/packages/proto
mkdir -p dougtv/common/v1 dougtv/chat/v1 dougtv/moderation/v1 dougtv/presence/v1
git mv chat.proto dougtv/chat/v1/chat.proto
git mv moderation.proto dougtv/moderation/v1/moderation.proto
git mv presence.proto dougtv/presence/v1/presence.proto
git rm --quiet gen/go/.gitkeep gen/ts/.gitkeep
cd /Users/douglaseduardo/dougtv
```

- [ ] **Step 3: Write `packages/proto/buf.yaml`**

```yaml
version: v2
modules:
  - path: .
lint:
  use:
    - STANDARD
  except:
    - PACKAGE_VERSION_SUFFIX
breaking:
  use:
    - FILE
```

- [ ] **Step 4: Define the event envelope**

Create `packages/proto/dougtv/common/v1/envelope.proto`. This is the contract from spec §3.2 — every event published in Phase 2 onward is wrapped in it.

```proto
syntax = "proto3";
package dougtv.common.v1;

import "google/protobuf/any.proto";
import "google/protobuf/timestamp.proto";

option go_package = "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/common/v1;commonv1";

// EventEnvelope wraps every event published to NATS JetStream.
message EventEnvelope {
  // Unique per event. Consumers dedup on this; it is what makes
  // at-least-once delivery survivable.
  string event_id = 1;

  // Fully-qualified event type, e.g. "dougtv.stream.v1.started".
  string type = 2;

  // Emitting service, e.g. "edge/ingest".
  string source = 3;

  // When the event occurred, not when it was published.
  google.protobuf.Timestamp occurred_at = 4;

  // Partition/routing key. Usually channel_id.
  string subject = 5;

  // W3C trace context. Without this, traces terminate at the publish
  // call and end-to-end debugging across the bus is impossible.
  string traceparent = 6;

  // Increments on backward-incompatible payload changes.
  uint32 schema_version = 7;

  google.protobuf.Any payload = 8;
}
```

- [ ] **Step 5: Fix the `go_package` options on the moved files**

The three moved protos declare `go_package` paths that no longer match their location. In each file, replace the `option go_package` line:

`dougtv/chat/v1/chat.proto`:

```proto
option go_package = "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/chat/v1;chatv1";
```

`dougtv/moderation/v1/moderation.proto`:

```proto
option go_package = "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/moderation/v1;moderationv1";
```

`dougtv/presence/v1/presence.proto`:

```proto
option go_package = "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/presence/v1;presencev1";
```

- [ ] **Step 6: Rename request/response messages to satisfy STANDARD lint**

buf's `RPC_REQUEST_STANDARD_NAME` and `RPC_RESPONSE_STANDARD_NAME` rules require every RPC's messages to be named `<RpcName>Request` / `<RpcName>Response`. Three RPCs currently violate this. Apply these renames — each name appears twice, in the `rpc` line and the `message` declaration:

`dougtv/moderation/v1/moderation.proto`:

- `ClassifyRequest` → `ClassifyMessageRequest`
- `ClassifyResponse` → `ClassifyMessageResponse`

`dougtv/presence/v1/presence.proto`:

- `HeartbeatRequest` → `RecordHeartbeatRequest`
- `HeartbeatResponse` → `RecordHeartbeatResponse`
- `ViewerCountRequest` → `GetViewerCountRequest`
- `ViewerCountResponse` → `GetViewerCountResponse`

`dougtv/chat/v1/chat.proto` already complies (`SendMessage` / `SendMessageRequest` / `SendMessageResponse`) — leave it alone.

```bash
cd packages/proto
sed -i '' 's/ClassifyRequest/ClassifyMessageRequest/g; s/ClassifyResponse/ClassifyMessageResponse/g' \
  dougtv/moderation/v1/moderation.proto
sed -i '' 's/HeartbeatRequest/RecordHeartbeatRequest/g; s/HeartbeatResponse/RecordHeartbeatResponse/g; s/ViewerCountRequest/GetViewerCountRequest/g; s/ViewerCountResponse/GetViewerCountResponse/g' \
  dougtv/presence/v1/presence.proto
```

- [ ] **Step 6b: Run the linter and verify it passes**

```bash
buf lint && echo "LINT OK"
```

Expected: `LINT OK` with no other output. Any remaining finding is genuine — fix the proto, do not add an exception to `buf.yaml`.

- [ ] **Step 7: Fix `buf.gen.yaml`**

Replace the file entirely:

```yaml
version: v2
managed:
  enabled: true
  override:
    - file_option: go_package_prefix
      value: github.com/douglasedward/dougtv/packages/proto/gen/go
plugins:
  - remote: buf.build/protocolbuffers/go
    out: gen/go
    opt:
      - paths=source_relative
  - remote: buf.build/grpc/go
    out: gen/go
    opt:
      - paths=source_relative
  - remote: buf.build/bufbuild/es
    out: gen/ts
    opt:
      - target=ts
```

- [ ] **Step 8: Generate and verify both targets appear**

```bash
cd packages/proto && buf generate
find gen -name '*.go' -o -name '*.ts' | sort
```

Expected: Go files under `gen/go/dougtv/{common,chat,moderation,presence}/v1/` and TypeScript files under `gen/ts/dougtv/…/v1/`.

- [ ] **Step 9: Make `packages/proto` an npm workspace package**

Create `packages/proto/package.json`:

```json
{
  "name": "@dougtv/proto",
  "version": "0.0.1",
  "private": true,
  "main": "./gen/ts/index.js",
  "types": "./gen/ts/index.d.ts",
  "files": ["gen/ts"],
  "scripts": {
    "build": "buf generate",
    "lint": "buf lint",
    "breaking": "buf breaking --against '../../.git#branch=main,subdir=packages/proto'"
  },
  "dependencies": {
    "@bufbuild/protobuf": "^2.0.0"
  }
}
```

- [ ] **Step 10: Commit generated code deliberately**

Generated protobuf output is committed so that consumers build without a `buf` toolchain and so schema diffs are visible in review.

Add to `.gitignore` — nothing. Explicitly ensure `packages/proto/gen` is _not_ ignored:

```bash
git check-ignore -v packages/proto/gen/go || echo "not ignored — good"
```

- [ ] **Step 11: Install and verify the workspace resolves**

```bash
cd /Users/douglaseduardo/dougtv && pnpm install
pnpm ls -r --depth -1 | grep proto
```

Expected: `@dougtv/proto` listed.

- [ ] **Step 12: Commit**

```bash
git add -A
git commit -m "feat(proto): restructure protos, add buf.yaml, define EventEnvelope

- Move flat protos into dougtv/<domain>/v1/ to satisfy buf STANDARD lint
- Add buf.yaml with lint + breaking-change config
- Fix invalid plugin ref (protocolbuffers/ts -> bufbuild/es)
- Define EventEnvelope per spec 3.2 with event_id and traceparent
- Publish generated TS as @dougtv/proto, replacing hand-written events"
```

---

## Task 5: Consolidate the control service

**Files:**

- Create: `services/control/package.json`, `services/control/tsconfig.json`, `services/control/nest-cli.json`
- Create: `services/control/src/main.ts`, `services/control/src/app.module.ts`
- Create: `services/control/src/shared/config.ts`
- Create: `services/control/src/modules/<name>/{<name>.module.ts,index.ts}` for ten modules
- Create: `services/control/test/app.e2e-spec.ts`, `services/control/jest.config.js`

**Interfaces:**

- Consumes: Task 3's boundary lint rules; Task 4's `@dougtv/proto`.
- Produces: npm package `@dougtv/control`, listening on `PORT` (default `3000`), exposing `GET /healthz` and `GET /readyz`. Each module exports a NestJS module class named `<Pascal>Module` from its `index.ts`.

The ten modules are: `identity`, `channel`, `catalog`, `stream-session`, `recording`, `billing`, `notifications`, `webhooks`, `jobs`, `analytics-api`.

- [ ] **Step 1: Create the package manifest**

`services/control/package.json`:

```json
{
  "name": "@dougtv/control",
  "version": "0.0.1",
  "private": true,
  "files": ["dist"],
  "scripts": {
    "build": "nest build",
    "dev": "nest start --watch",
    "start": "node dist/main",
    "lint": "eslint src",
    "test": "jest --passWithNoTests",
    "typecheck": "tsc --noEmit"
  },
  "dependencies": {
    "@dougtv/proto": "workspace:*",
    "@nestjs/common": "^10.0.0",
    "@nestjs/core": "^10.0.0",
    "@nestjs/platform-express": "^10.0.0",
    "reflect-metadata": "^0.2.0",
    "rxjs": "^7.8.0"
  },
  "devDependencies": {
    "@dougtv/tsconfig": "workspace:*",
    "@nestjs/cli": "^10.0.0",
    "@nestjs/testing": "^10.0.0",
    "@types/jest": "^29.0.0",
    "@types/node": "^22.0.0",
    "@types/supertest": "^6.0.0",
    "jest": "^29.0.0",
    "supertest": "^7.0.0",
    "ts-jest": "^29.0.0",
    "typescript": "^5.0.0"
  }
}
```

- [ ] **Step 2: Create `tsconfig.json` and `nest-cli.json`**

`services/control/tsconfig.json`:

```json
{
  "extends": "@dougtv/tsconfig/nestjs.json",
  "compilerOptions": {
    "outDir": "./dist",
    "baseUrl": "./",
    "paths": { "@/*": ["./src/*"] }
  },
  "include": ["src/**/*"],
  "exclude": ["node_modules", "dist", "test"]
}
```

`services/control/nest-cli.json`:

```json
{
  "$schema": "https://json.schemastore.org/nest-cli",
  "collection": "@nestjs/schematics",
  "sourceRoot": "src",
  "compilerOptions": { "deleteOutDir": true }
}
```

- [ ] **Step 3: Write the failing e2e test**

`services/control/test/app.e2e-spec.ts`:

```ts
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { AppModule } from '../src/app.module';

describe('control app', () => {
  let app: INestApplication;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] }).compile();
    app = moduleRef.createNestApplication();
    await app.init();
  });

  afterAll(async () => {
    await app.close();
  });

  it('reports liveness', async () => {
    const res = await request(app.getHttpServer()).get('/healthz');
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ status: 'ok' });
  });

  it('reports readiness', async () => {
    const res = await request(app.getHttpServer()).get('/readyz');
    expect(res.status).toBe(200);
    expect(res.body.status).toBe('ok');
  });
});
```

`services/control/jest.config.js`:

```js
module.exports = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  rootDir: '.',
  testRegex: '.*\\.(spec|e2e-spec)\\.ts$',
  moduleNameMapper: { '^@/(.*)$': '<rootDir>/src/$1' },
};
```

- [ ] **Step 4: Run the test to verify it fails**

```bash
pnpm --filter @dougtv/control test
```

Expected: FAIL — `Cannot find module '../src/app.module'`.

- [ ] **Step 5: Create the ten module skeletons**

Run this loop, then hand-edit nothing:

```bash
cd /Users/douglaseduardo/dougtv/services/control/src
mkdir -p shared
for m in identity channel catalog stream-session recording billing notifications webhooks jobs analytics-api; do
  # PascalCase the kebab name
  pascal=$(echo "$m" | awk -F- '{for(i=1;i<=NF;i++) printf toupper(substr($i,1,1)) substr($i,2); print ""}')
  mkdir -p "modules/$m"
  cat > "modules/$m/$m.module.ts" <<EOF
import { Module } from '@nestjs/common';

/**
 * $pascal module.
 *
 * Was a standalone service in the original scaffold. Collapsed into the
 * control app because it shared a deploy cadence and a database with its
 * neighbours. Extract it when it earns a distinct scaling profile.
 *
 * Boundary rule: other modules import this only via ./index.ts.
 */
@Module({})
export class ${pascal}Module {}
EOF
  cat > "modules/$m/index.ts" <<EOF
export { ${pascal}Module } from './$m.module';
EOF
done
cd /Users/douglaseduardo/dougtv
```

- [ ] **Step 6: Verify the generated names**

```bash
grep -h 'export class' services/control/src/modules/*/*.module.ts
```

Expected exactly:

```
export class IdentityModule {}
export class ChannelModule {}
export class CatalogModule {}
export class StreamSessionModule {}
export class RecordingModule {}
export class BillingModule {}
export class NotificationsModule {}
export class WebhooksModule {}
export class JobsModule {}
export class AnalyticsApiModule {}
```

- [ ] **Step 7: Write the health controller in shared**

`services/control/src/shared/health.controller.ts`:

```ts
import { Controller, Get } from '@nestjs/common';

@Controller()
export class HealthController {
  @Get('healthz')
  liveness(): { status: string } {
    return { status: 'ok' };
  }

  @Get('readyz')
  readiness(): { status: string; checks: Record<string, string> } {
    // Phase 0 has no downstream dependencies to check. Postgres and Redis
    // checks land in Phase 1 when those modules gain persistence.
    return { status: 'ok', checks: {} };
  }
}
```

- [ ] **Step 8: Write the root module**

`services/control/src/app.module.ts`:

```ts
import { Module } from '@nestjs/common';
import { HealthController } from './shared/health.controller';
import { IdentityModule } from './modules/identity';
import { ChannelModule } from './modules/channel';
import { CatalogModule } from './modules/catalog';
import { StreamSessionModule } from './modules/stream-session';
import { RecordingModule } from './modules/recording';
import { BillingModule } from './modules/billing';
import { NotificationsModule } from './modules/notifications';
import { WebhooksModule } from './modules/webhooks';
import { JobsModule } from './modules/jobs';
import { AnalyticsApiModule } from './modules/analytics-api';

@Module({
  imports: [
    IdentityModule,
    ChannelModule,
    CatalogModule,
    StreamSessionModule,
    RecordingModule,
    BillingModule,
    NotificationsModule,
    WebhooksModule,
    JobsModule,
    AnalyticsApiModule,
  ],
  controllers: [HealthController],
})
export class AppModule {}
```

- [ ] **Step 9: Write the entrypoint with graceful shutdown**

`services/control/src/main.ts`:

```ts
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

async function bootstrap(): Promise<void> {
  const app = await NestFactory.create(AppModule);

  // Mirrors the Go shutdown contract: stop accepting, drain, then exit.
  // Kubernetes sends SIGTERM; without this Nest kills in-flight requests.
  app.enableShutdownHooks();

  const port = Number(process.env.PORT ?? 3000);
  await app.listen(port, '0.0.0.0');
}

void bootstrap();
```

- [ ] **Step 10: Install and run the test to verify it passes**

```bash
pnpm install
pnpm --filter @dougtv/control test
```

Expected: PASS, 2 tests.

- [ ] **Step 11: Verify the boundary lint rule actually fires**

Temporarily create a violation to prove the rule works:

```bash
echo "import { ChannelModule } from '../channel/channel.module';" >> services/control/src/modules/identity/identity.module.ts
pnpm --filter @dougtv/control lint
```

Expected: FAIL with the `no-restricted-imports` message about importing through `index.ts`.

Now revert:

```bash
git checkout services/control/src/modules/identity/identity.module.ts
pnpm --filter @dougtv/control lint
```

Expected: PASS.

- [ ] **Step 12: Commit**

```bash
git add -A
git commit -m "feat(control): consolidate ten services into one NestJS app

Ten modules with enforced public-API boundaries, a shared health
controller, and shutdown hooks. Each module carries a comment recording
why it was collapsed and what would justify extracting it again."
```

---

## Task 6: Go telemetry package

**Files:**

- Create: `packages/go/telemetry/config.go`, `config_test.go`
- Create: `packages/go/telemetry/telemetry.go`, `telemetry_test.go`
- Create: `packages/go/telemetry/http.go`, `http_test.go`
- Modify: `go.mod`, `go.sum`

**Interfaces:**

- Consumes: nothing.
- Produces:
  - `telemetry.Config{ServiceName, ServiceVersion, Environment, OTLPEndpoint string; SampleRatio float64}`
  - `telemetry.FromEnv(serviceName string) Config`
  - `(Config) Validate() error`
  - `telemetry.Init(ctx context.Context, cfg Config) (shutdown func(context.Context) error, err error)`
  - `telemetry.Middleware(next http.Handler) http.Handler`

Design note that makes this testable: when `OTLPEndpoint` is empty, `Init` installs fully functional providers with **no exporter**. Tests and local runs get real spans and real propagation without a collector.

- [ ] **Step 1: Add the OTel dependencies**

Versions are recorded by `go get`; do not hand-pin them.

```bash
cd /Users/douglaseduardo/dougtv
go get go.opentelemetry.io/otel
go get go.opentelemetry.io/otel/trace
go get go.opentelemetry.io/otel/sdk
go get go.opentelemetry.io/otel/sdk/metric
go get go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc
go get go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc
go get go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp
go mod tidy
ls go.sum   # now exists — this fixes defect #1 from the spec
```

- [ ] **Step 2: Write the failing config test**

`packages/go/telemetry/config_test.go`:

```go
package telemetry

import "testing"

func TestFromEnv(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want Config
	}{
		{
			name: "defaults when nothing is set",
			env:  map[string]string{},
			want: Config{
				ServiceName:    "ws-gateway",
				ServiceVersion: "dev",
				Environment:    "local",
				OTLPEndpoint:   "",
				SampleRatio:    1.0,
			},
		},
		{
			name: "environment overrides every field",
			env: map[string]string{
				"SERVICE_VERSION":             "1.2.3",
				"ENVIRONMENT":                 "prod",
				"OTEL_EXPORTER_OTLP_ENDPOINT": "otel-collector:4317",
				"OTEL_TRACES_SAMPLER_ARG":     "0.25",
			},
			want: Config{
				ServiceName:    "ws-gateway",
				ServiceVersion: "1.2.3",
				Environment:    "prod",
				OTLPEndpoint:   "otel-collector:4317",
				SampleRatio:    0.25,
			},
		},
		{
			name: "unparseable sample ratio falls back to 1.0",
			env:  map[string]string{"OTEL_TRACES_SAMPLER_ARG": "banana"},
			want: Config{
				ServiceName:    "ws-gateway",
				ServiceVersion: "dev",
				Environment:    "local",
				SampleRatio:    1.0,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			got := FromEnv("ws-gateway")
			if got != tt.want {
				t.Errorf("FromEnv() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{"valid", Config{ServiceName: "x", SampleRatio: 0.5}, false},
		{"empty service name", Config{ServiceName: "", SampleRatio: 1}, true},
		{"ratio below zero", Config{ServiceName: "x", SampleRatio: -0.1}, true},
		{"ratio above one", Config{ServiceName: "x", SampleRatio: 1.1}, true},
		{"ratio at bounds", Config{ServiceName: "x", SampleRatio: 1.0}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
```

- [ ] **Step 3: Run it to verify it fails**

```bash
go test ./packages/go/telemetry/... -run TestFromEnv -v
```

Expected: build failure — `undefined: Config`, `undefined: FromEnv`.

- [ ] **Step 4: Implement the config**

`packages/go/telemetry/config.go`:

```go
// Package telemetry owns OpenTelemetry provider lifecycle and HTTP
// instrumentation. It knows nothing about any particular service.
package telemetry

import (
	"fmt"
	"os"
	"strconv"
)

// Config describes how a service exports telemetry.
type Config struct {
	ServiceName    string
	ServiceVersion string
	Environment    string

	// OTLPEndpoint is a host:port for the OTel Collector's gRPC receiver.
	// When empty, providers are installed with no exporter — spans are
	// created and propagated but discarded. This keeps tests and local
	// runs working without a collector.
	OTLPEndpoint string

	// SampleRatio in [0,1]. 1.0 samples everything.
	SampleRatio float64
}

// FromEnv reads configuration from the environment, applying defaults.
func FromEnv(serviceName string) Config {
	return Config{
		ServiceName:    serviceName,
		ServiceVersion: envOr("SERVICE_VERSION", "dev"),
		Environment:    envOr("ENVIRONMENT", "local"),
		OTLPEndpoint:   os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
		SampleRatio:    ratioOr("OTEL_TRACES_SAMPLER_ARG", 1.0),
	}
}

// Validate reports whether the config can be used to initialise providers.
func (c Config) Validate() error {
	if c.ServiceName == "" {
		return fmt.Errorf("telemetry: ServiceName is required")
	}
	if c.SampleRatio < 0 || c.SampleRatio > 1 {
		return fmt.Errorf("telemetry: SampleRatio must be in [0,1], got %v", c.SampleRatio)
	}
	return nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func ratioOr(key string, fallback float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return fallback
	}
	return parsed
}
```

- [ ] **Step 5: Run the tests to verify they pass**

```bash
go test ./packages/go/telemetry/... -v
```

Expected: PASS, 8 subtests.

- [ ] **Step 6: Write the failing Init test**

Create `packages/go/telemetry/telemetry_test.go`:

```go
package telemetry

import (
	"context"
	"net/http"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

func TestInitInstallsW3CPropagator(t *testing.T) {
	ctx := context.Background()
	shutdown, err := Init(ctx, Config{ServiceName: "test-svc", SampleRatio: 1.0})
	if err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })

	// Start a span, inject it into headers, and assert W3C traceparent
	// appears. This is the mechanism that carries trace context across
	// both gRPC and the NATS envelope, so it must be verified.
	tracerCtx, span := otel.Tracer("test").Start(ctx, "op")
	defer span.End()

	headers := http.Header{}
	otel.GetTextMapPropagator().Inject(tracerCtx, propagation.HeaderCarrier(headers))

	if headers.Get("traceparent") == "" {
		t.Error("expected traceparent header to be injected, got none")
	}
}

func TestInitRejectsInvalidConfig(t *testing.T) {
	_, err := Init(context.Background(), Config{ServiceName: "", SampleRatio: 1.0})
	if err == nil {
		t.Error("expected Init to reject a config with no ServiceName")
	}
}

func TestShutdownIsIdempotent(t *testing.T) {
	shutdown, err := Init(context.Background(), Config{ServiceName: "test-svc", SampleRatio: 1.0})
	if err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("first shutdown returned %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("second shutdown returned %v, want nil", err)
	}
}
```

- [ ] **Step 7: Run it to verify it fails**

```bash
go test ./packages/go/telemetry/... -run TestInit -v
```

Expected: build failure — `undefined: Init`.

- [ ] **Step 8: Implement Init**

`packages/go/telemetry/telemetry.go`:

```go
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

// Init installs global tracer and meter providers plus the W3C
// propagator. The returned shutdown function flushes and stops both
// providers; it is safe to call more than once.
func Init(ctx context.Context, cfg Config) (func(context.Context) error, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	res, err := resource.Merge(
		resource.Default(),
		resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceName(cfg.ServiceName),
			semconv.ServiceVersion(cfg.ServiceVersion),
			semconv.DeploymentEnvironmentName(cfg.Environment),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("telemetry: build resource: %w", err)
	}

	traceOpts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))),
	}
	metricOpts := []sdkmetric.Option{sdkmetric.WithResource(res)}

	// No endpoint means no exporter: providers still work, spans are
	// created and propagated, output is discarded.
	if cfg.OTLPEndpoint != "" {
		traceExp, err := otlptracegrpc.New(ctx,
			otlptracegrpc.WithEndpoint(cfg.OTLPEndpoint),
			otlptracegrpc.WithInsecure(),
		)
		if err != nil {
			return nil, fmt.Errorf("telemetry: trace exporter: %w", err)
		}
		traceOpts = append(traceOpts, sdktrace.WithBatcher(traceExp))

		metricExp, err := otlpmetricgrpc.New(ctx,
			otlpmetricgrpc.WithEndpoint(cfg.OTLPEndpoint),
			otlpmetricgrpc.WithInsecure(),
		)
		if err != nil {
			return nil, fmt.Errorf("telemetry: metric exporter: %w", err)
		}
		metricOpts = append(metricOpts, sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExp)))
	}

	tp := sdktrace.NewTracerProvider(traceOpts...)
	mp := sdkmetric.NewMeterProvider(metricOpts...)

	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	var once sync.Once
	shutdown := func(ctx context.Context) error {
		var err error
		once.Do(func() {
			err = errors.Join(tp.Shutdown(ctx), mp.Shutdown(ctx))
		})
		return err
	}

	return shutdown, nil
}
```

- [ ] **Step 9: Run the tests to verify they pass**

```bash
go mod tidy
go test ./packages/go/telemetry/... -race -v
```

Expected: PASS, all tests. If `semconv/v1.26.0` does not resolve, run `go doc go.opentelemetry.io/otel/semconv` to find the version vendored by your SDK and adjust the import; the attribute constructor names are stable across recent versions.

- [ ] **Step 10: Write the failing middleware test**

`packages/go/telemetry/http_test.go`:

```go
package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

func TestMiddlewarePutsSpanInRequestContext(t *testing.T) {
	shutdown, err := Init(context.Background(), Config{ServiceName: "test-svc", SampleRatio: 1.0})
	if err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })

	var recorded bool
	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorded = trace.SpanFromContext(r.Context()).SpanContext().IsValid()
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
	if !recorded {
		t.Error("expected a valid span in the request context, got none")
	}
}

func TestMiddlewareContinuesIncomingTrace(t *testing.T) {
	shutdown, err := Init(context.Background(), Config{ServiceName: "test-svc", SampleRatio: 1.0})
	if err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })

	const incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	var gotTraceID string

	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTraceID = trace.SpanFromContext(r.Context()).SpanContext().TraceID().String()
	}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("traceparent", incoming)
	handler.ServeHTTP(httptest.NewRecorder(), req)

	const wantTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	if gotTraceID != wantTraceID {
		t.Errorf("trace ID = %q, want %q (incoming trace was not continued)", gotTraceID, wantTraceID)
	}
}
```

- [ ] **Step 11: Run it to verify it fails**

```bash
go test ./packages/go/telemetry/... -run TestMiddleware -v
```

Expected: build failure — `undefined: Middleware`.

- [ ] **Step 12: Implement the middleware**

`packages/go/telemetry/http.go`:

```go
package telemetry

import (
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// Middleware instruments an HTTP handler: it continues any incoming W3C
// trace, starts a server span, and records RED metrics (rate, errors,
// duration) against the global meter provider.
//
// Route naming uses the request path. Once services gain parameterised
// routes, swap this for per-route wrapping so cardinality stays bounded.
func Middleware(next http.Handler) http.Handler {
	return otelhttp.NewHandler(next, "http.server",
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			return r.Method + " " + r.URL.Path
		}),
	)
}
```

- [ ] **Step 13: Run the full package test suite**

```bash
go test ./packages/go/telemetry/... -race -count=1 -v
```

Expected: PASS, all tests.

- [ ] **Step 14: Commit**

```bash
git add -A
git commit -m "feat(go/telemetry): OTel provider lifecycle and HTTP instrumentation

Init installs trace and meter providers plus the W3C propagator, with an
exporter only when OTEL_EXPORTER_OTLP_ENDPOINT is set — so tests and
local runs work without a collector. Adds go.sum, fixing the Go
Dockerfiles that referenced a file that did not exist."
```

---

## Task 7: Go health package

**Files:**

- Create: `packages/go/health/health.go`, `packages/go/health/health_test.go`

**Interfaces:**

- Consumes: nothing (no OTel dependency by design).
- Produces:
  - `health.Check` — `func(context.Context) error`
  - `health.New() *Registry`
  - `(*Registry) Register(name string, c Check)`
  - `(*Registry) ReadinessHandler() http.Handler` — 200 `{"status":"ok","checks":{}}` or 503 with per-check detail
  - `health.LivenessHandler() http.Handler` — always 200 `{"status":"ok"}`

Liveness and readiness are deliberately different: liveness answers "is the process wedged", readiness answers "should traffic route here". Conflating them causes Kubernetes to restart healthy pods whose dependencies are briefly down.

- [ ] **Step 1: Write the failing test**

`packages/go/health/health_test.go`:

```go
package health

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestLivenessAlwaysOK(t *testing.T) {
	rec := httptest.NewRecorder()
	LivenessHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if body["status"] != "ok" {
		t.Errorf("status field = %q, want \"ok\"", body["status"])
	}
}

func TestReadinessWithNoChecks(t *testing.T) {
	rec := httptest.NewRecorder()
	New().ReadinessHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200 when no checks are registered", rec.Code)
	}
}

func TestReadinessAllChecksPass(t *testing.T) {
	r := New()
	r.Register("postgres", func(context.Context) error { return nil })
	r.Register("redis", func(context.Context) error { return nil })

	rec := httptest.NewRecorder()
	r.ReadinessHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	var body response
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if body.Checks["postgres"] != "ok" || body.Checks["redis"] != "ok" {
		t.Errorf("checks = %v, want both ok", body.Checks)
	}
}

func TestReadinessOneCheckFails(t *testing.T) {
	r := New()
	r.Register("postgres", func(context.Context) error { return nil })
	r.Register("nats", func(context.Context) error { return errors.New("connection refused") })

	rec := httptest.NewRecorder()
	r.ReadinessHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 when a check fails", rec.Code)
	}

	var body response
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if body.Status != "degraded" {
		t.Errorf("status = %q, want \"degraded\"", body.Status)
	}
	if body.Checks["postgres"] != "ok" {
		t.Errorf("healthy check should still report ok, got %q", body.Checks["postgres"])
	}
	if body.Checks["nats"] != "connection refused" {
		t.Errorf("failed check should report its error, got %q", body.Checks["nats"])
	}
}

func TestReadinessCheckTimeout(t *testing.T) {
	r := New()
	r.timeout = 20 * time.Millisecond
	r.Register("slow", func(ctx context.Context) error {
		select {
		case <-time.After(2 * time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	start := time.Now()
	rec := httptest.NewRecorder()
	r.ReadinessHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	elapsed := time.Since(start)

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503 when a check times out", rec.Code)
	}
	if elapsed > time.Second {
		t.Errorf("readiness took %v; the timeout was not enforced", elapsed)
	}
}
```

- [ ] **Step 2: Run it to verify it fails**

```bash
go test ./packages/go/health/... -v
```

Expected: build failure — `undefined: New`, `undefined: response`, `undefined: LivenessHandler`.

- [ ] **Step 3: Implement the package**

`packages/go/health/health.go`:

```go
// Package health provides liveness and readiness HTTP handlers.
//
// Liveness answers "is this process wedged" — it never depends on
// anything external. Readiness answers "should traffic route here" and
// runs registered dependency checks. Conflating the two causes
// Kubernetes to restart healthy pods whose dependencies blipped.
package health

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// defaultTimeout bounds the total time readiness will spend on checks.
// Kubernetes readiness probes have their own timeout; this must be lower.
const defaultTimeout = 2 * time.Second

// Check reports whether a dependency is usable. It must respect ctx.
type Check func(context.Context) error

type response struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks"`
}

// Registry holds the readiness checks for one service.
type Registry struct {
	mu      sync.RWMutex
	checks  map[string]Check
	timeout time.Duration
}

// New returns an empty Registry.
func New() *Registry {
	return &Registry{
		checks:  make(map[string]Check),
		timeout: defaultTimeout,
	}
}

// Register adds a named readiness check. Registering the same name twice
// replaces the previous check.
func (r *Registry) Register(name string, c Check) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks[name] = c
}

// ReadinessHandler runs every registered check in parallel under a shared
// deadline. Any failure yields 503.
func (r *Registry) ReadinessHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.RLock()
		checks := make(map[string]Check, len(r.checks))
		for name, c := range r.checks {
			checks[name] = c
		}
		timeout := r.timeout
		r.mu.RUnlock()

		ctx, cancel := context.WithTimeout(req.Context(), timeout)
		defer cancel()

		var (
			wg      sync.WaitGroup
			mu      sync.Mutex
			results = make(map[string]string, len(checks))
			healthy = true
		)

		for name, check := range checks {
			wg.Add(1)
			go func(name string, check Check) {
				defer wg.Done()
				msg := "ok"
				if err := check(ctx); err != nil {
					msg = err.Error()
					mu.Lock()
					healthy = false
					mu.Unlock()
				}
				mu.Lock()
				results[name] = msg
				mu.Unlock()
			}(name, check)
		}
		wg.Wait()

		body := response{Status: "ok", Checks: results}
		code := http.StatusOK
		if !healthy {
			body.Status = "degraded"
			code = http.StatusServiceUnavailable
		}

		writeJSON(w, code, body)
	})
}

// LivenessHandler always reports OK. If the process can serve this, it is
// not wedged.
func LivenessHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
```

- [ ] **Step 4: Run the tests to verify they pass**

```bash
go test ./packages/go/health/... -race -count=1 -v
```

Expected: PASS, 5 tests. The `-race` flag matters here — the parallel check execution is exactly the kind of code that hides data races.

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(go/health): liveness and readiness handlers with bounded checks

Readiness runs registered checks in parallel under a shared deadline and
reports per-check detail on failure. Liveness stays dependency-free so a
transient dependency outage cannot trigger pod restarts."
```

---

## Task 8: Go graceful shutdown package

**Files:**

- Create: `packages/go/shutdown/shutdown.go`, `packages/go/shutdown/shutdown_test.go`

**Interfaces:**

- Consumes: nothing.
- Produces:
  - `shutdown.New(timeout time.Duration) *Sequence`
  - `(*Sequence) Add(name string, fn func(context.Context) error)`
  - `(*Sequence) Execute(ctx context.Context) error` — runs hooks in reverse registration order under one deadline, continues past failures, returns joined errors
  - `shutdown.WaitForSignal(ctx context.Context) context.Context` — returns a context cancelled on SIGINT/SIGTERM

Reverse order matters: hooks are registered in dependency order (telemetry first, then server), so teardown must run server-then-telemetry or the final spans have nowhere to go.

- [ ] **Step 1: Write the failing test**

`packages/go/shutdown/shutdown_test.go`:

```go
package shutdown

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestExecuteRunsHooksInReverseOrder(t *testing.T) {
	var order []string
	s := New(time.Second)
	s.Add("first", func(context.Context) error { order = append(order, "first"); return nil })
	s.Add("second", func(context.Context) error { order = append(order, "second"); return nil })
	s.Add("third", func(context.Context) error { order = append(order, "third"); return nil })

	if err := s.Execute(context.Background()); err != nil {
		t.Fatalf("Execute() error = %v", err)
	}

	want := []string{"third", "second", "first"}
	if len(order) != len(want) {
		t.Fatalf("ran %d hooks, want %d", len(order), len(want))
	}
	for i := range want {
		if order[i] != want[i] {
			t.Errorf("order[%d] = %q, want %q", i, order[i], want[i])
		}
	}
}

func TestExecuteContinuesPastFailures(t *testing.T) {
	var ran []string
	s := New(time.Second)
	s.Add("a", func(context.Context) error { ran = append(ran, "a"); return nil })
	s.Add("b", func(context.Context) error { ran = append(ran, "b"); return errors.New("b failed") })
	s.Add("c", func(context.Context) error { ran = append(ran, "c"); return nil })

	err := s.Execute(context.Background())
	if err == nil {
		t.Fatal("expected an error from the failing hook")
	}
	if len(ran) != 3 {
		t.Errorf("ran %v; a failing hook must not abort the sequence", ran)
	}
	if !errorMentions(err, "b") {
		t.Errorf("error %v should name the failing hook", err)
	}
}

func TestExecuteEnforcesDeadline(t *testing.T) {
	s := New(30 * time.Millisecond)
	s.Add("slow", func(ctx context.Context) error {
		select {
		case <-time.After(2 * time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	start := time.Now()
	err := s.Execute(context.Background())
	elapsed := time.Since(start)

	if err == nil {
		t.Error("expected a deadline error")
	}
	if elapsed > time.Second {
		t.Errorf("Execute took %v; the timeout was not enforced", elapsed)
	}
}

func TestExecuteWithNoHooks(t *testing.T) {
	if err := New(time.Second).Execute(context.Background()); err != nil {
		t.Errorf("Execute() with no hooks returned %v, want nil", err)
	}
}

func errorMentions(err error, substr string) bool {
	return err != nil && len(err.Error()) > 0 &&
		(len(substr) == 0 || contains(err.Error(), substr))
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
```

- [ ] **Step 2: Run it to verify it fails**

```bash
go test ./packages/go/shutdown/... -v
```

Expected: build failure — `undefined: New`.

- [ ] **Step 3: Implement the package**

`packages/go/shutdown/shutdown.go`:

```go
// Package shutdown sequences ordered teardown under a deadline.
//
// Hooks run in reverse registration order: components are registered in
// dependency order (telemetry, then server), so teardown must be
// server-then-telemetry or the final spans have nowhere to go.
package shutdown

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"
)

type hook struct {
	name string
	fn   func(context.Context) error
}

// Sequence is an ordered set of teardown hooks.
type Sequence struct {
	timeout time.Duration
	hooks   []hook
}

// New returns a Sequence whose Execute is bounded by timeout.
//
// Pick a timeout below the pod's terminationGracePeriodSeconds, or
// Kubernetes will SIGKILL mid-drain.
func New(timeout time.Duration) *Sequence {
	return &Sequence{timeout: timeout}
}

// Add registers a teardown hook. Hooks run in reverse of this order.
func (s *Sequence) Add(name string, fn func(context.Context) error) {
	s.hooks = append(s.hooks, hook{name: name, fn: fn})
}

// Execute runs every hook in reverse registration order under a single
// shared deadline. A failing hook does not abort the sequence — the
// remaining hooks still run, and all errors are returned joined.
func (s *Sequence) Execute(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var errs []error
	for i := len(s.hooks) - 1; i >= 0; i-- {
		h := s.hooks[i]
		if err := h.fn(ctx); err != nil {
			errs = append(errs, fmt.Errorf("shutdown hook %q: %w", h.name, err))
		}
	}
	return errors.Join(errs...)
}

// WaitForSignal returns a context that is cancelled when the process
// receives SIGINT or SIGTERM.
func WaitForSignal(ctx context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
}
```

- [ ] **Step 4: Run the tests to verify they pass**

```bash
go test ./packages/go/shutdown/... -race -count=1 -v
```

Expected: PASS, 4 tests.

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(go/shutdown): ordered teardown with a shared deadline

Hooks run in reverse registration order so dependencies tear down after
their dependents. Failures are collected rather than aborting the
sequence, and the whole sequence is bounded so Kubernetes never has to
SIGKILL mid-drain."
```

---

## Task 9: ws-gateway config and server

**Files:**

- Create: `services/edge/ws-gateway/internal/config/config.go`, `config_test.go`
- Create: `services/edge/ws-gateway/internal/server/server.go`, `server_test.go`

**Interfaces:**

- Consumes: `packages/go/health`, `packages/go/telemetry`.
- Produces:
  - `config.Config{Port int; ShutdownTimeout, ReadTimeout, WriteTimeout time.Duration}`
  - `config.Load() (Config, error)`
  - `server.New(cfg config.Config, reg *health.Registry) *http.Server`

Phase 0 does not implement WebSocket handling — that is Phase 3. This is the instrumented HTTP skeleton the WebSocket work will be built into, so none of it is throwaway.

- [ ] **Step 1: Write the failing config test**

`services/edge/ws-gateway/internal/config/config_test.go`:

```go
package config

import (
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	got, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	want := Config{
		Port:            8080,
		ShutdownTimeout: 30 * time.Second,
		ReadTimeout:     10 * time.Second,
		WriteTimeout:    10 * time.Second,
	}
	if got != want {
		t.Errorf("Load() = %+v, want %+v", got, want)
	}
}

func TestLoadFromEnv(t *testing.T) {
	t.Setenv("PORT", "9090")
	t.Setenv("SHUTDOWN_TIMEOUT", "45s")

	got, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got.Port != 9090 {
		t.Errorf("Port = %d, want 9090", got.Port)
	}
	if got.ShutdownTimeout != 45*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 45s", got.ShutdownTimeout)
	}
}

func TestLoadRejectsBadPort(t *testing.T) {
	for _, v := range []string{"not-a-number", "0", "70000", "-1"} {
		t.Run(v, func(t *testing.T) {
			t.Setenv("PORT", v)
			if _, err := Load(); err == nil {
				t.Errorf("Load() accepted PORT=%q, want an error", v)
			}
		})
	}
}

func TestLoadRejectsBadDuration(t *testing.T) {
	t.Setenv("SHUTDOWN_TIMEOUT", "forever")
	if _, err := Load(); err == nil {
		t.Error("Load() accepted an unparseable SHUTDOWN_TIMEOUT, want an error")
	}
}
```

- [ ] **Step 2: Run it to verify it fails**

```bash
go test ./services/edge/ws-gateway/internal/config/... -v
```

Expected: build failure — `undefined: Load`, `undefined: Config`.

- [ ] **Step 3: Implement the config**

`services/edge/ws-gateway/internal/config/config.go`:

```go
// Package config parses ws-gateway configuration from the environment.
// It performs no I/O so it is fully testable.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config holds ws-gateway's runtime settings.
type Config struct {
	Port int

	// ShutdownTimeout bounds the drain sequence. Keep it below the pod's
	// terminationGracePeriodSeconds.
	ShutdownTimeout time.Duration

	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

// Load reads configuration from the environment, applying defaults and
// validating every value.
func Load() (Config, error) {
	port, err := intOr("PORT", 8080)
	if err != nil {
		return Config{}, err
	}
	if port < 1 || port > 65535 {
		return Config{}, fmt.Errorf("config: PORT must be in [1,65535], got %d", port)
	}

	shutdownTimeout, err := durationOr("SHUTDOWN_TIMEOUT", 30*time.Second)
	if err != nil {
		return Config{}, err
	}
	readTimeout, err := durationOr("READ_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}
	writeTimeout, err := durationOr("WRITE_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}

	return Config{
		Port:            port,
		ShutdownTimeout: shutdownTimeout,
		ReadTimeout:     readTimeout,
		WriteTimeout:    writeTimeout,
	}, nil
}

func intOr(key string, fallback int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("config: %s must be an integer, got %q", key, v)
	}
	return parsed, nil
}

func durationOr(key string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("config: %s must be a duration such as \"30s\", got %q", key, v)
	}
	return parsed, nil
}
```

- [ ] **Step 4: Run the tests to verify they pass**

```bash
go test ./services/edge/ws-gateway/internal/config/... -v
```

Expected: PASS, 7 subtests.

- [ ] **Step 5: Write the failing server test**

`services/edge/ws-gateway/internal/server/server_test.go`:

```go
package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/packages/go/health"
	"github.com/douglasedward/dougtv/services/edge/ws-gateway/internal/config"
)

func testConfig() config.Config {
	return config.Config{
		Port:            8080,
		ShutdownTimeout: 30 * time.Second,
		ReadTimeout:     10 * time.Second,
		WriteTimeout:    10 * time.Second,
	}
}

func TestServerAddressUsesConfiguredPort(t *testing.T) {
	srv := New(testConfig(), health.New())
	if srv.Addr != ":8080" {
		t.Errorf("Addr = %q, want \":8080\"", srv.Addr)
	}
}

func TestServerAppliesTimeouts(t *testing.T) {
	srv := New(testConfig(), health.New())
	if srv.ReadTimeout != 10*time.Second {
		t.Errorf("ReadTimeout = %v, want 10s", srv.ReadTimeout)
	}
	if srv.WriteTimeout != 10*time.Second {
		t.Errorf("WriteTimeout = %v, want 10s", srv.WriteTimeout)
	}
}

func TestHealthEndpoints(t *testing.T) {
	srv := New(testConfig(), health.New())

	for _, path := range []string{"/healthz", "/readyz"} {
		t.Run(path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			if rec.Code != http.StatusOK {
				t.Errorf("GET %s = %d, want 200", path, rec.Code)
			}
			if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", ct)
			}
		})
	}
}

func TestUnknownPathReturns404(t *testing.T) {
	srv := New(testConfig(), health.New())
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/nope", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("GET /nope = %d, want 404", rec.Code)
	}
}
```

- [ ] **Step 6: Run it to verify it fails**

```bash
go test ./services/edge/ws-gateway/internal/server/... -v
```

Expected: build failure — `undefined: New`.

- [ ] **Step 7: Implement the server**

`services/edge/ws-gateway/internal/server/server.go`:

```go
// Package server builds the ws-gateway HTTP handler tree. It owns no
// process lifecycle — main does the wiring and signal handling.
package server

import (
	"fmt"
	"net/http"

	"github.com/douglasedward/dougtv/packages/go/health"
	"github.com/douglasedward/dougtv/packages/go/telemetry"
	"github.com/douglasedward/dougtv/services/edge/ws-gateway/internal/config"
)

// New builds the HTTP server. WebSocket upgrade handling arrives in
// Phase 3; this is the instrumented skeleton it will live in.
func New(cfg config.Config, reg *health.Registry) *http.Server {
	mux := http.NewServeMux()

	// Health endpoints are deliberately not traced: probe traffic would
	// dominate the trace volume and tell us nothing.
	mux.Handle("GET /healthz", health.LivenessHandler())
	mux.Handle("GET /readyz", reg.ReadinessHandler())

	return &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Port),
		Handler:      mux,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}
}

// Instrumented wraps a handler with tracing and RED metrics. Application
// routes added in later phases go through this; health endpoints do not.
func Instrumented(h http.Handler) http.Handler {
	return telemetry.Middleware(h)
}
```

- [ ] **Step 8: Run the tests to verify they pass**

```bash
go test ./services/edge/ws-gateway/... -race -count=1 -v
```

Expected: PASS, all tests in both packages.

- [ ] **Step 9: Commit**

```bash
git add -A
git commit -m "feat(ws-gateway): validated env config and instrumented HTTP server

Config performs no I/O and rejects invalid ports and durations. The
server exposes health endpoints and the tracing wrapper that Phase 3's
WebSocket handling will be built into."
```

---

## Task 10: ws-gateway entrypoint

**Files:**

- Modify: `services/edge/ws-gateway/cmd/ws-gateway/main.go`

**Interfaces:**

- Consumes: `internal/config`, `internal/server`, `packages/go/{telemetry,health,shutdown}`.
- Produces: a runnable binary. This file is the template every later Go service is generated from.

- [ ] **Step 1: Replace `main.go` entirely**

```go
// Command ws-gateway serves WebSocket connections for viewers.
//
// Phase 0 scope: the instrumented HTTP skeleton — telemetry, health,
// graceful shutdown. WebSocket upgrade and fanout arrive in Phase 3.
//
// This file is the template for every Go service in the repo. The
// ordering below is load-bearing: telemetry is initialised first so that
// later failures are traced, and torn down last so final spans export.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"

	"github.com/douglasedward/dougtv/packages/go/health"
	"github.com/douglasedward/dougtv/packages/go/shutdown"
	"github.com/douglasedward/dougtv/packages/go/telemetry"
	"github.com/douglasedward/dougtv/services/edge/ws-gateway/internal/config"
	"github.com/douglasedward/dougtv/services/edge/ws-gateway/internal/server"
)

const serviceName = "ws-gateway"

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

	teardown := shutdown.New(cfg.ShutdownTimeout)

	// 1. Telemetry first — everything after this is observable.
	telemetryShutdown, err := telemetry.Init(ctx, telemetry.FromEnv(serviceName))
	if err != nil {
		return err
	}
	teardown.Add("telemetry", telemetryShutdown)

	// 2. Health registry. Phase 0 has no dependencies to check; Postgres,
	//    Redis and NATS checks register here as later phases add them.
	reg := health.New()

	// 3. HTTP server, registered last so it drains first.
	srv := server.New(cfg, reg)
	teardown.Add("http-server", func(ctx context.Context) error {
		return srv.Shutdown(ctx)
	})

	errCh := make(chan error, 1) // buffered: the goroutine must never block on exit
	go func() {
		slog.Info("listening", "addr", srv.Addr, "service", serviceName)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		slog.Info("shutdown signal received, draining", "timeout", cfg.ShutdownTimeout)
	}

	return teardown.Execute(context.Background())
}
```

- [ ] **Step 2: Build it**

```bash
go build ./services/edge/ws-gateway/...
go vet ./...
```

Expected: both succeed silently.

- [ ] **Step 3: Run it and verify the health endpoints**

In one terminal:

```bash
go run ./services/edge/ws-gateway/cmd/ws-gateway
```

Expected log line: `{"time":"…","level":"INFO","msg":"listening","addr":":8080","service":"ws-gateway"}`

In another terminal:

```bash
curl -s -w '\n%{http_code}\n' localhost:8080/healthz
curl -s -w '\n%{http_code}\n' localhost:8080/readyz
```

Expected:

```
{"status":"ok"}
200
{"status":"ok","checks":{}}
200
```

- [ ] **Step 4: Verify graceful shutdown**

Send SIGTERM to the running process:

```bash
kill -TERM $(pgrep -f 'ws-gateway')
```

Expected log lines, in order:

```
{"level":"INFO","msg":"shutdown signal received, draining","timeout":"30s"}
{"level":"INFO","msg":"stopped cleanly"}
```

The process must exit 0. If it hangs, the teardown deadline is not being enforced — revisit Task 8.

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(ws-gateway): wire telemetry, health and graceful shutdown

Establishes the entrypoint template every later Go service is generated
from. Ordering is load-bearing: telemetry initialises first and tears
down last so shutdown itself is observable."
```

---

## Task 11: Container images

**Files:**

- Modify: `services/edge/ws-gateway/Dockerfile`
- Create: `services/control/Dockerfile`
- Modify: `apps/web/Dockerfile`

**Interfaces:**

- Consumes: Task 2's `.dockerignore` and `.npmrc`; Task 10's binary.
- Produces: images `ws-gateway:dev`, `control:dev`, `web:dev`, all non-root.

This fixes spec defects #1 (missing `go.sum` — resolved in Task 6) and #2 (pnpm symlinks not copied).

- [ ] **Step 1: Rewrite the Go Dockerfile**

`services/edge/ws-gateway/Dockerfile`:

```dockerfile
# syntax=docker/dockerfile:1
FROM golang:1.26-alpine AS builder
WORKDIR /src

# Dependency layer — cached until go.mod/go.sum change.
COPY go.mod go.sum ./
RUN go mod download

# Source layers, narrowest first.
COPY packages/go ./packages/go
COPY services/edge/ws-gateway ./services/edge/ws-gateway

ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags="-s -w" \
      -o /out/ws-gateway \
      ./services/edge/ws-gateway/cmd/ws-gateway

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/ws-gateway /ws-gateway
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/ws-gateway"]
```

Note: `VERSION` is passed to the image as a build arg and surfaces through the `SERVICE_VERSION` env var at runtime rather than via `-X`, keeping the build reproducible.

- [ ] **Step 2: Build and verify the image runs as non-root**

```bash
docker build -f services/edge/ws-gateway/Dockerfile -t ws-gateway:dev .
docker run --rm -d --name wsg-test -p 18080:8080 ws-gateway:dev
sleep 1
curl -s localhost:18080/healthz
docker exec wsg-test /ws-gateway --help 2>/dev/null || true
docker inspect --format '{{.Config.User}}' ws-gateway:dev
docker rm -f wsg-test
```

Expected: `{"status":"ok"}` from curl, and `nonroot:nonroot` from inspect.

- [ ] **Step 3: Write the control Dockerfile**

`services/control/Dockerfile`. The original pattern copied only the service's `node_modules`, which under pnpm holds symlinks into a root store that was never copied — every image would have failed at runtime. `pnpm deploy` produces a genuinely self-contained tree instead.

```dockerfile
# syntax=docker/dockerfile:1
FROM node:22-alpine AS base
RUN corepack enable
WORKDIR /app

FROM base AS builder
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml .npmrc ./
COPY packages ./packages
COPY services/control ./services/control
RUN pnpm install --frozen-lockfile
RUN pnpm --filter @dougtv/control build
# --legacy is required for `deploy` in pnpm 9 workspaces; it produces a
# self-contained /out with real directories rather than store symlinks.
RUN pnpm --filter @dougtv/control deploy --prod --legacy /out

FROM node:22-alpine AS runner
WORKDIR /app
ENV NODE_ENV=production
COPY --from=builder --chown=node:node /out/node_modules ./node_modules
COPY --from=builder --chown=node:node /out/dist ./dist
USER node
EXPOSE 3000
CMD ["node", "dist/main"]
```

- [ ] **Step 4: Build and smoke-test the control image**

```bash
docker build -f services/control/Dockerfile -t control:dev .
docker run --rm -d --name control-test -p 13000:3000 control:dev
sleep 3
curl -s -w '\n%{http_code}\n' localhost:13000/healthz
docker rm -f control-test
```

Expected: `{"status":"ok"}` and `200`. If the container exits immediately with `Cannot find module`, the `deploy` step did not include `dist` — confirm `"files": ["dist"]` is present in `services/control/package.json`.

- [ ] **Step 5: Fix the web Dockerfile's runner stage**

`apps/web/Dockerfile` — replace the final stage only, so the standalone output is copied with the correct ownership and a non-root user:

```dockerfile
FROM node:22-alpine AS runner
WORKDIR /app
ENV NODE_ENV=production
COPY --from=builder --chown=node:node /app/apps/web/.next/standalone ./
COPY --from=builder --chown=node:node /app/apps/web/.next/static ./apps/web/.next/static
USER node
EXPOSE 3000
CMD ["node", "apps/web/server.js"]
```

- [ ] **Step 6: Wire up Tailwind so the web build is not silently inert**

Create `apps/web/postcss.config.mjs`:

```js
export default {
  plugins: { tailwindcss: {}, autoprefixer: {} },
};
```

Create `apps/web/src/app/globals.css`:

```css
@tailwind base;
@tailwind components;
@tailwind utilities;
```

Add the import as the first line of `apps/web/src/app/layout.tsx`:

```ts
import './globals.css';
```

Add the missing dependencies:

```bash
pnpm --filter @dougtv/web add -D autoprefixer postcss
```

- [ ] **Step 7: Verify Tailwind now emits CSS**

```bash
pnpm --filter @dougtv/web build
grep -rl 'tailwind' apps/web/.next/static/css/ >/dev/null && echo "TAILWIND OK"
```

Expected: `TAILWIND OK`. Before this task the build produced no CSS at all.

- [ ] **Step 8: Commit**

```bash
git add -A
git commit -m "fix: working container images for all three services

- Go: distroless nonroot, layered deps, builds against the go.sum added
  in Task 6 (the old Dockerfile referenced a file that never existed)
- control: pnpm deploy --legacy produces a self-contained tree; the old
  pattern copied store symlinks whose targets were never in the image
- web: non-root runner, and wire up PostCSS/globals.css so Tailwind
  actually emits CSS instead of silently doing nothing"
```

---

## Task 12: Local Kubernetes cluster and manifests

**Files:**

- Create: `infra/k3d/cluster.yaml`
- Create: `infra/k8s/base/{namespace.yaml,kustomization.yaml}`
- Create: `infra/k8s/services/ws-gateway/{deployment.yaml,service.yaml,kustomization.yaml}`

**Interfaces:**

- Consumes: Task 11's images; Task 2's `make` targets.
- Produces: a running cluster named `dougtv` with a local registry at `k3d-dougtv-registry:5000`, namespace `dougtv`, and `ws-gateway` reachable in-cluster at `http://ws-gateway.dougtv.svc.cluster.local:8080`.

k3s has no macOS build. k3d runs real k3s inside Docker and exposes the same API, so manifests are portable to a Linux k3s host unchanged.

- [ ] **Step 1: Install the Kubernetes toolchain**

```bash
brew install k3d kubectl helm
k3d version && kubectl version --client && helm version
```

- [ ] **Step 2: Define the cluster**

`infra/k3d/cluster.yaml`:

```yaml
apiVersion: k3d.io/v1alpha5
kind: Simple
metadata:
  name: dougtv
servers: 1
agents: 2
registries:
  create:
    name: dougtv-registry
    host: '0.0.0.0'
    hostPort: '5001'
ports:
  - port: 8080:80
    nodeFilters:
      - loadbalancer
  - port: 8443:443
    nodeFilters:
      - loadbalancer
options:
  k3s:
    extraArgs:
      # Traefik ships with k3s; we use it for ingress in later phases.
      - arg: --disable=metrics-server
        nodeFilters:
          - server:*
```

`metrics-server` is disabled because kube-prometheus-stack (Task 13) provides the same signal and running both wastes memory on a laptop.

- [ ] **Step 3: Create the cluster**

```bash
make cluster-up
kubectl cluster-info
kubectl get nodes
```

Expected: three nodes (`k3d-dougtv-server-0`, `k3d-dougtv-agent-0`, `k3d-dougtv-agent-1`), all `Ready`.

- [ ] **Step 4: Create the namespace manifest**

`infra/k8s/base/namespace.yaml`:

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: dougtv
  labels:
    app.kubernetes.io/part-of: dougtv
```

`infra/k8s/base/kustomization.yaml`:

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - namespace.yaml
```

- [ ] **Step 5: Write the ws-gateway deployment**

`infra/k8s/services/ws-gateway/deployment.yaml`. The shutdown settings here pair with Task 8's sequence — get them wrong and Kubernetes SIGKILLs mid-drain.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ws-gateway
  namespace: dougtv
  labels:
    app.kubernetes.io/name: ws-gateway
    app.kubernetes.io/part-of: dougtv
spec:
  replicas: 2
  selector:
    matchLabels:
      app.kubernetes.io/name: ws-gateway
  template:
    metadata:
      labels:
        app.kubernetes.io/name: ws-gateway
    spec:
      # Must exceed SHUTDOWN_TIMEOUT (30s) plus the preStop sleep (5s),
      # or the kubelet SIGKILLs the pod while it is still draining.
      terminationGracePeriodSeconds: 45
      securityContext:
        runAsNonRoot: true
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: ws-gateway
          image: k3d-dougtv-registry:5000/ws-gateway:dev
          imagePullPolicy: IfNotPresent
          ports:
            - name: http
              containerPort: 8080
          env:
            - name: PORT
              value: '8080'
            - name: SHUTDOWN_TIMEOUT
              value: '30s'
            - name: SERVICE_VERSION
              value: 'dev'
            - name: ENVIRONMENT
              value: 'local'
            - name: OTEL_EXPORTER_OTLP_ENDPOINT
              value: 'otel-collector-opentelemetry-collector.observability.svc.cluster.local:4317'
            - name: OTEL_TRACES_SAMPLER_ARG
              value: '1.0'
          lifecycle:
            preStop:
              exec:
                # Give kube-proxy time to remove this pod from endpoints
                # before the process stops accepting. Without this, some
                # requests are routed to a draining pod.
                command: ['/bin/sh', '-c', 'sleep 5']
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
              cpu: 50m
              memory: 64Mi
            limits:
              memory: 256Mi
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ['ALL']
```

Note the absence of a CPU limit: CPU throttling on a latency-sensitive fanout service creates artificial p99 spikes that would corrupt Phase 3's measurements. Memory is limited because a leak should kill the pod.

Distroless has no `/bin/sh`, so the `preStop` exec above will fail. Fix it in the next step.

- [ ] **Step 6: Fix the preStop hook for a distroless image**

Distroless images contain no shell. Replace the `lifecycle` block with an HTTP-based hook — Kubernetes performs the request itself, so no in-container binary is needed:

```yaml
lifecycle:
  preStop:
    httpGet:
      path: /healthz
      port: http
```

This is a no-op request whose only purpose is to occupy the pre-stop window while endpoint removal propagates. Kubernetes waits for it to complete before sending SIGTERM.

- [ ] **Step 7: Write the service and kustomization**

`infra/k8s/services/ws-gateway/service.yaml`:

```yaml
apiVersion: v1
kind: Service
metadata:
  name: ws-gateway
  namespace: dougtv
  labels:
    app.kubernetes.io/name: ws-gateway
spec:
  selector:
    app.kubernetes.io/name: ws-gateway
  ports:
    - name: http
      port: 8080
      targetPort: http
```

`infra/k8s/services/ws-gateway/kustomization.yaml`:

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: dougtv
resources:
  - ../../base
  - deployment.yaml
  - service.yaml
```

- [ ] **Step 8: Deploy and verify**

```bash
make deploy
kubectl -n dougtv get pods -o wide
```

Expected: two `ws-gateway` pods, `2/2 Running`, `READY 1/1` each.

- [ ] **Step 9: Verify the service responds in-cluster**

```bash
kubectl -n dougtv run curl-test --rm -it --restart=Never \
  --image=curlimages/curl:latest -- \
  curl -s http://ws-gateway.dougtv.svc.cluster.local:8080/readyz
```

Expected: `{"status":"ok","checks":{}}`.

- [ ] **Step 10: Verify graceful drain under rollout**

```bash
kubectl -n dougtv rollout restart deploy/ws-gateway
kubectl -n dougtv rollout status deploy/ws-gateway --timeout=90s
kubectl -n dougtv logs -l app.kubernetes.io/name=ws-gateway --tail=20 --previous 2>/dev/null | grep -c 'stopped cleanly'
```

Expected: the rollout completes, and at least one `stopped cleanly` line appears. A pod killed rather than drained will not log it.

- [ ] **Step 11: Commit**

```bash
git add -A
git commit -m "feat(infra): k3d cluster and ws-gateway Kubernetes manifests

k3d rather than k3s because k3s has no macOS build; manifests are
portable to a Linux k3s host unchanged. Deployment pairs
terminationGracePeriodSeconds with the app's own shutdown timeout, and
omits a CPU limit so throttling cannot corrupt Phase 3 latency numbers."
```

---

## Task 13: Observability stack

**Files:**

- Create: `infra/observability/install.sh`
- Create: `infra/observability/values/{kube-prometheus-stack,tempo,loki,otel-collector}.yaml`

**Interfaces:**

- Consumes: Task 12's cluster.
- Produces: namespace `observability` containing Prometheus, Grafana, Tempo, Loki, and an OTel Collector DaemonSet reachable at `otel-collector-opentelemetry-collector.observability.svc.cluster.local:4317`. Grafana is pre-provisioned with Prometheus, Tempo, and Loki datasources.

- [ ] **Step 1: Write the Tempo values**

`infra/observability/values/tempo.yaml`:

```yaml
# Single-binary Tempo with filesystem storage. Adequate for a laptop and
# for CI; swap for the distributed chart if trace volume outgrows it.
tempo:
  storage:
    trace:
      backend: local
      local:
        path: /var/tempo/traces
  receivers:
    otlp:
      protocols:
        grpc:
          endpoint: 0.0.0.0:4317
        http:
          endpoint: 0.0.0.0:4318
  retention: 24h

persistence:
  enabled: true
  size: 5Gi

service:
  type: ClusterIP
```

- [ ] **Step 2: Write the Loki values**

`infra/observability/values/loki.yaml`:

```yaml
deploymentMode: SingleBinary

loki:
  auth_enabled: false
  commonConfig:
    replication_factor: 1
  storage:
    type: filesystem
  schemaConfig:
    configs:
      - from: '2024-01-01'
        store: tsdb
        object_store: filesystem
        schema: v13
        index:
          prefix: index_
          period: 24h
  limits_config:
    retention_period: 72h

singleBinary:
  replicas: 1
  persistence:
    enabled: true
    size: 5Gi

# Disable the components that only apply to distributed mode.
read:
  replicas: 0
write:
  replicas: 0
backend:
  replicas: 0
chunksCache:
  enabled: false
resultsCache:
  enabled: false
lokiCanary:
  enabled: false
test:
  enabled: false
gateway:
  enabled: false
```

- [ ] **Step 3: Write the OTel Collector values**

`infra/observability/values/otel-collector.yaml`. This is the hub: services export here, and it fans out to Tempo and Prometheus.

```yaml
mode: daemonset

image:
  repository: otel/opentelemetry-collector-contrib

presets:
  # Scrapes pod logs and forwards them to Loki.
  logsCollection:
    enabled: true
  kubernetesAttributes:
    enabled: true

config:
  receivers:
    otlp:
      protocols:
        grpc:
          endpoint: 0.0.0.0:4317
        http:
          endpoint: 0.0.0.0:4318

  processors:
    batch:
      timeout: 5s
      send_batch_size: 1024
    memory_limiter:
      check_interval: 1s
      limit_percentage: 80
      spike_limit_percentage: 25

  exporters:
    otlp/tempo:
      endpoint: tempo.observability.svc.cluster.local:4317
      tls:
        insecure: true
    otlphttp/loki:
      endpoint: http://loki.observability.svc.cluster.local:3100/otlp
    prometheus:
      endpoint: 0.0.0.0:8889
      # Preserve resource attributes as labels so service.name is
      # queryable in Prometheus.
      resource_to_telemetry_conversion:
        enabled: true

  service:
    pipelines:
      # Only components declared above are listed here. The enabled
      # presets inject their own into every pipeline (k8sattributes into
      # all three, filelog into logs) — listing them again produces a
      # duplicate-component error at collector startup.
      traces:
        receivers: [otlp]
        processors: [memory_limiter, batch]
        exporters: [otlp/tempo]
      metrics:
        receivers: [otlp]
        processors: [memory_limiter, batch]
        exporters: [prometheus]
      logs:
        receivers: [otlp]
        processors: [memory_limiter, batch]
        exporters: [otlphttp/loki]

ports:
  metrics:
    enabled: true
    containerPort: 8889
    servicePort: 8889
    protocol: TCP
```

- [ ] **Step 3b: Verify the merged collector config before installing**

Preset merging is the most common source of a crash-looping collector. Render the chart and inspect the result rather than discovering it at runtime:

```bash
helm repo add open-telemetry https://open-telemetry.github.io/opentelemetry-helm-charts >/dev/null
helm repo update >/dev/null
helm template otel-collector open-telemetry/opentelemetry-collector \
  --values infra/observability/values/otel-collector.yaml | \
  grep -A 40 'relay: |'
```

Expected in the rendered `service.pipelines`: `k8sattributes` present in all three processor lists, and `filelog` present in the logs receivers — both injected by the presets, neither duplicated. If any component appears twice, remove it from the values file.

- [ ] **Step 4: Write the kube-prometheus-stack values**

`infra/observability/values/kube-prometheus-stack.yaml`:

```yaml
grafana:
  adminPassword: dougtv
  service:
    type: ClusterIP
  additionalDataSources:
    - name: Tempo
      type: tempo
      uid: tempo
      url: http://tempo.observability.svc.cluster.local:3100
      access: proxy
      jsonData:
        # Pivot from a trace span to the logs for that pod.
        tracesToLogsV2:
          datasourceUid: loki
          spanStartTimeShift: -2m
          spanEndTimeShift: 2m
          tags: [{ key: 'service.name', value: 'service_name' }]
        serviceMap:
          datasourceUid: prometheus
    - name: Loki
      type: loki
      uid: loki
      url: http://loki.observability.svc.cluster.local:3100
      access: proxy
  sidecar:
    dashboards:
      enabled: true
      label: grafana_dashboard
      searchNamespace: ALL

prometheus:
  prometheusSpec:
    retention: 24h
    # Scrape the OTel Collector's Prometheus exporter so application
    # metrics land alongside cluster metrics.
    additionalScrapeConfigs:
      - job_name: otel-collector
        kubernetes_sd_configs:
          - role: pod
            namespaces:
              names: [observability]
        relabel_configs:
          - source_labels: [__meta_kubernetes_pod_label_app_kubernetes_io_name]
            action: keep
            regex: opentelemetry-collector
          - source_labels: [__meta_kubernetes_pod_container_port_number]
            action: keep
            regex: '8889'
    resources:
      requests:
        memory: 512Mi
      limits:
        memory: 2Gi

# Not useful on a single-node-per-role local cluster and noisy in alerts.
defaultRules:
  rules:
    etcd: false
    kubeSchedulerAlerting: false
    kubeProxy: false
alertmanager:
  enabled: false
```

- [ ] **Step 5: Write the install script**

`infra/observability/install.sh`:

```bash
#!/usr/bin/env bash
# Installs the observability stack into the current kubectl context.
# Idempotent: re-running upgrades in place.
set -euo pipefail

NS=observability

echo "==> Adding Helm repos"
helm repo add grafana https://grafana.github.io/helm-charts >/dev/null
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null
helm repo add open-telemetry https://open-telemetry.github.io/opentelemetry-helm-charts >/dev/null
helm repo update >/dev/null

kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -

cd "$(dirname "$0")"

echo "==> Installing Tempo"
helm upgrade --install tempo grafana/tempo \
  --namespace "$NS" --values values/tempo.yaml --wait --timeout 5m

echo "==> Installing Loki"
helm upgrade --install loki grafana/loki \
  --namespace "$NS" --values values/loki.yaml --wait --timeout 10m

echo "==> Installing kube-prometheus-stack"
helm upgrade --install kube-prometheus-stack prometheus-community/kube-prometheus-stack \
  --namespace "$NS" --values values/kube-prometheus-stack.yaml --wait --timeout 10m

echo "==> Installing the OTel Collector"
helm upgrade --install otel-collector open-telemetry/opentelemetry-collector \
  --namespace "$NS" --values values/otel-collector.yaml --wait --timeout 5m

echo
echo "Stack installed. Pin the chart versions now that they resolved:"
helm list -n "$NS" -o table
echo
echo "Grafana:  kubectl -n $NS port-forward svc/kube-prometheus-stack-grafana 3001:80"
echo "          then http://localhost:3001  (admin / dougtv)"
```

```bash
chmod +x infra/observability/install.sh
```

- [ ] **Step 6: Install the stack**

```bash
make observability
```

This takes several minutes. Expected final output: a `helm list` table with four releases in `deployed` status.

- [ ] **Step 7: Verify every component is running**

```bash
kubectl -n observability get pods
```

Expected: pods for `tempo`, `loki`, `kube-prometheus-stack-grafana`, `prometheus-kube-prometheus-stack-prometheus-0`, and one `otel-collector-opentelemetry-collector` per node (3 total) — all `Running`.

- [ ] **Step 8: Pin the resolved chart versions**

```bash
helm list -n observability -o json | \
  python3 -c 'import json,sys; [print(f"{r[\"name\"]}: {r[\"chart\"]}") for r in json.load(sys.stdin)]'
```

Record the output as a comment block at the top of `install.sh`, and add `--version <x>` to each `helm upgrade` line so installs are reproducible.

- [ ] **Step 9: Commit**

```bash
git add -A
git commit -m "feat(infra): observability stack — OTel Collector, Tempo, Loki, Prometheus, Grafana

Services export to the Collector rather than to backends directly, so
backends can be swapped without touching service code. Grafana is
pre-provisioned with all three datasources and trace-to-log correlation."
```

---

## Task 14: Prove the trace pipeline end to end

**Files:**

- Create: `infra/observability/smoke-trace.sh`
- Create: `infra/observability/dashboards/phase-0-service-health.json`
- Modify: `services/edge/ws-gateway/internal/server/server.go`

**Interfaces:**

- Consumes: Tasks 12 and 13.
- Produces: `make smoke` — the automated form of the Phase 0 exit criterion. Reused verbatim by CI in Task 15.

**This task is the Phase 0 exit criterion.** Everything before it is setup.

- [ ] **Step 1: Add a traced endpoint worth observing**

Health endpoints are deliberately untraced, so nothing currently produces a span. Add a minimal traced route to `server.go` — replace the `New` function body's mux setup:

```go
func New(cfg config.Config, reg *health.Registry) *http.Server {
	mux := http.NewServeMux()

	// Health endpoints are deliberately not traced: probe traffic would
	// dominate trace volume and tell us nothing.
	mux.Handle("GET /healthz", health.LivenessHandler())
	mux.Handle("GET /readyz", reg.ReadinessHandler())

	// Traced application routes. Phase 3 replaces this with the
	// WebSocket upgrade handler; it exists now to prove the pipeline.
	app := http.NewServeMux()
	app.HandleFunc("GET /api/v1/ping", func(w http.ResponseWriter, r *http.Request) {
		_, span := otel.Tracer("ws-gateway").Start(r.Context(), "ping.handle")
		defer span.End()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"pong":true}`))
	})
	mux.Handle("/api/", Instrumented(app))

	return &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Port),
		Handler:      mux,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}
}
```

Add `"go.opentelemetry.io/otel"` to the import block.

- [ ] **Step 2: Add a test for the new route**

Append to `services/edge/ws-gateway/internal/server/server_test.go`:

```go
func TestPingEndpoint(t *testing.T) {
	srv := New(testConfig(), health.New())
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/ping", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Body.String(); got != `{"pong":true}` {
		t.Errorf("body = %q, want {\"pong\":true}", got)
	}
}
```

- [ ] **Step 3: Run the tests**

```bash
go test ./services/edge/ws-gateway/... -race -count=1
```

Expected: PASS.

- [ ] **Step 4: Write the smoke test script**

`infra/observability/smoke-trace.sh`:

```bash
#!/usr/bin/env bash
# Phase 0 exit criterion: a request to ws-gateway produces a trace that
# is queryable in Tempo. Used locally via `make smoke` and by CI.
set -euo pipefail

NS_APP=dougtv
NS_OBS=observability
SERVICE_NAME=ws-gateway

echo "==> Waiting for ws-gateway to be ready"
kubectl -n "$NS_APP" rollout status deploy/ws-gateway --timeout=120s

echo "==> Generating traffic"
kubectl -n "$NS_APP" run smoke-curl --rm -i --restart=Never --quiet \
  --image=curlimages/curl:latest -- \
  sh -c 'for i in $(seq 1 20); do curl -sf http://ws-gateway.dougtv.svc.cluster.local:8080/api/v1/ping >/dev/null; done; echo generated'

echo "==> Waiting for the batch span processor to flush"
sleep 15

echo "==> Querying Tempo for traces from $SERVICE_NAME"
RESULT=$(kubectl -n "$NS_OBS" run tempo-query --rm -i --restart=Never --quiet \
  --image=curlimages/curl:latest -- \
  curl -sf --get \
    --data-urlencode "q={ resource.service.name = \"$SERVICE_NAME\" }" \
    --data-urlencode "limit=5" \
    "http://tempo.observability.svc.cluster.local:3100/api/search")

echo "$RESULT"

if echo "$RESULT" | grep -q '"traceID"'; then
  echo
  echo "PASS: traces from $SERVICE_NAME are queryable in Tempo."
  exit 0
fi

echo
echo "FAIL: no traces found for $SERVICE_NAME." >&2
echo "Debug with:" >&2
echo "  kubectl -n $NS_APP logs -l app.kubernetes.io/name=ws-gateway --tail=50" >&2
echo "  kubectl -n $NS_OBS logs -l app.kubernetes.io/name=opentelemetry-collector --tail=50" >&2
exit 1
```

```bash
chmod +x infra/observability/smoke-trace.sh
```

- [ ] **Step 5: Rebuild, redeploy and run the smoke test**

```bash
make deploy
make smoke
```

Expected final line: `PASS: traces from ws-gateway are queryable in Tempo.`

If it fails, work the pipeline in order: does the pod log show it started? Does the collector log show received spans? Is `OTEL_EXPORTER_OTLP_ENDPOINT` in the deployment resolving to the collector's actual service name (`kubectl -n observability get svc`)?

- [ ] **Step 6: Verify the trace visually in Grafana**

```bash
kubectl -n observability port-forward svc/kube-prometheus-stack-grafana 3001:80
```

Open `http://localhost:3001` (admin / dougtv) → Explore → Tempo datasource → Search → Service Name `ws-gateway`. Confirm you can open a trace and see the `GET /api/v1/ping` server span with a child `ping.handle` span.

**This is the moment Phase 0 exists for.** Take a screenshot for `docs/`.

- [ ] **Step 7: Create the Phase 0 dashboard**

`infra/observability/dashboards/phase-0-service-health.json`:

```json
{
  "title": "Phase 0 — Service Health",
  "uid": "dougtv-phase-0",
  "tags": ["dougtv", "phase-0"],
  "timezone": "browser",
  "schemaVersion": 39,
  "refresh": "10s",
  "time": { "from": "now-30m", "to": "now" },
  "panels": [
    {
      "type": "timeseries",
      "title": "Request rate by route",
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "gridPos": { "h": 8, "w": 12, "x": 0, "y": 0 },
      "targets": [
        {
          "expr": "sum by (http_route) (rate(http_server_request_duration_seconds_count[5m]))",
          "legendFormat": "{{http_route}}"
        }
      ]
    },
    {
      "type": "timeseries",
      "title": "Request duration p50 / p95 / p99",
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "gridPos": { "h": 8, "w": 12, "x": 12, "y": 0 },
      "targets": [
        {
          "expr": "histogram_quantile(0.50, sum by (le) (rate(http_server_request_duration_seconds_bucket[5m])))",
          "legendFormat": "p50"
        },
        {
          "expr": "histogram_quantile(0.95, sum by (le) (rate(http_server_request_duration_seconds_bucket[5m])))",
          "legendFormat": "p95"
        },
        {
          "expr": "histogram_quantile(0.99, sum by (le) (rate(http_server_request_duration_seconds_bucket[5m])))",
          "legendFormat": "p99"
        }
      ]
    },
    {
      "type": "stat",
      "title": "Pods ready",
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "gridPos": { "h": 5, "w": 6, "x": 0, "y": 8 },
      "targets": [
        {
          "expr": "sum(kube_deployment_status_replicas_ready{namespace=\"dougtv\"})",
          "legendFormat": "ready"
        }
      ]
    },
    {
      "type": "timeseries",
      "title": "Container restarts",
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "gridPos": { "h": 5, "w": 18, "x": 6, "y": 8 },
      "targets": [
        {
          "expr": "sum by (pod) (increase(kube_pod_container_status_restarts_total{namespace=\"dougtv\"}[15m]))",
          "legendFormat": "{{pod}}"
        }
      ]
    }
  ]
}
```

- [ ] **Step 8: Load the dashboard into Grafana**

The Grafana sidecar picks up ConfigMaps labelled `grafana_dashboard`:

```bash
kubectl -n observability create configmap phase-0-dashboard \
  --from-file=infra/observability/dashboards/phase-0-service-health.json \
  --dry-run=client -o yaml | \
  kubectl label -f - --local -o yaml grafana_dashboard=1 --dry-run=client | \
  kubectl apply -f -
```

Verify in Grafana: Dashboards → "Phase 0 — Service Health" appears and the request-rate panel shows data after running `make smoke` again.

- [ ] **Step 9: Commit**

```bash
git add -A
git commit -m "feat(observability): prove the trace pipeline end to end

Adds a traced /api/v1/ping route, an automated smoke test asserting the
span is queryable in Tempo, and the Phase 0 health dashboard. This is
the Phase 0 exit criterion in executable form."
```

---

## Task 15: CI

**Files:**

- Create: `.github/workflows/ci.yml`
- Create: `.github/workflows/deploy-smoke.yml`

**Interfaces:**

- Consumes: every prior task.
- Produces: PR checks (lint, test, buf, image builds) and a main-branch job that reproduces the whole cluster from scratch and runs `smoke-trace.sh`.

The spec's exit criterion says the service "deploys to k3s through CI". A local k3d cluster is unreachable from a hosted runner, so CI creates its own ephemeral cluster inside the runner. This is strictly better: the whole stack is proven reproducible from zero on every merge.

- [ ] **Step 1: Write the PR workflow**

`.github/workflows/ci.yml`:

```yaml
name: CI

on:
  pull_request:
  push:
    branches: [main]

concurrency:
  group: ci-${{ github.ref }}
  cancel-in-progress: true

jobs:
  go:
    name: Go — vet, test, build
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with:
          go-version: '1.26'
          cache: true
      - run: go vet ./...
      - run: go test ./... -race -count=1 -coverprofile=coverage.out
      - run: go build ./...
      - uses: actions/upload-artifact@v4
        with:
          name: go-coverage
          path: coverage.out

  node:
    name: Node — lint, typecheck, test, build
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: pnpm/action-setup@v4
        with:
          version: 9.15.0
      - uses: actions/setup-node@v4
        with:
          node-version: 22
          cache: pnpm
      - run: pnpm install --frozen-lockfile
      - run: pnpm lint
      - run: pnpm format:check
      - run: pnpm turbo typecheck
      - run: pnpm test
      - run: pnpm build

  proto:
    name: Proto — lint and breaking-change check
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
        with:
          fetch-depth: 0
      - uses: bufbuild/buf-setup-action@v1
      - name: Lint
        run: buf lint
        working-directory: packages/proto
      - name: Breaking change detection
        # Skipped on main since there is nothing newer to compare against.
        if: github.event_name == 'pull_request'
        run: buf breaking --against "https://github.com/${{ github.repository }}.git#branch=main,subdir=packages/proto"
        working-directory: packages/proto
      - name: Generated code is up to date
        run: |
          buf generate
          git diff --exit-code -- gen/ || {
            echo "::error::packages/proto/gen is stale. Run 'buf generate' and commit."
            exit 1
          }
        working-directory: packages/proto

  images:
    name: Build container images
    runs-on: ubuntu-latest
    strategy:
      matrix:
        include:
          - name: ws-gateway
            dockerfile: services/edge/ws-gateway/Dockerfile
          - name: control
            dockerfile: services/control/Dockerfile
          - name: web
            dockerfile: apps/web/Dockerfile
    steps:
      - uses: actions/checkout@v4
      - uses: docker/setup-buildx-action@v3
      - uses: docker/build-push-action@v6
        with:
          context: .
          file: ${{ matrix.dockerfile }}
          push: false
          tags: ${{ matrix.name }}:ci
          cache-from: type=gha,scope=${{ matrix.name }}
          cache-to: type=gha,mode=max,scope=${{ matrix.name }}
```

- [ ] **Step 2: Write the deploy-and-smoke workflow**

`.github/workflows/deploy-smoke.yml`:

```yaml
name: Deploy Smoke

on:
  push:
    branches: [main]
  workflow_dispatch:

concurrency:
  group: deploy-smoke
  cancel-in-progress: true

jobs:
  smoke:
    name: Ephemeral k3d — deploy and assert traces
    runs-on: ubuntu-latest
    timeout-minutes: 30
    steps:
      - uses: actions/checkout@v4

      - name: Install k3d, kubectl and helm
        run: |
          curl -sfL https://raw.githubusercontent.com/k3d-io/k3d/main/install.sh | bash
          curl -sfLO "https://dl.k8s.io/release/$(curl -sfL https://dl.k8s.io/release/stable.txt)/bin/linux/amd64/kubectl"
          sudo install -m 0755 kubectl /usr/local/bin/kubectl
          curl -sfL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | bash

      - name: Create the cluster
        run: |
          # One agent instead of two: the runner has limited memory and
          # the smoke test does not need scheduling spread.
          k3d cluster create dougtv \
            --agents 1 \
            --registry-create dougtv-registry:0.0.0.0:5001 \
            --wait --timeout 300s
          kubectl get nodes

      - name: Build and import the ws-gateway image
        run: |
          docker build -f services/edge/ws-gateway/Dockerfile -t k3d-dougtv-registry:5000/ws-gateway:dev .
          k3d image import k3d-dougtv-registry:5000/ws-gateway:dev -c dougtv

      - name: Install the observability stack
        run: ./infra/observability/install.sh

      - name: Deploy ws-gateway
        run: |
          kubectl apply -k infra/k8s/services/ws-gateway
          kubectl -n dougtv rollout status deploy/ws-gateway --timeout=180s

      - name: Assert the trace pipeline works
        run: ./infra/observability/smoke-trace.sh

      - name: Assert graceful drain on rollout
        run: |
          kubectl -n dougtv rollout restart deploy/ws-gateway
          kubectl -n dougtv rollout status deploy/ws-gateway --timeout=180s
          sleep 5
          if kubectl -n dougtv logs -l app.kubernetes.io/name=ws-gateway --tail=100 --prefix --previous 2>/dev/null | grep -q 'stopped cleanly'; then
            echo "PASS: pods drained gracefully"
          else
            echo "::error::No 'stopped cleanly' log found — pods were killed rather than drained"
            exit 1
          fi

      - name: Dump diagnostics on failure
        if: failure()
        run: |
          kubectl get pods -A
          kubectl -n dougtv describe pods
          kubectl -n dougtv logs -l app.kubernetes.io/name=ws-gateway --tail=200 --prefix || true
          kubectl -n observability logs -l app.kubernetes.io/name=opentelemetry-collector --tail=200 --prefix || true
```

- [ ] **Step 3: Validate the workflow syntax locally**

```bash
python3 -c "import yaml,sys; [yaml.safe_load(open(f)) for f in ['.github/workflows/ci.yml','.github/workflows/deploy-smoke.yml']]; print('YAML OK')"
```

Expected: `YAML OK`.

- [ ] **Step 4: Commit and push, then verify CI actually runs**

```bash
git add -A
git commit -m "ci: PR checks and ephemeral-cluster deploy smoke test

The PR workflow runs Go and Node checks, buf lint plus breaking-change
detection, and builds all three images. On main, deploy-smoke creates a
throwaway k3d cluster, installs the full observability stack, deploys
ws-gateway and asserts both that its traces reach Tempo and that its
pods drain gracefully — the Phase 0 exit criterion, automated."
git push -u origin HEAD
```

- [ ] **Step 5: Watch the run and fix what breaks**

```bash
gh run watch
```

Both workflows must go green. Do not proceed to Task 16 with a red build — a foundation phase that ships broken CI has failed at its one job.

---

## Task 16: Documentation

**Files:**

- Create: `README.md`, `.env.example`
- Create: `docs/adr/0001-architecture-reframe.md`

**Interfaces:**

- Consumes: everything.
- Produces: the entry point a reviewer reads first.

For a portfolio repository the README is the highest-leverage file in the project. It is read before any code.

- [ ] **Step 1: Write the README**

`README.md`:

````markdown
# dougtv

A live-streaming platform built as a learning vehicle: Go at the edge, an
event spine on NATS JetStream, a media pipeline, and realtime analytics —
with the observability to actually see all of it working.

## Status

**Phase 0 (Foundation) — complete.** The deploy-and-observe loop works end
to end: a Go service, instrumented with OpenTelemetry, deployed to
Kubernetes by CI, with traces queryable in Tempo and asserted by an
automated smoke test.

| Phase | Capability         | Exit criterion                                              | Status  |
| ----- | ------------------ | ----------------------------------------------------------- | ------- |
| 0     | Foundation         | Service deploys via CI, traces land in Tempo                | ✅ Done |
| 1     | Media pipeline     | OBS → three renditions → browser playback, latency measured | ⬜ Next |
| 2     | Event spine        | Consumer killed and replayed with zero duplicate effects    | ⬜      |
| 3     | Edge concurrency   | 10k connections, published p99, degradation postmortem      | ⬜      |
| 4     | Realtime analytics | Sub-second viewer graph under 10k simulated viewers         | ⬜      |

## Architecture

Seven services, sized by how much they teach rather than by domain
tidiness. The original scaffold had 22; see
[ADR-0001](docs/adr/0001-architecture-reframe.md) for why that changed.

```
apps/web              Next.js — viewer + broadcaster studio
services/
  control             NestJS — ten modules (identity, channel, catalog, …)
  edge/ws-gateway     Go — WebSocket fanout            [Phase 3]
  edge/ingest         Go — RTMP ingest                 [Phase 1]
  media/transcoder    Go — ffmpeg ladder → HLS         [Phase 1]
  realtime/chat       Go — chat + presence             [Phase 3]
  analytics/ingest    Go — events → ClickHouse         [Phase 4]
  ml/moderation       Python — classification          [Phase 3]
packages/
  go/{telemetry,health,shutdown}   Shared Go libraries
  proto                            Protobuf — the single schema source
tools/loadgen         Go — load harness                [Phase 1]
```

Services marked with a phase do not exist yet. They are created in the
phase that builds them, from the template in
`services/edge/ws-gateway/cmd/ws-gateway/main.go` — deliberately, because
empty scaffolds teach nothing and hide judgment.

## Quick start

Prerequisites: Docker, Go 1.26, Node 22, pnpm 9, and `brew install k3d
kubectl helm bufbuild/buf/buf`.

```bash
pnpm install
make test              # Go and Node test suites
make cluster-up        # local k3d cluster (k3s in Docker)
make observability     # Prometheus, Grafana, Tempo, Loki, OTel Collector
make deploy            # build, import and deploy ws-gateway
make smoke             # assert traces reach Tempo
```

Grafana:

```bash
kubectl -n observability port-forward svc/kube-prometheus-stack-grafana 3001:80
# http://localhost:3001 — admin / dougtv
```

Tear down with `make cluster-down`.

## Design documents

- [Architecture spec](docs/superpowers/specs/2026-08-06-dougtv-architecture-reframe-design.md) — topology, contracts, data ownership, observability, phases
- [ADR-0001](docs/adr/0001-architecture-reframe.md) — why 22 services became 7
- [Phase 0 plan](docs/superpowers/plans/2026-08-06-phase-0-foundation.md)

## Conventions

- **Protobuf is the single schema source** for both gRPC and events. Never
  hand-write a contract type; run `buf generate` in `packages/proto`.
- **Every service** initialises telemetry, exposes `/healthz` and
  `/readyz`, and registers a graceful-shutdown sequence.
- **No unbounded queues.** Every buffer declares a capacity and a policy
  for what happens when it fills.
- **One writer per store.** See spec §3.4.
- **Exit criteria are measurements**, not features.
````

- [ ] **Step 2: Write `.env.example`**

```bash
# Copy to .env and adjust. Never commit .env — it is gitignored.

# ---- Shared service configuration ----
ENVIRONMENT=local
SERVICE_VERSION=dev

# ---- OpenTelemetry ----
# Empty means "no exporter": providers still run and traces still
# propagate, output is discarded. Useful for tests and bare local runs.
OTEL_EXPORTER_OTLP_ENDPOINT=
OTEL_TRACES_SAMPLER_ARG=1.0

# ---- ws-gateway ----
PORT=8080
SHUTDOWN_TIMEOUT=30s
READ_TIMEOUT=10s
WRITE_TIMEOUT=10s

# ---- control ----
# Populated in Phase 1 when the modules gain persistence.
# DATABASE_URL=postgres://dougtv:dougtv@localhost:5432/dougtv
# REDIS_URL=redis://localhost:6379

# ---- Local infrastructure (docker-compose.infra.yml) ----
POSTGRES_USER=dougtv
POSTGRES_PASSWORD=dougtv
POSTGRES_DB=dougtv
```

- [ ] **Step 3: Write the ADR**

`docs/adr/0001-architecture-reframe.md`:

```markdown
# ADR-0001: Collapse the 22-service topology to 7

**Date:** 2026-08-06
**Status:** Accepted

## Context

The initial scaffold defined 22 deployable services across three runtimes,
plus 3 frontends, on Docker Swarm. Every service was a hello-world. Ten of
them were byte-identical NestJS applications differing only in name and
port, and two of those were configured to share one Postgres database.

The project's actual goal is a learning vehicle and portfolio piece at
50+ hrs/week, with depth prioritised over breadth. There are no users.

## Decision

Collapse to 7 services, allocating process count by learning-per-hour
rather than domain tidiness. Replace Swarm with k3s. Make protobuf the
single schema source for both sync and async contracts. Treat the load
harness and observability stack as first-class components. Create each
service in the phase that builds it rather than scaffolding all of them
up front.

## Rationale

Because there are no users, operational cost was never the binding
constraint — so "too much ops" was the wrong objection. The real ones:

1. **Zero marginal learning across the CRUD tier.** The tenth NestJS
   service teaches nothing the second did.
2. **Shared-database microservices** gave every cost of the split and none
   of the benefit. Collapsing the tier makes one database correct.
3. **Empty services are portfolio liabilities.** Breadth of unimplemented
   directories reads as generated scaffold; depth in one hot path reads as
   competence.
4. **Nothing could generate load or show what was happening.** Backpressure
   and partial failure — the stated learning targets — are invisible until
   instrumented.

## Consequences

**Positive.** Hard problems are reachable in week one rather than month
three. One database, one deploy, no distributed transactions in the
control tier. Module boundaries stay enforced by lint, so extraction under
real pressure remains cheap. "I collapsed ten services and split back out
when I had a measurement" is a stronger claim than "I built twenty-two."

**Negative.** The repository looks less impressive at a glance. Extracting
a module later costs real work — deliberately, since that cost is what
makes the decision honest.

**Reversal criteria.** Extract a module from `control` when it has a
measurably distinct scaling profile, a compliance boundary (billing is the
likely first), or a team boundary.
```

- [ ] **Step 4: Verify every README command actually works**

Walk the quick start on a clean cluster:

```bash
make cluster-down || true
make cluster-up && make observability && make deploy && make smoke
```

Expected: `PASS: traces from ws-gateway are queryable in Tempo.`

Fix the README rather than the reader's expectations if any command differs.

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "docs: README, .env.example and ADR-0001

Records why 22 services became 7, including the reversal criteria for
extracting a control module back out."
```

---

## Phase 0 Definition of Done

Every box below must be checked before Phase 1 begins.

- [ ] `git ls-files | grep -c '^services/'` returns only `control` and `edge/ws-gateway` paths
- [ ] `make test` passes — Go with `-race`, Node suites green
- [ ] `make lint` passes, including the control module-boundary rule
- [ ] `buf lint` and `buf breaking` pass; `packages/proto/gen` is not stale
- [ ] All three container images build and run as non-root
- [ ] `make cluster-up && make observability && make deploy && make smoke` succeeds from a clean machine
- [ ] A `ws-gateway` trace is visible in Grafana with a parent server span and a child `ping.handle` span
- [ ] The "Phase 0 — Service Health" dashboard renders live data
- [ ] `kubectl rollout restart` produces a `stopped cleanly` log line — pods drain, they are not killed
- [ ] Both GitHub Actions workflows are green on `main`
- [ ] README quick start works verbatim on a clean checkout

---

## Deferred to later phases

Recorded here so nothing is silently dropped:

| Item                                         | Phase | Why not now                                                                              |
| -------------------------------------------- | ----- | ---------------------------------------------------------------------------------------- |
| `edge/ingest`, `media/transcoder`            | 1     | Created from the Task 10 template when the media pipeline is built                       |
| `tools/loadgen`                              | 1     | First traffic profile (`hls`) has nothing to drive until Phase 1                         |
| Postgres/Redis readiness checks in `control` | 1     | No persistence exists yet                                                                |
| Database migration tooling                   | 1     | No schema yet                                                                            |
| NATS JetStream streams and consumers         | 2     | The envelope is defined in Task 4; the spine is Phase 2                                  |
| `realtime/chat`, `ml/moderation`             | 3     | Built with the concurrency work                                                          |
| `analytics/ingest`, ClickHouse               | 4     | Built with the analytics work                                                            |
| Testcontainers integration tests (spec §6)   | 1     | Phase 0 has no Postgres, Redis, NATS or ClickHouse dependency to integrate against       |
| Per-service domain metrics (spec §4.2 table) | 1–4   | Each metric ships with the code path it measures; Phase 0 delivers only the RED baseline |
| Per-service Grafana dashboards               | 1–4   | One ships with each phase                                                                |
| Chaos exercises                              | 1–4   | One closes each phase                                                                    |
