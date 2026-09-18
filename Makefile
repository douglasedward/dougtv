.PHONY: help lint test test-int build fmt cluster-up cluster-down observability deploy smoke clean \
	run-ingest run-control run-transcoder infra-up infra-down migrate seed \
	deploy-control deploy-ingest deploy-transcoder stream-test

CLUSTER := dougtv
REGISTRY := k3d-dougtv-registry:5000
LOCAL_DB := postgres://dougtv:dougtv@localhost:5432/dougtv
# node_modules ships a vendored Go package with no go.mod, so it is absorbed
# into this module and would otherwise be built, vetted and tested.
GO_PKGS := $(shell go list ./... | grep -v /node_modules/)

help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-18s\033[0m %s\n", $$1, $$2}'

fmt: ## Format everything
	pnpm format
	go fmt $(GO_PKGS)

lint: ## Lint everything
	pnpm lint
	go vet $(GO_PKGS)

test: ## Run all tests
	go test $(GO_PKGS) -race -count=1
	pnpm test

build: ## Build all workspace packages
	pnpm build
	go build $(GO_PKGS)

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
	# The tag never changes, so `apply` alone is a no-op and the pods keep
	# running the previously imported image. Force them to re-create.
	kubectl -n dougtv rollout restart deploy/ws-gateway
	kubectl -n dougtv rollout status deploy/ws-gateway --timeout=90s

smoke: ## Assert the service is healthy and its traces reach Tempo
	./infra/observability/smoke-trace.sh

test-int: ## Integration tests against real infrastructure (needs Docker)
	pnpm --filter @dougtv/control test:int
	go test -tags integration $(GO_PKGS) -count=1

infra-up: ## Start local Postgres/Redis/NATS for native development
	docker compose -f infra/compose/docker-compose.infra.yml \
	               -f infra/compose/docker-compose.dev.yml up -d

infra-down: ## Stop local infrastructure
	docker compose -f infra/compose/docker-compose.infra.yml \
	               -f infra/compose/docker-compose.dev.yml down

migrate: ## Apply migrations to local Postgres
	DATABASE_URL=$(LOCAL_DB) pnpm --filter @dougtv/control db:migrate

seed: ## Create a channel and print its stream key
	DATABASE_URL=$(LOCAL_DB) pnpm --filter @dougtv/control db:seed

run-control: ## Run control natively against local Postgres
	DATABASE_URL=$(LOCAL_DB) pnpm --filter @dougtv/control start

run-ingest: ## Run ingest natively against local control
	CONTROL_GRPC_ADDR=localhost:50051 go run ./services/edge/ingest/cmd/ingest

run-transcoder: ## Run transcoder natively against local MinIO
	# PORT=8081: ingest's own health port defaults to 8080 too, and the
	# two are meant to run side by side natively (spec §8.3's loop).
	PORT=8081 \
	MINIO_ENDPOINT=localhost:9000 \
	MINIO_ACCESS_KEY=dougtv \
	MINIO_SECRET_KEY=dougtv-secret \
	MINIO_BUCKET=dougtv-hls \
	MINIO_PUBLIC_BASE_URL=http://localhost:9000 \
	WORK_DIR=$${TMPDIR:-/tmp}/dougtv-transcode \
	go run ./services/media/transcoder/cmd/transcoder

deploy-control: ## Build, import and deploy control
	docker build -f services/control/Dockerfile -t $(REGISTRY)/control:dev .
	k3d image import $(REGISTRY)/control:dev -c $(CLUSTER)
	kubectl apply -k infra/k8s/base
	kubectl -n dougtv rollout status deploy/postgres --timeout=120s
	kubectl -n dougtv rollout status deploy/minio --timeout=120s
	# A completed Job is immutable, so `apply` over it fails rather than
	# re-running. Delete and recreate — the same reason control-migrate is.
	kubectl -n dougtv delete job minio-init --ignore-not-found
	kubectl apply -f infra/k8s/base/minio.yaml
	kubectl -n dougtv wait --for=condition=complete job/minio-init --timeout=120s
	# A completed Job is immutable, so `apply` over it fails rather than
	# re-running the migration. Delete and recreate.
	kubectl -n dougtv delete job control-migrate --ignore-not-found
	kubectl apply -f infra/k8s/jobs/control-migrate.yaml
	kubectl -n dougtv wait --for=condition=complete job/control-migrate --timeout=120s
	kubectl apply -k infra/k8s/services/control
	kubectl -n dougtv rollout restart deploy/control
	kubectl -n dougtv rollout status deploy/control --timeout=120s

deploy-ingest: ## Build, import and deploy ingest
	docker build -f services/edge/ingest/Dockerfile -t $(REGISTRY)/ingest:dev .
	k3d image import $(REGISTRY)/ingest:dev -c $(CLUSTER)
	kubectl apply -k infra/k8s/services/ingest
	# The tag never changes, so `apply` alone is a no-op and the pods keep
	# running the previously imported image. Force them to re-create.
	kubectl -n dougtv rollout restart deploy/ingest
	kubectl -n dougtv rollout status deploy/ingest --timeout=120s

deploy-transcoder: ## Build, import and deploy transcoder
	docker build -f services/media/transcoder/Dockerfile -t $(REGISTRY)/transcoder:dev .
	k3d image import $(REGISTRY)/transcoder:dev -c $(CLUSTER)
	kubectl apply -k infra/k8s/services/transcoder
	# The tag never changes, so `apply` alone is a no-op and the pods keep
	# running the previously imported image. Force them to re-create.
	kubectl -n dougtv rollout restart deploy/transcoder
	kubectl -n dougtv rollout status deploy/transcoder --timeout=120s

stream-test: ## Publish with ffmpeg and assert the session was recorded
	./scripts/stream-test.sh

clean: ## Remove build artifacts
	rm -rf node_modules **/node_modules dist **/dist .turbo **/.turbo .next **/.next
