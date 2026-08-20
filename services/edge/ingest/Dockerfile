# syntax=docker/dockerfile:1
FROM golang:1.26-alpine AS builder
WORKDIR /src

# Dependency layer — cached until go.mod/go.sum change.
COPY go.mod go.sum ./
RUN go mod download

# Source layers, narrowest first. Unlike ws-gateway, ingest imports the
# generated protobuf package, so it has to travel into the build.
COPY packages/go ./packages/go
COPY packages/proto/gen/go ./packages/proto/gen/go
COPY services/edge/ingest ./services/edge/ingest

ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags="-s -w" \
      -o /out/ingest \
      ./services/edge/ingest/cmd/ingest

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/ingest /ingest
# Numeric, not `nonroot:nonroot`: with runAsNonRoot the kubelet must
# verify the user is non-root before starting the container, and it
# cannot resolve names from the image's /etc/passwd. 65532 is
# distroless's nonroot uid/gid.
USER 65532:65532
EXPOSE 8080 1935
ENTRYPOINT ["/ingest"]
