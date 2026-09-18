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
