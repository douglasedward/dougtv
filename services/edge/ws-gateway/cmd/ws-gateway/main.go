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
	"time"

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

	// The drain delay is spent inside the shutdown budget, so
	// SHUTDOWN_TIMEOUT remains the single number that has to stay below
	// the pod's terminationGracePeriodSeconds.
	teardown := shutdown.New(cfg.ShutdownTimeout - cfg.DrainDelay)

	// 1. Telemetry first — everything after this is observable.
	telemetryShutdown, err := telemetry.Init(ctx, telemetry.FromEnv(serviceName))
	if err != nil {
		return err
	}
	// Non-critical: an unreachable collector must not make a process that
	// drained every connection correctly exit non-zero.
	teardown.AddNonCritical("telemetry", telemetryShutdown)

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
		// .String() because slog renders a bare Duration as nanoseconds,
		// which is unreadable in Loki.
		slog.Info("shutdown signal received, draining",
			"timeout", cfg.ShutdownTimeout.String(),
			"drain_delay", cfg.DrainDelay.String())
	}

	// Fail readiness before closing the listener, then wait. Kubernetes
	// only removes a pod from Service endpoints once a readiness probe
	// fails, and that removal takes time to reach every kube-proxy. Close
	// the listener first and requests keep arriving at a dead socket.
	// The process does this itself rather than relying on a preStop hook,
	// because distroless has no shell to sleep with and an httpGet hook
	// returns immediately.
	reg.BeginDraining()
	slog.Info("readiness failing, waiting for endpoint removal to propagate",
		"drain_delay", cfg.DrainDelay.String())

	timer := time.NewTimer(cfg.DrainDelay)
	defer timer.Stop()
	<-timer.C

	return teardown.Execute(context.Background())
}
