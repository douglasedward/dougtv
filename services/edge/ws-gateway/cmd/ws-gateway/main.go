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
		// .String() because slog renders a bare Duration as nanoseconds,
		// which is unreadable in Loki.
		slog.Info("shutdown signal received, draining", "timeout", cfg.ShutdownTimeout.String())
	}

	return teardown.Execute(context.Background())
}
