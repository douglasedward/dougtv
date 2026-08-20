// Command ingest accepts RTMP publishers, authenticates them against
// control, and forwards decoded frames downstream.
//
// The ordering in run() is load-bearing and matches ws-gateway: telemetry
// is initialised first so later failures are traced, and torn down last so
// final spans still export.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/douglasedward/dougtv/packages/go/health"
	"github.com/douglasedward/dougtv/packages/go/shutdown"
	"github.com/douglasedward/dougtv/packages/go/telemetry"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/config"
)

const serviceName = "ingest"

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
	// drained every publisher correctly exit non-zero.
	teardown.AddNonCritical("telemetry", telemetryShutdown)

	// 2. Health registry. Readiness deliberately gains no control check:
	//    ingest can serve a live stream without control, and failing
	//    readiness on a control blip would pull every ingest pod out of
	//    rotation at once.
	reg := health.New()

	// 3. HTTP server, registered last so it drains first. The RTMP
	//    listener joins the sequence in Task 18.
	mux := http.NewServeMux()
	// Health endpoints are deliberately not traced: probe traffic would
	// dominate the trace volume and tell us nothing.
	mux.Handle("GET /healthz", health.LivenessHandler())
	mux.Handle("GET /readyz", reg.ReadinessHandler())

	srv := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.HTTPPort),
		Handler:      mux,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}
	teardown.Add("http-server", func(ctx context.Context) error {
		return srv.Shutdown(ctx)
	})

	errCh := make(chan error, 1) // buffered: the goroutine must never block on exit
	go func() {
		slog.Info("listening", "addr", srv.Addr, "protocol", "http", "service", serviceName)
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
	// fails, and that removal takes time to reach every kube-proxy.
	reg.BeginDraining()
	slog.Info("readiness failing, waiting for endpoint removal to propagate",
		"drain_delay", cfg.DrainDelay.String())

	timer := time.NewTimer(cfg.DrainDelay)
	defer timer.Stop()
	<-timer.C

	return teardown.Execute(context.Background())
}
