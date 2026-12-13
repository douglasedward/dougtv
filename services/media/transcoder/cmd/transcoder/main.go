// Command transcoder receives one publisher's frames over gRPC, runs
// them through an ffmpeg ladder, and publishes HLS to the S3 origin.
//
// The ordering in run() is load-bearing and matches ingest: telemetry
// first so later failures are traced, listeners registered last so they
// drain first.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"

	"github.com/douglasedward/dougtv/packages/go/health"
	"github.com/douglasedward/dougtv/packages/go/shutdown"
	"github.com/douglasedward/dougtv/packages/go/telemetry"
	mediav1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/media/v1"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/config"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/encoder"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/metrics"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/server"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/session"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/store"
)

const serviceName = "transcoder"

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

	teardown := shutdown.New(cfg.ShutdownTimeout - cfg.DrainDelay)

	// 1. Telemetry first — everything after this is observable.
	telemetryShutdown, err := telemetry.Init(ctx, telemetry.FromEnv(serviceName))
	if err != nil {
		return err
	}
	// Non-critical: a service that flushed every segment correctly must
	// not exit non-zero because its traces had nowhere to go.
	teardown.AddNonCritical("telemetry", telemetryShutdown)

	if err := metrics.Init(); err != nil {
		return err
	}

	// 2. The work directory must exist and be writable before any
	//    session tries to create a subdirectory in it. With
	//    readOnlyRootFilesystem this is an emptyDir mount.
	if err := os.MkdirAll(cfg.WorkDir, 0o755); err != nil {
		return fmt.Errorf("work dir %q: %w", cfg.WorkDir, err)
	}

	// 3. Health registry. Readiness deliberately does not check the S3 origin:
	//    a blip there must not pull every transcoder pod out of
	//    rotation while it is mid-encode. Upload failures surface as
	//    metrics and as a failed session, not as unreadiness.
	reg := health.New()

	// 4. gRPC server, registered before HTTP so it drains after it.
	grpcSrv := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()))

	// 4a. Object store. New() does not contact the S3 origin, so an
	//     unreachable bucket does not stop the service from starting —
	//     it makes uploads fail and sessions end, which is visible.
	uploader, err := store.New(store.Config{
		Endpoint:  cfg.S3Endpoint,
		AccessKey: cfg.S3AccessKey,
		SecretKey: cfg.S3SecretKey,
		Bucket:    cfg.S3Bucket,
		UseSSL:    cfg.S3UseSSL,
		Timeout:   cfg.UploadTimeout,
	})
	if err != nil {
		return err
	}

	mediaSrv := server.New(server.Options{
		NewStream: func(open *mediav1.StreamOpen) (server.Stream, error) {
			s, err := session.New(session.Options{
				ID:              open.GetSessionId(),
				ChannelSlug:     open.GetChannelSlug(),
				WorkRoot:        cfg.WorkDir,
				FFmpegBin:       cfg.FFmpegBin,
				Ladder:          encoder.DefaultLadder(),
				SegmentDuration: cfg.SegmentDuration,
				ListSize:        cfg.HLSListSize,
				StallTimeout:    cfg.StallTimeout,
				RestartBackoff:  cfg.RestartBackoff,
				MaxRestarts:     cfg.MaxRestarts,
				Uploader:        uploader,
				PollInterval:    cfg.UploadPollInterval,
				Bucket:          cfg.S3Bucket,
				PublicBaseURL:   cfg.PublicBaseURL,
				Log:             slog.Default(),
			})
			if err != nil {
				return nil, err
			}
			return s, nil
		},
		Log: slog.Default(),
	})
	mediav1.RegisterMediaServiceServer(grpcSrv, mediaSrv)

	grpcLn, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.GRPCPort))
	if err != nil {
		return fmt.Errorf("listen grpc: %w", err)
	}
	teardown.Add("grpc-server", func(ctx context.Context) error {
		// GracefulStop waits for in-flight streams, which for this
		// service means live broadcasts. Bound it: the deadline is
		// what turns "wait for everyone" into "wait until the pod's
		// grace period is nearly up, then cut".
		done := make(chan struct{})
		go func() {
			grpcSrv.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			grpcSrv.Stop()
			return ctx.Err()
		}
	})

	// 5. HTTP server, registered last so it drains first.
	mux := http.NewServeMux()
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

	errCh := make(chan error, 2) // buffered: neither goroutine may block on exit
	go func() {
		slog.Info("listening", "addr", srv.Addr, "protocol", "http", "service", serviceName)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		slog.Info("listening", "addr", grpcLn.Addr().String(), "protocol", "grpc", "service", serviceName)
		if err := grpcSrv.Serve(grpcLn); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		slog.Info("shutdown signal received, draining",
			"timeout", cfg.ShutdownTimeout.String(),
			"drain_delay", cfg.DrainDelay.String())
	}

	reg.BeginDraining()
	slog.Info("readiness failing, waiting for endpoint removal to propagate",
		"drain_delay", cfg.DrainDelay.String())

	timer := time.NewTimer(cfg.DrainDelay)
	defer timer.Stop()
	<-timer.C

	return teardown.Execute(context.Background())
}
