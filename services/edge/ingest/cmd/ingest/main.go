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

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/douglasedward/dougtv/packages/go/health"
	"github.com/douglasedward/dougtv/packages/go/shutdown"
	"github.com/douglasedward/dougtv/packages/go/telemetry"
	mediav1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/media/v1"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/auth"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/config"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/metrics"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/pipeline"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/rtmp"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/session"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/transcoder"
)

const serviceName = "ingest"

// breakerThreshold and breakerCooldown govern how quickly ingest starts
// refusing publishes outright once control stops answering.
const (
	breakerThreshold = 5
	breakerCooldown  = 10 * time.Second
)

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

	if err := metrics.Init(); err != nil {
		return err
	}

	// 2. control client. grpc.NewClient does not dial eagerly, so an
	//    unreachable control does not stop ingest from starting — it
	//    makes publishes fail closed, which is the correct behaviour.
	cc, err := grpc.NewClient(cfg.ControlAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	)
	if err != nil {
		return fmt.Errorf("dial control: %w", err)
	}
	teardown.Add("control-client", func(context.Context) error { return cc.Close() })

	// Start connecting now rather than on the first publish. The 200ms
	// budget is meant to cover an RPC on an established connection, not a
	// cold dial — measured against a local control, the first call spends
	// the whole budget on setup and the publish is rejected. In a cluster
	// that means the first broadcaster after every rollout is refused.
	// Connect() is non-blocking, so an unreachable control still does not
	// stop ingest from starting; it just fails closed, as it should.
	cc.Connect()

	authClient := auth.New(cc, cfg.ControlTimeout, cfg.SessionTimeout,
		auth.NewBreaker(breakerThreshold, breakerCooldown))

	// 2b. transcoder client. Same lazy-dial trap as control: without
	//     Connect() the first frame of the first broadcast after a
	//     rollout pays connection setup, and a media stream that is
	//     slow to establish looks like a transcoder fault.
	tcc, err := grpc.NewClient(cfg.TranscoderAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	)
	if err != nil {
		return fmt.Errorf("dial transcoder: %w", err)
	}
	teardown.Add("transcoder-client", func(context.Context) error { return tcc.Close() })
	tcc.Connect()

	mediaClient := mediav1.NewMediaServiceClient(tcc)

	// 3. Health registry. Readiness deliberately has no control check:
	//    ingest can serve a live stream without control, and failing
	//    readiness on a control blip would pull every ingest pod out of
	//    rotation at once.
	reg := health.New()

	// 4. RTMP server, registered before HTTP so it drains after it.
	rtmpSrv := rtmp.NewServer(rtmp.Options{
		Addr: fmt.Sprintf(":%d", cfg.RTMPPort),
		Auth: authClient,
		NewSink: func(s *session.Session) pipeline.Sink {
			return transcoder.NewSink(transcoder.Options{
				Client: mediaClient,
				Open: &mediav1.StreamOpen{
					SessionId:   s.ID,
					ChannelId:   s.ChannelID,
					ChannelSlug: s.ChannelSlug,
					IngestNode:  cfg.IngestNode,
				},
				ConnectTimeout: cfg.TranscoderConnectTimeout,
				RetryWindow:    cfg.TranscoderRetryWindow,
				Log:            slog.Default(),
			})
		},
		BufferFrames:       cfg.PipelineBufferFrames,
		IngestNode:         cfg.IngestNode,
		IdleTimeout:        cfg.IdleTimeout,
		PublishReadTimeout: cfg.PublishReadTimeout,
		Logger:             slog.Default(),
	})
	if err := rtmpSrv.Listen(); err != nil {
		return fmt.Errorf("listen rtmp: %w", err)
	}
	teardown.Add("rtmp-server", func(ctx context.Context) error {
		return rtmpSrv.Shutdown(ctx)
	})

	// 5. HTTP server, registered last so it drains first.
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

	errCh := make(chan error, 2) // buffered: neither goroutine may block on exit
	go func() {
		slog.Info("listening", "addr", srv.Addr, "protocol", "http", "service", serviceName)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		slog.Info("listening", "addr", rtmpSrv.Addr(), "protocol", "rtmp", "service", serviceName)
		if err := rtmpSrv.Serve(); err != nil {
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

	// Fail readiness before closing the listeners, then wait. Kubernetes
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
