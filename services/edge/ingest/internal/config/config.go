// Package config parses ingest configuration from the environment.
// It performs no I/O so it is fully testable.
package config

import (
	"fmt"
	"os"
	"time"

	"github.com/douglasedward/dougtv/packages/go/envcfg"
)

// Config holds ingest's runtime settings.
type Config struct {
	// HTTPPort serves health and metrics only. RTMP has its own listener.
	HTTPPort int
	RTMPPort int

	// ShutdownTimeout bounds the whole drain sequence. Keep it below the
	// pod's terminationGracePeriodSeconds.
	ShutdownTimeout time.Duration

	// DrainDelay is time spent still serving after readiness starts
	// failing, so Kubernetes drops this pod from Service endpoints before
	// the listeners close. Spent inside ShutdownTimeout, not on top of it.
	DrainDelay time.Duration

	ReadTimeout  time.Duration
	WriteTimeout time.Duration

	// ControlAddr is control's gRPC endpoint, host:port.
	ControlAddr string

	// ControlTimeout budgets stream-key validation. Spec §3.5: 200ms,
	// fail closed.
	ControlTimeout time.Duration

	// SessionTimeout budgets StartSession/EndSession. Longer than
	// ControlTimeout because these fail open — losing a session row is a
	// bookkeeping problem, and killing a live broadcast over bookkeeping
	// is the wrong trade.
	SessionTimeout time.Duration

	// TranscoderAddr is the media RPC endpoint, host:port.
	TranscoderAddr string

	// TranscoderConnectTimeout budgets establishing the media stream.
	TranscoderConnectTimeout time.Duration

	// TranscoderRetryWindow bounds the single reconnection attempt
	// after a stream break. Spec §3.4: one retry, then the RTMP
	// session is terminated.
	TranscoderRetryWindow time.Duration

	// IdleTimeout closes a connection that authenticated but never
	// published. PublishReadTimeout closes a publisher that stopped
	// sending. Without both, a half-open TCP connection holds a session
	// open indefinitely.
	IdleTimeout        time.Duration
	PublishReadTimeout time.Duration

	// PipelineBufferFrames is the capacity of the bounded channel between
	// the RTMP read loop and the downstream sink. Required by the
	// no-unbounded-queues rule; the drop policy lives in internal/pipeline.
	PipelineBufferFrames int

	// IngestNode identifies this pod in session rows.
	IngestNode string
}

// Load reads configuration from the environment, applying defaults and
// validating every value.
func Load() (Config, error) {
	httpPort, err := envcfg.IntOr("PORT", 8080)
	if err != nil {
		return Config{}, err
	}
	if httpPort < 1 || httpPort > 65535 {
		return Config{}, fmt.Errorf("config: PORT must be in [1,65535], got %d", httpPort)
	}

	rtmpPort, err := envcfg.IntOr("RTMP_PORT", 1935)
	if err != nil {
		return Config{}, err
	}
	if rtmpPort < 1 || rtmpPort > 65535 {
		return Config{}, fmt.Errorf("config: RTMP_PORT must be in [1,65535], got %d", rtmpPort)
	}
	if rtmpPort == httpPort {
		return Config{}, fmt.Errorf("config: PORT and RTMP_PORT must differ, both are %d", httpPort)
	}

	shutdownTimeout, err := envcfg.DurationOr("SHUTDOWN_TIMEOUT", 30*time.Second)
	if err != nil {
		return Config{}, err
	}
	drainDelay, err := envcfg.DurationOr("DRAIN_DELAY", 5*time.Second)
	if err != nil {
		return Config{}, err
	}
	if drainDelay < 0 {
		return Config{}, fmt.Errorf("config: DRAIN_DELAY must not be negative, got %s", drainDelay)
	}
	if drainDelay >= shutdownTimeout {
		return Config{}, fmt.Errorf(
			"config: DRAIN_DELAY (%s) must be below SHUTDOWN_TIMEOUT (%s), or the listeners never close before the deadline",
			drainDelay, shutdownTimeout)
	}

	readTimeout, err := envcfg.DurationOr("READ_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}
	writeTimeout, err := envcfg.DurationOr("WRITE_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}

	controlTimeout, err := envcfg.DurationOr("CONTROL_TIMEOUT", 200*time.Millisecond)
	if err != nil {
		return Config{}, err
	}
	if controlTimeout <= 0 {
		return Config{}, fmt.Errorf(
			"config: CONTROL_TIMEOUT must be positive, got %s — an unbounded synchronous dependency is not permitted",
			controlTimeout)
	}

	sessionTimeout, err := envcfg.DurationOr("CONTROL_SESSION_TIMEOUT", 500*time.Millisecond)
	if err != nil {
		return Config{}, err
	}
	if sessionTimeout <= 0 {
		return Config{}, fmt.Errorf("config: CONTROL_SESSION_TIMEOUT must be positive, got %s", sessionTimeout)
	}

	idleTimeout, err := envcfg.DurationOr("RTMP_IDLE_TIMEOUT", 30*time.Second)
	if err != nil {
		return Config{}, err
	}
	publishReadTimeout, err := envcfg.DurationOr("RTMP_READ_TIMEOUT", 15*time.Second)
	if err != nil {
		return Config{}, err
	}

	bufferFrames, err := envcfg.IntOr("PIPELINE_BUFFER_FRAMES", 256)
	if err != nil {
		return Config{}, err
	}
	if bufferFrames <= 0 {
		return Config{}, fmt.Errorf(
			"config: PIPELINE_BUFFER_FRAMES must be positive, got %d — every buffer declares a capacity",
			bufferFrames)
	}

	transcoderConnect, err := envcfg.DurationOr("TRANSCODER_CONNECT_TIMEOUT", 2*time.Second)
	if err != nil {
		return Config{}, err
	}
	transcoderRetry, err := envcfg.DurationOr("TRANSCODER_RETRY_WINDOW", 2*time.Second)
	if err != nil {
		return Config{}, err
	}
	if transcoderConnect <= 0 || transcoderRetry <= 0 {
		return Config{}, fmt.Errorf(
			"config: TRANSCODER_CONNECT_TIMEOUT and TRANSCODER_RETRY_WINDOW must be positive, got %s and %s — every synchronous dependency declares a bound",
			transcoderConnect, transcoderRetry)
	}

	node := envcfg.StringOr("INGEST_NODE", "")
	if node == "" {
		host, err := os.Hostname()
		if err != nil {
			return Config{}, fmt.Errorf("config: INGEST_NODE unset and hostname unavailable: %w", err)
		}
		node = host
	}

	return Config{
		HTTPPort:                 httpPort,
		RTMPPort:                 rtmpPort,
		ShutdownTimeout:          shutdownTimeout,
		DrainDelay:               drainDelay,
		ReadTimeout:              readTimeout,
		WriteTimeout:             writeTimeout,
		ControlAddr:              envcfg.StringOr("CONTROL_GRPC_ADDR", "localhost:50051"),
		ControlTimeout:           controlTimeout,
		SessionTimeout:           sessionTimeout,
		TranscoderAddr:           envcfg.StringOr("TRANSCODER_GRPC_ADDR", "localhost:50052"),
		TranscoderConnectTimeout: transcoderConnect,
		TranscoderRetryWindow:    transcoderRetry,
		IdleTimeout:              idleTimeout,
		PublishReadTimeout:       publishReadTimeout,
		PipelineBufferFrames:     bufferFrames,
		IngestNode:               node,
	}, nil
}
