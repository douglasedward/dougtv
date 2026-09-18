// Package config parses transcoder configuration from the environment.
// It performs no I/O so it is fully testable.
package config

import (
	"fmt"
	"time"

	"github.com/douglasedward/dougtv/packages/go/envcfg"
)

// Config holds transcoder's runtime settings.
type Config struct {
	// HTTPPort serves health only. Media arrives over gRPC.
	HTTPPort int
	GRPCPort int

	ShutdownTimeout time.Duration
	DrainDelay      time.Duration
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration

	// FFmpegBin is looked up on PATH unless it is an absolute path.
	FFmpegBin string

	// WorkDir holds one temp directory per session. It must be
	// writable, which with readOnlyRootFilesystem means an emptyDir.
	WorkDir string

	SegmentDuration time.Duration

	// HLSListSize is how many segments a media playlist advertises.
	// Three two-second segments is what puts glass-to-glass in the
	// 6-10s range the spec budgeted for.
	HLSListSize int

	// StallTimeout is how long the supervisor waits for a new segment
	// before concluding ffmpeg has wedged. ffmpeg's dangerous failure
	// is not crashing — it is holding the pipe open and producing
	// nothing — so the watchdog measures output, never liveness.
	StallTimeout time.Duration

	// MaxRestarts bounds the restart budget for one session. Beyond it
	// the session ends rather than flapping.
	MaxRestarts    int
	RestartBackoff time.Duration

	// UploadPollInterval is how often the publisher scans for new
	// output. Its cost lands directly in the latency breakdown, which
	// is why it is configuration rather than a constant.
	UploadPollInterval time.Duration
	UploadTimeout      time.Duration

	MinIOEndpoint  string
	MinIOAccessKey string
	MinIOSecretKey string
	MinIOBucket    string
	MinIOUseSSL    bool

	// PublicBaseURL is what the player is told to fetch from. It
	// differs from MinIOEndpoint in the cluster, where the service DNS
	// name does not resolve from a laptop.
	PublicBaseURL string
}

// Load reads configuration from the environment, applying defaults and
// validating every value.
func Load() (Config, error) {
	httpPort, err := envcfg.IntOr("PORT", 8080)
	if err != nil {
		return Config{}, err
	}
	grpcPort, err := envcfg.IntOr("GRPC_PORT", 50052)
	if err != nil {
		return Config{}, err
	}
	for name, p := range map[string]int{"PORT": httpPort, "GRPC_PORT": grpcPort} {
		if p < 1 || p > 65535 {
			return Config{}, fmt.Errorf("config: %s must be in [1,65535], got %d", name, p)
		}
	}
	if httpPort == grpcPort {
		return Config{}, fmt.Errorf("config: PORT and GRPC_PORT must differ, both are %d", httpPort)
	}

	shutdownTimeout, err := envcfg.DurationOr("SHUTDOWN_TIMEOUT", 60*time.Second)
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

	segmentDuration, err := envcfg.DurationOr("SEGMENT_DURATION", 2*time.Second)
	if err != nil {
		return Config{}, err
	}
	if segmentDuration <= 0 {
		return Config{}, fmt.Errorf("config: SEGMENT_DURATION must be positive, got %s", segmentDuration)
	}

	listSize, err := envcfg.IntOr("HLS_LIST_SIZE", 3)
	if err != nil {
		return Config{}, err
	}
	if listSize < 1 {
		return Config{}, fmt.Errorf("config: HLS_LIST_SIZE must be at least 1, got %d", listSize)
	}

	stallTimeout, err := envcfg.DurationOr("ENCODER_STALL_TIMEOUT", 3*segmentDuration)
	if err != nil {
		return Config{}, err
	}
	if stallTimeout <= segmentDuration {
		return Config{}, fmt.Errorf(
			"config: ENCODER_STALL_TIMEOUT (%s) must exceed SEGMENT_DURATION (%s), or the watchdog restarts a healthy encoder",
			stallTimeout, segmentDuration)
	}

	maxRestarts, err := envcfg.IntOr("ENCODER_MAX_RESTARTS", 3)
	if err != nil {
		return Config{}, err
	}
	if maxRestarts < 0 {
		return Config{}, fmt.Errorf("config: ENCODER_MAX_RESTARTS must not be negative, got %d", maxRestarts)
	}
	restartBackoff, err := envcfg.DurationOr("ENCODER_RESTART_BACKOFF", 2*time.Second)
	if err != nil {
		return Config{}, err
	}

	pollInterval, err := envcfg.DurationOr("UPLOAD_POLL_INTERVAL", 200*time.Millisecond)
	if err != nil {
		return Config{}, err
	}
	if pollInterval <= 0 {
		return Config{}, fmt.Errorf("config: UPLOAD_POLL_INTERVAL must be positive, got %s", pollInterval)
	}
	uploadTimeout, err := envcfg.DurationOr("UPLOAD_TIMEOUT", 5*time.Second)
	if err != nil {
		return Config{}, err
	}

	accessKey := envcfg.StringOr("MINIO_ACCESS_KEY", "")
	secretKey := envcfg.StringOr("MINIO_SECRET_KEY", "")
	if accessKey == "" || secretKey == "" {
		return Config{}, fmt.Errorf("config: MINIO_ACCESS_KEY and MINIO_SECRET_KEY are required — transcoder is the only writer to the bucket")
	}

	endpoint := envcfg.StringOr("MINIO_ENDPOINT", "localhost:9000")

	return Config{
		HTTPPort:           httpPort,
		GRPCPort:           grpcPort,
		ShutdownTimeout:    shutdownTimeout,
		DrainDelay:         drainDelay,
		ReadTimeout:        readTimeout,
		WriteTimeout:       writeTimeout,
		FFmpegBin:          envcfg.StringOr("FFMPEG_BIN", "ffmpeg"),
		WorkDir:            envcfg.StringOr("WORK_DIR", "/tmp/transcode"),
		SegmentDuration:    segmentDuration,
		HLSListSize:        listSize,
		StallTimeout:       stallTimeout,
		MaxRestarts:        maxRestarts,
		RestartBackoff:     restartBackoff,
		UploadPollInterval: pollInterval,
		UploadTimeout:      uploadTimeout,
		MinIOEndpoint:      endpoint,
		MinIOAccessKey:     accessKey,
		MinIOSecretKey:     secretKey,
		MinIOBucket:        envcfg.StringOr("MINIO_BUCKET", "dougtv-hls"),
		MinIOUseSSL:        envcfg.StringOr("MINIO_USE_SSL", "false") == "true",
		PublicBaseURL:      envcfg.StringOr("MINIO_PUBLIC_BASE_URL", "http://"+endpoint),
	}, nil
}
