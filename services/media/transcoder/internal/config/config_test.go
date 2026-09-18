package config_test

import (
	"testing"
	"time"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/config"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("MINIO_ACCESS_KEY", "k")
	t.Setenv("MINIO_SECRET_KEY", "s")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.HTTPPort != 8080 {
		t.Errorf("HTTPPort = %d, want 8080", cfg.HTTPPort)
	}
	if cfg.GRPCPort != 50052 {
		t.Errorf("GRPCPort = %d, want 50052 — 50051 is control's", cfg.GRPCPort)
	}
	if cfg.SegmentDuration != 2*time.Second {
		t.Errorf("SegmentDuration = %s, want 2s", cfg.SegmentDuration)
	}
	if cfg.HLSListSize != 3 {
		t.Errorf("HLSListSize = %d, want 3", cfg.HLSListSize)
	}
	if cfg.StallTimeout != 6*time.Second {
		t.Errorf("StallTimeout = %s, want 6s (three segment durations)", cfg.StallTimeout)
	}
}

func TestMinIOCredentialsAreRequired(t *testing.T) {
	// transcoder is the only writer to MinIO. Booting without
	// credentials and discovering it on the first segment turns a
	// configuration error into a mid-broadcast one.
	t.Setenv("MINIO_ACCESS_KEY", "")
	t.Setenv("MINIO_SECRET_KEY", "s")

	if _, err := config.Load(); err == nil {
		t.Fatal("Load() accepted an empty MINIO_ACCESS_KEY")
	}
}

func TestStallTimeoutMustExceedSegmentDuration(t *testing.T) {
	t.Setenv("MINIO_ACCESS_KEY", "k")
	t.Setenv("MINIO_SECRET_KEY", "s")
	t.Setenv("SEGMENT_DURATION", "4s")
	t.Setenv("ENCODER_STALL_TIMEOUT", "3s")

	// A watchdog that fires faster than a segment can be produced
	// restarts a perfectly healthy encoder, forever.
	if _, err := config.Load(); err == nil {
		t.Fatal("Load() accepted a stall timeout below the segment duration")
	}
}

func TestDrainDelayMustBeBelowShutdownTimeout(t *testing.T) {
	t.Setenv("MINIO_ACCESS_KEY", "k")
	t.Setenv("MINIO_SECRET_KEY", "s")
	t.Setenv("DRAIN_DELAY", "30s")
	t.Setenv("SHUTDOWN_TIMEOUT", "10s")

	if _, err := config.Load(); err == nil {
		t.Fatal("Load() accepted DRAIN_DELAY >= SHUTDOWN_TIMEOUT")
	}
}

func TestPortsMustDiffer(t *testing.T) {
	t.Setenv("MINIO_ACCESS_KEY", "k")
	t.Setenv("MINIO_SECRET_KEY", "s")
	t.Setenv("PORT", "9090")
	t.Setenv("GRPC_PORT", "9090")

	if _, err := config.Load(); err == nil {
		t.Fatal("Load() accepted PORT == GRPC_PORT")
	}
}
