package config

import (
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	got, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	want := Config{
		Port:            8080,
		ShutdownTimeout: 30 * time.Second,
		DrainDelay:      5 * time.Second,
		ReadTimeout:     10 * time.Second,
		WriteTimeout:    10 * time.Second,
	}
	if got != want {
		t.Errorf("Load() = %+v, want %+v", got, want)
	}
}

func TestLoadFromEnv(t *testing.T) {
	t.Setenv("PORT", "9090")
	t.Setenv("SHUTDOWN_TIMEOUT", "45s")

	got, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got.Port != 9090 {
		t.Errorf("Port = %d, want 9090", got.Port)
	}
	if got.ShutdownTimeout != 45*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 45s", got.ShutdownTimeout)
	}
}

func TestLoadRejectsBadPort(t *testing.T) {
	for _, v := range []string{"not-a-number", "0", "70000", "-1"} {
		t.Run(v, func(t *testing.T) {
			t.Setenv("PORT", v)
			if _, err := Load(); err == nil {
				t.Errorf("Load() accepted PORT=%q, want an error", v)
			}
		})
	}
}

func TestLoadRejectsBadDuration(t *testing.T) {
	t.Setenv("SHUTDOWN_TIMEOUT", "forever")
	if _, err := Load(); err == nil {
		t.Error("Load() accepted an unparseable SHUTDOWN_TIMEOUT, want an error")
	}
}

func TestDrainDelayDefaultsToFiveSeconds(t *testing.T) {
	got, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got.DrainDelay != 5*time.Second {
		t.Errorf("DrainDelay = %v, want 5s", got.DrainDelay)
	}
}

func TestDrainDelayFromEnv(t *testing.T) {
	t.Setenv("DRAIN_DELAY", "2s")

	got, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got.DrainDelay != 2*time.Second {
		t.Errorf("DrainDelay = %v, want 2s", got.DrainDelay)
	}
}

func TestLoadRejectsDrainDelayNotBelowShutdownTimeout(t *testing.T) {
	// The drain delay is spent inside the shutdown budget. If it equals or
	// exceeds it, the listener never actually closes before the deadline.
	t.Setenv("SHUTDOWN_TIMEOUT", "5s")
	t.Setenv("DRAIN_DELAY", "5s")

	if _, err := Load(); err == nil {
		t.Fatal("Load() error = nil, want an error")
	}
}
