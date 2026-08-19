// Package config parses ws-gateway configuration from the environment.
// It performs no I/O so it is fully testable.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config holds ws-gateway's runtime settings.
type Config struct {
	Port int

	// ShutdownTimeout bounds the drain sequence. Keep it below the pod's
	// terminationGracePeriodSeconds.
	ShutdownTimeout time.Duration

	// DrainDelay is how long the process keeps serving after readiness
	// starts failing, giving Kubernetes time to remove it from Service
	// endpoints before the listener closes. Spent inside ShutdownTimeout.
	DrainDelay time.Duration

	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

// Load reads configuration from the environment, applying defaults and
// validating every value.
func Load() (Config, error) {
	port, err := intOr("PORT", 8080)
	if err != nil {
		return Config{}, err
	}
	if port < 1 || port > 65535 {
		return Config{}, fmt.Errorf("config: PORT must be in [1,65535], got %d", port)
	}

	shutdownTimeout, err := durationOr("SHUTDOWN_TIMEOUT", 30*time.Second)
	if err != nil {
		return Config{}, err
	}
	readTimeout, err := durationOr("READ_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}
	writeTimeout, err := durationOr("WRITE_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}

	drainDelay, err := durationOr("DRAIN_DELAY", 5*time.Second)
	if err != nil {
		return Config{}, err
	}
	if drainDelay < 0 {
		return Config{}, fmt.Errorf("config: DRAIN_DELAY must not be negative, got %s", drainDelay)
	}
	if drainDelay >= shutdownTimeout {
		return Config{}, fmt.Errorf(
			"config: DRAIN_DELAY (%s) must be below SHUTDOWN_TIMEOUT (%s), or the listener never closes before the deadline",
			drainDelay, shutdownTimeout)
	}

	return Config{
		Port:            port,
		ShutdownTimeout: shutdownTimeout,
		ReadTimeout:     readTimeout,
		WriteTimeout:    writeTimeout,
		DrainDelay:      drainDelay,
	}, nil
}

func intOr(key string, fallback int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("config: %s must be an integer, got %q", key, v)
	}
	return parsed, nil
}

func durationOr(key string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("config: %s must be a duration such as \"30s\", got %q", key, v)
	}
	return parsed, nil
}
