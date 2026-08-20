// Package envcfg parses typed values from the environment.
//
// Extracted from ws-gateway's config package when ingest became the
// second consumer and transcoder the prospective third. It performs no
// I/O beyond reading the environment, so callers stay testable.
package envcfg

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// StringOr returns the value of key, or fallback when it is unset or
// empty. Empty counts as unset: an env var set to "" in a manifest is a
// mistake, not a deliberate empty string.
func StringOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// IntOr parses key as an integer, returning fallback when it is unset.
func IntOr(key string, fallback int) (int, error) {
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

// DurationOr parses key as a Go duration, returning fallback when it is
// unset. A unitless value is an error, not a count of nanoseconds.
func DurationOr(key string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("config: %s must be a duration such as %q, got %q", key, "30s", v)
	}
	return parsed, nil
}
