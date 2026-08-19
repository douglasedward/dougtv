// Package telemetry owns OpenTelemetry provider lifecycle and HTTP
// instrumentation. It knows nothing about any particular service.
package telemetry

import (
	"fmt"
	"os"
	"strconv"
)

type Config struct {
	ServiceName    string
	ServiceVersion string
	Environment    string

	// OTLPEndpoint is a host:port for the OTel Collector's gRPC receiver.
	// When empty, providers are installed with no exporter — spans are
	// created and propagated but discarded. This keeps tests and local
	// runs working without a collector.
	OTLPEndpoint string

	// SampleRatio in [0,1]. 1.0 samples everything.
	SampleRatio float64
}

func FromEnv(serviceName string) Config {
	return Config{
		ServiceName:    serviceName,
		ServiceVersion: envOr("SERVICE_VERSION", "dev"),
		Environment:    envOr("ENVIRONMENT", "local"),
		OTLPEndpoint:   os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
		SampleRatio:    ratioOr("OTEL_TRACES_SAMPLER_ARG", 1.0),
	}
}

func (c Config) Validate() error {
	if c.ServiceName == "" {
		return fmt.Errorf("telemetry: ServiceName is required")
	}
	if c.SampleRatio < 0 || c.SampleRatio > 1 {
		return fmt.Errorf("telemetry: SampleRatio must be in [0,1], got %v", c.SampleRatio)
	}
	return nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func ratioOr(key string, fallback float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return fallback
	}
	return parsed
}
