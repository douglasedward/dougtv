package telemetry

import (
	"context"
	"net/http"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

func TestInitInstallsW3CPropagator(t *testing.T) {
	ctx := context.Background()
	shutdown, err := Init(ctx, Config{ServiceName: "test-service", SampleRatio: 1.0})
	if err != nil {
		t.Fatalf("Init error = %v", err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })

	// Start a span, inject it into headers, and assert W3C traceparent
	// appears. This is the mechanism that carriers trace context across
	// both gRPC and the NATS envelope, so it must be verified.
	tracerCtx, span := otel.Tracer("test").Start(ctx, "op")
	defer span.End()

	headers := http.Header{}
	otel.GetTextMapPropagator().Inject(tracerCtx, propagation.HeaderCarrier(headers))

	if headers.Get("traceparent") == "" {
		t.Error("expected traceparent header to be injected, got none")
	}
}

func TestInitRejectsInvalidConfig(t *testing.T) {
	_, err := Init(context.Background(), Config{ServiceName: "", SampleRatio: 1.0})
	if err == nil {
		t.Error("expected Init to reject a config with no ServiceName")
	}
}

func TestShutdownIsIdempotent(t *testing.T) {
	shutdown, err := Init(context.Background(), Config{ServiceName: "test-service", SampleRatio: 1.0})
	if err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("first shutdown() error = %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("second shutdown() error = %v", err)
	}
}
