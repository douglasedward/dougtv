package telemetry

import (
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/resource"
)

// buildResource merges our attributes into resource.Default(). Both sides
// carry a semconv schema URL and resource.Merge rejects the pair when they
// disagree — so bumping the OTel SDK without bumping the semconv import
// breaks Init() at startup, not just in tests. This asserts they agree.
func TestBuildResourceMergesWithSDKDefaultSchema(t *testing.T) {
	res, err := buildResource(Config{
		ServiceName:    "ws-gateway",
		ServiceVersion: "1.2.3",
		Environment:    "prod",
	})
	if err != nil {
		t.Fatalf("buildResource() error = %v", err)
	}

	if got, want := res.SchemaURL(), resource.Default().SchemaURL(); got != want {
		t.Errorf("resource schema URL = %q, want %q (must match the SDK default)", got, want)
	}
}

// The collector routes and filters on these three attributes, so an
// unnoticed semconv rename silently makes traces unattributable.
func TestBuildResourceCarriesServiceIdentity(t *testing.T) {
	res, err := buildResource(Config{
		ServiceName:    "ws-gateway",
		ServiceVersion: "1.2.3",
		Environment:    "prod",
	})
	if err != nil {
		t.Fatalf("buildResource() error = %v", err)
	}

	attrs := make(map[attribute.Key]string)
	for _, kv := range res.Attributes() {
		attrs[kv.Key] = kv.Value.AsString()
	}

	want := map[attribute.Key]string{
		"service.name":                "ws-gateway",
		"service.version":             "1.2.3",
		"deployment.environment.name": "prod",
	}
	for key, wantVal := range want {
		if got := attrs[key]; got != wantVal {
			t.Errorf("resource attribute %q = %q, want %q", key, got, wantVal)
		}
	}
}
