package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

func TestMiddlewarePutsSpanInRequestContext(t *testing.T) {
	shutdown, err := Init(context.Background(), Config{ServiceName: "test-service", SampleRatio: 1.0})
	if err != nil {
		t.Fatalf("Init error = %v", err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })

	var recorded bool
	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorded = trace.SpanFromContext(r.Context()).SpanContext().IsValid()
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
	if !recorded {
		t.Error("expected a valid span in the request, got none")
	}
}

func TestMiddlewareContinuesIncomingTrace(t *testing.T) {
	shutdown, err := Init(context.Background(), Config{ServiceName: "test-svc", SampleRatio: 1.0})
	if err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	t.Cleanup(func() { _ = shutdown(context.Background()) })

	const incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	var gotTraceID string

	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTraceID = trace.SpanFromContext(r.Context()).SpanContext().TraceID().String()
	}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("traceparent", incoming)
	handler.ServeHTTP(httptest.NewRecorder(), req)

	const wantTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	if gotTraceID != wantTraceID {
		t.Errorf("trace ID = %q, want %q (incoming trace was not continued)", gotTraceID, wantTraceID)
	}
}

func TestRoutePreservesHandlerBehaviour(t *testing.T) {
	h := Route("/api/v1/ping", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
		_, _ = w.Write([]byte("brewing"))
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/ping", nil))

	if rec.Code != http.StatusTeapot {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusTeapot)
	}
	if got := rec.Body.String(); got != "brewing" {
		t.Errorf("body = %q, want %q", got, "brewing")
	}
}
