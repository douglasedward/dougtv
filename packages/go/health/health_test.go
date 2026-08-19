package health

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestLivenessAlwaysOK(t *testing.T) {
	rec := httptest.NewRecorder()
	LivenessHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if body["status"] != "ok" {
		t.Errorf("status field = %q, want \"ok\"", body["status"])
	}
}

func TestReadinessWithNoChecks(t *testing.T) {
	rec := httptest.NewRecorder()
	New().ReadinessHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200 when no checks are registered", rec.Code)
	}
}

func TestReadinessAllChecksPass(t *testing.T) {
	r := New()
	r.Register("postgres", func(context.Context) error { return nil })
	r.Register("redis", func(context.Context) error { return nil })

	rec := httptest.NewRecorder()
	r.ReadinessHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	var body response
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if body.Checks["postgres"] != "ok" || body.Checks["redis"] != "ok" {
		t.Errorf("checks = %v, want both ok", body.Checks)
	}
}

func TestReadinessOneCheckFails(t *testing.T) {
	r := New()
	r.Register("postgres", func(context.Context) error { return nil })
	r.Register("nats", func(context.Context) error { return errors.New("connection refused") })

	rec := httptest.NewRecorder()
	r.ReadinessHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 when a check fails", rec.Code)
	}

	var body response
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if body.Status != "degraded" {
		t.Errorf("status = %q, want \"degraded\"", body.Status)
	}
	if body.Checks["postgres"] != "ok" {
		t.Errorf("healthy check should still report ok, got %q", body.Checks["postgres"])
	}
	if body.Checks["nats"] != "connection refused" {
		t.Errorf("failed check should report its error, got %q", body.Checks["nats"])
	}
}

func TestReadinessCheckTimeout(t *testing.T) {
	r := New()
	r.timeout = 20 * time.Millisecond
	r.Register("slow", func(ctx context.Context) error {
		select {
		case <-time.After(2 * time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	start := time.Now()
	rec := httptest.NewRecorder()
	r.ReadinessHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	elapsed := time.Since(start)

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503 when a check times out", rec.Code)
	}
	if elapsed > time.Second {
		t.Errorf("readiness took %v; the timeout was not enforced", elapsed)
	}
}

func TestReadinessFailsOnceDraining(t *testing.T) {
	r := New()
	// A dependency check that would otherwise report healthy, to prove
	// draining wins regardless of check results.
	r.Register("always-ok", func(context.Context) error { return nil })

	r.BeginDraining()

	rec := httptest.NewRecorder()
	r.ReadinessHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if body["status"] != "draining" {
		t.Errorf("status field = %v, want \"draining\"", body["status"])
	}
}

func TestLivenessStaysOKWhileDraining(t *testing.T) {
	// A draining pod is not a wedged pod. If liveness failed here the
	// kubelet would restart a process that is deliberately shutting down.
	r := New()
	r.BeginDraining()

	rec := httptest.NewRecorder()
	LivenessHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
}
