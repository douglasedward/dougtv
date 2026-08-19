package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/packages/go/health"
	"github.com/douglasedward/dougtv/services/edge/ws-gateway/internal/config"
)

func testConfig() config.Config {
	return config.Config{
		Port:            8080,
		ShutdownTimeout: 30 * time.Second,
		ReadTimeout:     10 * time.Second,
		WriteTimeout:    10 * time.Second,
	}
}

func TestServerAddressUsesConfiguredPort(t *testing.T) {
	srv := New(testConfig(), health.New())
	if srv.Addr != ":8080" {
		t.Errorf("Addr = %q, want \":8080\"", srv.Addr)
	}
}

func TestServerAppliesTimeouts(t *testing.T) {
	srv := New(testConfig(), health.New())
	if srv.ReadTimeout != 10*time.Second {
		t.Errorf("ReadTimeout = %v, want 10s", srv.ReadTimeout)
	}
	if srv.WriteTimeout != 10*time.Second {
		t.Errorf("WriteTimeout = %v, want 10s", srv.WriteTimeout)
	}
}

func TestHealthEndpoints(t *testing.T) {
	srv := New(testConfig(), health.New())

	for _, path := range []string{"/healthz", "/readyz"} {
		t.Run(path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			if rec.Code != http.StatusOK {
				t.Errorf("GET %s = %d, want 200", path, rec.Code)
			}
			if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", ct)
			}
		})
	}
}

func TestUnknownPathReturns404(t *testing.T) {
	srv := New(testConfig(), health.New())
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/nope", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("GET /nope = %d, want 404", rec.Code)
	}
}

func TestPingEndpoint(t *testing.T) {
	srv := New(testConfig(), health.New())
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/ping", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Body.String(); got != `{"pong":true}` {
		t.Errorf("body = %q, want {\"pong\":true}", got)
	}
}
