// Package server builds the ws-gateway HTTP handler tree. It owns no
// process lifecycle — main does the wiring and signal handling.
package server

import (
	"fmt"
	"net/http"

	"github.com/douglasedward/dougtv/packages/go/health"
	"github.com/douglasedward/dougtv/packages/go/telemetry"
	"github.com/douglasedward/dougtv/services/edge/ws-gateway/internal/config"
)

// New builds the HTTP server. WebSocket upgrade handling arrives in
// Phase 3; this is the instrumented skeleton it will live in.
func New(cfg config.Config, reg *health.Registry) *http.Server {
	mux := http.NewServeMux()

	// Health endpoints are deliberately not traced: probe traffic would
	// dominate the trace volume and tell us nothing.
	mux.Handle("GET /healthz", health.LivenessHandler())
	mux.Handle("GET /readyz", reg.ReadinessHandler())

	return &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Port),
		Handler:      mux,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}
}

// Instrumented wraps a handler with tracing and RED metrics. Application
// routes added in later phases go through this; health endpoints do not.
func Instrumented(h http.Handler) http.Handler {
	return telemetry.Middleware(h)
}
