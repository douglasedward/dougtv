// Package server builds the ws-gateway HTTP handler tree. It owns no
// process lifecycle — main does the wiring and signal handling.
package server

import (
	"fmt"
	"net/http"

	"go.opentelemetry.io/otel"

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

	// Traced application routes. Phase 3 replaces this with the
	// WebSocket upgrade handler; it exists now to prove the pipeline.
	app := http.NewServeMux()
	// Route-tagged so metrics carry http.route. Tagging the template
	// rather than the path keeps label cardinality bounded once these
	// routes gain ids.
	app.Handle("GET /api/v1/ping", telemetry.Route("/api/v1/ping",
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, span := otel.Tracer("ws-gateway").Start(r.Context(), "ping.handle")
			defer span.End()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"pong":true}`))
		})))
	mux.Handle("/api/", Instrumented(app))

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
