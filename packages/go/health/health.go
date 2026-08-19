// Package health provides liveness and readiness HTTP handlers.
//
// Liveness answers "is this process wedged" — it never depends on
// anything external. Readiness answers "should traffic route here" and
// runs registered dependency checks. Conflating the two causes
// Kubernetes to restart healthy pods whose dependencies blipped.
package health

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// defaultTimeout bounds the total time readiness will spend on checks.
// Kubernetes readiness probes have their own timeout; this must be lower.
const defaultTimeout = 2 * time.Second

// Check reports whether a dependency is usable. It must respect ctx.
type Check func(context.Context) error

type response struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks"`
}

// Registry holds the readiness checks for one service.
type Registry struct {
	mu       sync.RWMutex
	checks   map[string]Check
	timeout  time.Duration
	draining bool
}

// New returns an empty Registry.
func New() *Registry {
	return &Registry{
		checks:  make(map[string]Check),
		timeout: defaultTimeout,
	}
}

// Register adds a named readiness check. Registering the same name twice
// replaces the previous check.
func (r *Registry) Register(name string, c Check) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks[name] = c
}

// BeginDraining makes readiness report 503 from here on, regardless of
// what the registered checks say.
//
// Call it on SIGTERM, before closing the listener. Kubernetes removes the
// pod from its Service endpoints only after a readiness probe fails, and
// that removal takes time to propagate to every kube-proxy. Closing the
// listener first means requests keep arriving at a socket that is already
// gone. Liveness is deliberately unaffected: a draining pod is shutting
// down on purpose, not wedged.
func (r *Registry) BeginDraining() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.draining = true
}

// ReadinessHandler runs every registered check in parallel under a shared
// deadline. Any failure yields 503, as does draining.
func (r *Registry) ReadinessHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.RLock()
		draining := r.draining
		checks := make(map[string]Check, len(r.checks))
		for name, c := range r.checks {
			checks[name] = c
		}
		timeout := r.timeout
		r.mu.RUnlock()

		if draining {
			writeJSON(w, http.StatusServiceUnavailable, response{
				Status: "draining",
				Checks: map[string]string{},
			})
			return
		}

		ctx, cancel := context.WithTimeout(req.Context(), timeout)
		defer cancel()

		var (
			wg      sync.WaitGroup
			mu      sync.Mutex
			results = make(map[string]string, len(checks))
			healthy = true
		)

		for name, check := range checks {
			wg.Add(1)
			go func(name string, check Check) {
				defer wg.Done()
				msg := "ok"
				if err := check(ctx); err != nil {
					msg = err.Error()
					mu.Lock()
					healthy = false
					mu.Unlock()
				}
				mu.Lock()
				results[name] = msg
				mu.Unlock()
			}(name, check)
		}
		wg.Wait()

		body := response{Status: "ok", Checks: results}
		code := http.StatusOK
		if !healthy {
			body.Status = "degraded"
			code = http.StatusServiceUnavailable
		}

		writeJSON(w, code, body)
	})
}

// LivenessHandler always reports OK. If the process can serve this, it is
// not wedged.
func LivenessHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
