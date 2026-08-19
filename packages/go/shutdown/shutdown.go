// Package shutdown sequences ordered teardown under a deadline.
//
// Hooks run in reverse registration order: components are registered in
// dependency order (telemetry, then server), so teardown must be
// server-then-telemetry or the final spans have nowhere to go.
package shutdown

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"
)

type hook struct {
	name string
	fn   func(context.Context) error
}

// Sequence is an ordered set of teardown hooks.
type Sequence struct {
	timeout time.Duration
	hooks   []hook
}

// New returns a Sequence whose Execute is bounded by timeout.
//
// Pick a timeout below the pod's terminationGracePeriodSeconds, or
// Kubernetes will SIGKILL mid-drain.
func New(timeout time.Duration) *Sequence {
	return &Sequence{timeout: timeout}
}

// Add registers a teardown hook. Hooks run in reverse of this order.
func (s *Sequence) Add(name string, fn func(context.Context) error) {
	s.hooks = append(s.hooks, hook{name: name, fn: fn})
}

// Execute runs every hook in reverse registration order under a single
// shared deadline. A failing hook does not abort the sequence — the
// remaining hooks still run, and all errors are returned joined.
func (s *Sequence) Execute(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var errs []error
	for i := len(s.hooks) - 1; i >= 0; i-- {
		h := s.hooks[i]
		if err := h.fn(ctx); err != nil {
			errs = append(errs, fmt.Errorf("shutdown hook %q: %w", h.name, err))
		}
	}
	return errors.Join(errs...)
}

// WaitForSignal returns a context that is cancelled when the process
// receives SIGINT or SIGTERM.
func WaitForSignal(ctx context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
}
