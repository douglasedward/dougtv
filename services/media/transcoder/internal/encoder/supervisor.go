package encoder

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/metrics"
)

// ErrBudgetExhausted ends the session rather than flapping forever.
var ErrBudgetExhausted = errors.New("encoder: restart budget exhausted")

// Process is the part of a running encoder the supervisor touches. The
// interface exists so the restart logic — which is the interesting part
// — is testable without ffmpeg.
type Process interface {
	Write(p []byte) (int, error)
	// CloseInput closes stdin so the encoder flushes and exits.
	CloseInput() error
	Wait() error
	Kill() error
}

// StartFunc launches an encoder. restart is 0 for the first process and
// increments thereafter, so the caller can vary the arguments — which
// is how append_list and start_number get set on a restart.
type StartFunc func(ctx context.Context, restart int) (Process, error)

// SupervisorOptions configures one session's encoder supervision.
type SupervisorOptions struct {
	Start StartFunc

	// Prelude is replayed into every restarted process. A decoder
	// without its sequence headers produces nothing and reports no
	// error.
	Prelude func() []byte

	// Progress reports observable output: how many segments exist and
	// when the newest appeared. The watchdog reads output rather than
	// liveness because ffmpeg's dangerous failure is wedging with the
	// pipe held open, which no liveness check can see.
	Progress func() (segments int, newest time.Time)

	StallTimeout time.Duration
	Backoff      time.Duration
	MaxRestarts  int

	Now func() time.Time
	Log *slog.Logger
}

// Supervisor keeps one encoder running for one session.
type Supervisor struct {
	opts SupervisorOptions

	mu       sync.Mutex
	cur      Process
	gen      int
	restarts int
	fatal    error
	closing  bool
	// restarted is closed when a restart completes, so a Write that
	// arrived mid-restart can wait rather than fail.
	restarted chan struct{}

	exits chan int
	stop  chan struct{}
	once  sync.Once
}

// NewSupervisor returns a supervisor that has not started anything.
func NewSupervisor(o SupervisorOptions) *Supervisor {
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Prelude == nil {
		o.Prelude = func() []byte { return nil }
	}
	if o.Progress == nil {
		o.Progress = func() (int, time.Time) { return 0, time.Time{} }
	}
	return &Supervisor{
		opts:  o,
		exits: make(chan int, 4),
		stop:  make(chan struct{}),
	}
}

// Start launches the first process and the watchdog.
func (s *Supervisor) Start(ctx context.Context) error {
	p, err := s.opts.Start(ctx, 0)
	if err != nil {
		return fmt.Errorf("encoder: start: %w", err)
	}

	s.mu.Lock()
	s.cur = p
	gen := s.gen
	s.mu.Unlock()

	go s.reap(p, gen)
	go s.watch(ctx)
	return nil
}

// Write forwards bytes to the current process.
//
// It blocks when the encoder is slow, and that is the design: the
// blocking propagates up the gRPC receive loop into HTTP/2 flow control
// and finally into ingest's bounded pipeline, which is the component
// that owns the drop decision. Buffering here would hide it.
func (s *Supervisor) Write(p []byte) (int, error) {
	for attempt := 0; attempt < 2; attempt++ {
		proc, gen, err := s.acquire()
		if err != nil {
			return 0, err
		}

		n, werr := proc.Write(p)
		if werr == nil {
			return n, nil
		}
		// A write that failed because the process was replaced under us
		// is not the caller's problem: retry once on the new one.
		if s.generation() != gen {
			continue
		}
		return n, werr
	}
	return 0, errors.New("encoder: write failed across a restart")
}

// acquire returns the current process, waiting briefly if a restart is
// in flight.
func (s *Supervisor) acquire() (Process, int, error) {
	for {
		s.mu.Lock()
		switch {
		case s.fatal != nil:
			err := s.fatal
			s.mu.Unlock()
			return nil, 0, err
		case s.closing:
			s.mu.Unlock()
			return nil, 0, errors.New("encoder: closed")
		case s.cur != nil:
			p, gen := s.cur, s.gen
			s.mu.Unlock()
			return p, gen, nil
		}
		wait := s.restarted
		s.mu.Unlock()

		if wait == nil {
			// No process and no restart under way: the supervisor is
			// between states only momentarily.
			time.Sleep(time.Millisecond)
			continue
		}
		select {
		case <-wait:
		case <-s.stop:
			return nil, 0, errors.New("encoder: closed")
		}
	}
}

func (s *Supervisor) generation() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gen
}

// Restarts is how many times ffmpeg had to be replaced. Non-zero means
// the playlist carries EXT-X-DISCONTINUITY.
func (s *Supervisor) Restarts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.restarts
}

// reap waits for one process and reports its exit if it is still the
// current one.
func (s *Supervisor) reap(p Process, gen int) {
	_ = p.Wait()
	select {
	case s.exits <- gen:
	case <-s.stop:
	}
}

func (s *Supervisor) watch(ctx context.Context) {
	// Half the stall timeout: fine enough to detect a stall promptly,
	// coarse enough not to stat the directory constantly.
	ticker := time.NewTicker(s.opts.StallTimeout / 2)
	defer ticker.Stop()

	segments, _ := s.opts.Progress()
	lastChange := s.opts.Now()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stop:
			return

		case gen := <-s.exits:
			// A stale generation is a process we already replaced.
			if gen != s.generation() || s.isClosing() {
				continue
			}
			s.restart(ctx, metrics.CauseExited)
			segments, lastChange = s.opts.Progress()
			lastChange = s.opts.Now()

		case <-ticker.C:
			if s.isClosing() {
				return
			}
			count, newest := s.opts.Progress()
			if count > segments || newest.After(lastChange) {
				segments = count
				lastChange = s.opts.Now()
				continue
			}
			if s.opts.Now().Sub(lastChange) < s.opts.StallTimeout {
				continue
			}
			s.restart(ctx, metrics.CauseStalled)
			segments, _ = s.opts.Progress()
			lastChange = s.opts.Now()
		}
	}
}

func (s *Supervisor) isClosing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing || s.fatal != nil
}

// restart replaces the current process, within budget.
func (s *Supervisor) restart(ctx context.Context, cause string) {
	s.mu.Lock()
	if s.closing || s.fatal != nil {
		s.mu.Unlock()
		return
	}
	if s.restarts >= s.opts.MaxRestarts {
		s.fatal = fmt.Errorf("%w after %d attempts (%s)", ErrBudgetExhausted, s.opts.MaxRestarts, cause)
		old := s.cur
		s.cur = nil
		s.mu.Unlock()

		if old != nil {
			_ = old.Kill()
		}
		s.opts.Log.Error("encoder restart budget exhausted, ending the session", "cause", cause)
		return
	}

	s.restarts++
	attempt := s.restarts
	old := s.cur
	s.cur = nil
	done := make(chan struct{})
	s.restarted = done
	s.mu.Unlock()

	// Whatever the cause, the old process must not survive: a wedged
	// ffmpeg still holds its output files open.
	if old != nil {
		_ = old.Kill()
	}
	metrics.RecordRestart(ctx, cause)
	s.opts.Log.Warn("restarting encoder", "cause", cause, "attempt", attempt)

	select {
	case <-time.After(s.opts.Backoff):
	case <-ctx.Done():
		close(done)
		return
	case <-s.stop:
		close(done)
		return
	}

	p, err := s.opts.Start(ctx, attempt)
	if err != nil {
		s.mu.Lock()
		s.fatal = fmt.Errorf("encoder: restart %d: %w", attempt, err)
		s.restarted = nil
		s.mu.Unlock()
		close(done)
		return
	}

	if prelude := s.opts.Prelude(); len(prelude) > 0 {
		if _, err := p.Write(prelude); err != nil {
			s.opts.Log.Error("could not replay sequence headers", "error", err)
		}
	}

	s.mu.Lock()
	s.cur = p
	s.gen++
	gen := s.gen
	s.restarted = nil
	s.mu.Unlock()

	close(done)
	go s.reap(p, gen)
}

// Close shuts the encoder down cleanly: stdin first, so ffmpeg flushes
// its final segment, then a bounded wait, then a kill.
func (s *Supervisor) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil
	}
	s.closing = true
	p := s.cur
	s.cur = nil
	s.mu.Unlock()

	s.once.Do(func() { close(s.stop) })

	if p == nil {
		return nil
	}
	if err := p.CloseInput(); err != nil {
		_ = p.Kill()
		return nil
	}

	done := make(chan struct{})
	go func() {
		_ = p.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		// A flush that outlived the deadline is worth less than a pod
		// that terminates when Kubernetes says so.
		_ = p.Kill()
		return ctx.Err()
	}
}
