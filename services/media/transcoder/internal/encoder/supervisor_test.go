package encoder_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/encoder"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// fakeProcess stands in for ffmpeg. It records what was written and can
// be made to exit on demand.
type fakeProcess struct {
	mu       sync.Mutex
	written  []byte
	killed   bool
	inClosed bool

	exit chan error
	once sync.Once
}

func newFakeProcess() *fakeProcess {
	return &fakeProcess{exit: make(chan error, 1)}
}

func (p *fakeProcess) Write(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.killed {
		return 0, errors.New("write to killed process")
	}
	p.written = append(p.written, b...)
	return len(b), nil
}

func (p *fakeProcess) CloseInput() error {
	p.mu.Lock()
	p.inClosed = true
	p.mu.Unlock()
	p.finish(nil)
	return nil
}

func (p *fakeProcess) Wait() error { return <-p.exit }

func (p *fakeProcess) Kill() error {
	p.mu.Lock()
	p.killed = true
	p.mu.Unlock()
	p.finish(errors.New("killed"))
	return nil
}

// die makes Wait return, simulating ffmpeg exiting on its own.
func (p *fakeProcess) die(err error) { p.finish(err) }

func (p *fakeProcess) finish(err error) {
	p.once.Do(func() { p.exit <- err; close(p.exit) })
}

func (p *fakeProcess) bytes() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.written...)
}

// processFactory hands out fake processes and remembers them.
type processFactory struct {
	mu    sync.Mutex
	procs []*fakeProcess
	fail  error
}

func (f *processFactory) start(context.Context, int) (encoder.Process, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	p := newFakeProcess()
	f.procs = append(f.procs, p)
	return p, nil
}

func (f *processFactory) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.procs)
}

func (f *processFactory) at(i int) *fakeProcess {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.procs[i]
}

// progress is a controllable stand-in for "count the segments on disk".
type progress struct {
	mu      sync.Mutex
	count   int
	changed time.Time
}

func (p *progress) read() (int, time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.count, p.changed
}

func (p *progress) advance() {
	p.mu.Lock()
	p.count++
	p.changed = time.Now()
	p.mu.Unlock()
}

func newSupervisor(t *testing.T, f *processFactory, pr *progress, prelude []byte, maxRestarts int) *encoder.Supervisor {
	t.Helper()
	return encoder.NewSupervisor(encoder.SupervisorOptions{
		Start:        f.start,
		Prelude:      func() []byte { return prelude },
		Progress:     pr.read,
		StallTimeout: 100 * time.Millisecond,
		Backoff:      10 * time.Millisecond,
		MaxRestarts:  maxRestarts,
		Log:          quietLogger(),
	})
}

func TestWritesReachTheProcess(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, nil, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	if _, err := s.Write([]byte("hello")); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	if got := string(f.at(0).bytes()); got != "hello" {
		t.Fatalf("process received %q, want %q", got, "hello")
	}
}

func TestStalledOutputRestartsTheEncoder(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, []byte("PRELUDE"), 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	// The process is alive and accepting writes; it just is not
	// producing segments. A liveness check would be happy forever.
	waitFor(t, time.Second, func() bool { return f.count() == 2 })

	if s.Restarts() != 1 {
		t.Fatalf("Restarts() = %d, want 1", s.Restarts())
	}
	if !f.at(0).killed {
		t.Error("the wedged process was not killed")
	}
	// A fresh decoder without the sequence headers produces nothing and
	// reports no error, which is the worst possible failure mode.
	if got := string(f.at(1).bytes()); got != "PRELUDE" {
		t.Errorf("restarted process received %q, want the replayed prelude", got)
	}
}

func TestProgressPreventsARestart(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, nil, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	deadline := time.After(400 * time.Millisecond)
	tick := time.NewTicker(30 * time.Millisecond)
	defer tick.Stop()
	for done := false; !done; {
		select {
		case <-tick.C:
			pr.advance()
		case <-deadline:
			done = true
		}
	}

	if s.Restarts() != 0 {
		t.Fatalf("Restarts() = %d, want 0 — segments were appearing the whole time", s.Restarts())
	}
}

func TestUnexpectedExitRestarts(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, nil, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	f.at(0).die(errors.New("ffmpeg exited 1"))

	waitFor(t, time.Second, func() bool { return f.count() == 2 })
	if s.Restarts() != 1 {
		t.Fatalf("Restarts() = %d, want 1", s.Restarts())
	}
}

func TestWriteRetriesOnceAcrossARestart(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, nil, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	f.at(0).die(nil)
	waitFor(t, time.Second, func() bool { return f.count() == 2 })

	// The caller must not have to know a restart happened.
	if _, err := s.Write([]byte("after")); err != nil {
		t.Fatalf("Write() after a restart error = %v", err)
	}
	if got := string(f.at(1).bytes()); got != "after" {
		t.Fatalf("second process received %q, want %q", got, "after")
	}
}

func TestRestartBudgetIsBounded(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, nil, 2)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	// Never advance progress: every process stalls.
	waitFor(t, 3*time.Second, func() bool {
		_, err := s.Write([]byte("x"))
		return err != nil
	})

	if s.Restarts() > 2 {
		t.Fatalf("Restarts() = %d, want at most the budget of 2 — flapping forever is worse than ending the session", s.Restarts())
	}
	if _, err := s.Write([]byte("x")); err == nil {
		t.Fatal("Write() still succeeds after the restart budget was exhausted")
	}
}

func TestCloseIsCleanAndNotARestart(t *testing.T) {
	f, pr := &processFactory{}, &progress{}
	s := newSupervisor(t, f, pr, nil, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if !f.at(0).inClosed {
		t.Error("Close() did not close ffmpeg's stdin, so it never flushed its last segment")
	}

	time.Sleep(250 * time.Millisecond)
	if f.count() != 1 {
		t.Fatalf("a process was started after Close(): count = %d", f.count())
	}
	if s.Restarts() != 0 {
		t.Fatalf("Restarts() = %d after a clean close, want 0", s.Restarts())
	}
}

func waitFor(t *testing.T, limit time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", limit)
}
