package shutdown

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestExecuteRunsHooksInReverseOrder(t *testing.T) {
	var order []string
	s := New(time.Second)
	s.Add("first", func(context.Context) error { order = append(order, "first"); return nil })
	s.Add("second", func(context.Context) error { order = append(order, "second"); return nil })
	s.Add("third", func(context.Context) error { order = append(order, "third"); return nil })

	if err := s.Execute(context.Background()); err != nil {
		t.Fatalf("Execute() error = %v", err)
	}

	want := []string{"third", "second", "first"}
	if len(order) != len(want) {
		t.Fatalf("ran %d hooks, want %d", len(order), len(want))
	}
	for i := range want {
		if order[i] != want[i] {
			t.Errorf("order[%d] = %q, want %q", i, order[i], want[i])
		}
	}
}

func TestExecuteContinuesPastFailures(t *testing.T) {
	var ran []string
	s := New(time.Second)
	s.Add("a", func(context.Context) error { ran = append(ran, "a"); return nil })
	s.Add("b", func(context.Context) error { ran = append(ran, "b"); return errors.New("b failed") })
	s.Add("c", func(context.Context) error { ran = append(ran, "c"); return nil })

	err := s.Execute(context.Background())
	if err == nil {
		t.Fatal("expected an error from the failing hook")
	}
	if len(ran) != 3 {
		t.Errorf("ran %v; a failing hook must not abort the sequence", ran)
	}
	if !errorMentions(err, "b") {
		t.Errorf("error %v should name the failing hook", err)
	}
}

func TestExecuteEnforcesDeadline(t *testing.T) {
	s := New(30 * time.Millisecond)
	s.Add("slow", func(ctx context.Context) error {
		select {
		case <-time.After(2 * time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	start := time.Now()
	err := s.Execute(context.Background())
	elapsed := time.Since(start)

	if err == nil {
		t.Error("expected a deadline error")
	}
	if elapsed > time.Second {
		t.Errorf("Execute took %v; the timeout was not enforced", elapsed)
	}
}

func TestExecuteWithNoHooks(t *testing.T) {
	if err := New(time.Second).Execute(context.Background()); err != nil {
		t.Errorf("Execute() with no hooks returned %v, want nil", err)
	}
}

func errorMentions(err error, substr string) bool {
	return err != nil && len(err.Error()) > 0 &&
		(len(substr) == 0 || contains(err.Error(), substr))
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestNonCriticalHookFailureDoesNotFailTheSequence(t *testing.T) {
	// Telemetry is the motivating case: when the collector is unreachable
	// the exporter errors on flush, and a process that drained perfectly
	// would otherwise exit non-zero because of it.
	s := New(time.Second)
	s.AddNonCritical("telemetry", func(context.Context) error {
		return errors.New("exporter unreachable")
	})

	if err := s.Execute(context.Background()); err != nil {
		t.Errorf("Execute() = %v, want nil", err)
	}
}

func TestNonCriticalHookStillRuns(t *testing.T) {
	s := New(time.Second)
	ran := false
	s.AddNonCritical("telemetry", func(context.Context) error {
		ran = true
		return errors.New("boom")
	})

	_ = s.Execute(context.Background())

	if !ran {
		t.Error("non-critical hook did not run")
	}
}

func TestCriticalHookFailureStillFailsTheSequence(t *testing.T) {
	s := New(time.Second)
	s.AddNonCritical("telemetry", func(context.Context) error {
		return errors.New("ignored")
	})
	s.Add("http-server", func(context.Context) error {
		return errors.New("listener stuck")
	})

	err := s.Execute(context.Background())
	if err == nil {
		t.Fatal("Execute() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "listener stuck") {
		t.Errorf("error = %v, want it to mention the critical failure", err)
	}
	if strings.Contains(err.Error(), "ignored") {
		t.Errorf("error = %v, should not mention the non-critical failure", err)
	}
}
