package session

import (
	"sync"
	"testing"
)

func TestLegalTransitions(t *testing.T) {
	s := New("10.0.0.1:5000")

	if s.State() != StateHandshaking {
		t.Fatalf("initial state = %s, want handshaking", s.State())
	}
	for _, to := range []State{StateConnected, StatePublishing, StateDraining, StateClosed} {
		if err := s.Transition(to); err != nil {
			t.Fatalf("Transition(%s): %v", to, err)
		}
	}
}

func TestIllegalTransitions(t *testing.T) {
	tests := []struct {
		name string
		path []State
		bad  State
	}{
		{"cannot publish before connecting", nil, StatePublishing},
		{"cannot reopen a closed session", []State{StateClosed}, StateConnected},
		{"cannot go back to handshaking", []State{StateConnected}, StateHandshaking},
		{"cannot un-drain", []State{StateConnected, StateDraining}, StatePublishing},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := New("10.0.0.1:5000")
			for _, to := range tt.path {
				if err := s.Transition(to); err != nil {
					t.Fatalf("setup Transition(%s): %v", to, err)
				}
			}
			if err := s.Transition(tt.bad); err == nil {
				t.Fatalf("Transition(%s) from %s = nil, want an error", tt.bad, s.State())
			}
		})
	}
}

func TestEndIsIdempotentAndKeepsTheFirstReason(t *testing.T) {
	s := New("10.0.0.1:5000")

	reason, first := s.End(EndReadTimeout)
	if !first {
		t.Fatal("first End reported first = false")
	}
	if reason != EndReadTimeout {
		t.Fatalf("reason = %s, want %s", reason, EndReadTimeout)
	}

	// The shutdown path also calls End. The read timeout is the true
	// cause and must survive.
	reason, first = s.End(EndServerShutdown)
	if first {
		t.Error("second End reported first = true")
	}
	if reason != EndReadTimeout {
		t.Errorf("reason = %s, want the original %s", reason, EndReadTimeout)
	}

	if s.State() != StateClosed {
		t.Errorf("state after End = %s, want closed", s.State())
	}
}

func TestEndIsRaceFree(t *testing.T) {
	// The read loop and the shutdown sequence race here in production.
	// Run with -race; exactly one caller must win.
	s := New("10.0.0.1:5000")

	const goroutines = 16
	var wg sync.WaitGroup
	firsts := make([]bool, goroutines)

	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func(i int) {
			defer wg.Done()
			_, first := s.End(EndPublisherDisconnected)
			firsts[i] = first
		}(i)
	}
	wg.Wait()

	count := 0
	for _, f := range firsts {
		if f {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("%d goroutines reported first = true, want exactly 1", count)
	}
}
