// Package session tracks one publisher's lifecycle.
//
// The state machine is small on purpose: its value is that illegal
// transitions are refused loudly rather than producing a session that is
// publishing but never connected.
package session

import (
	"fmt"
	"sync"
	"time"
)

// State is where a publisher connection is in its lifecycle.
type State int

// Publisher lifecycle states, in the order a healthy session visits them.
const (
	StateHandshaking State = iota
	StateConnected
	StatePublishing
	StateDraining
	StateClosed
)

func (s State) String() string {
	switch s {
	case StateHandshaking:
		return "handshaking"
	case StateConnected:
		return "connected"
	case StatePublishing:
		return "publishing"
	case StateDraining:
		return "draining"
	case StateClosed:
		return "closed"
	default:
		return fmt.Sprintf("state(%d)", int(s))
	}
}

// EndReason mirrors dougtv.stream.v1.EndReason and control's
// stream_session.end_reason union.
type EndReason string

// Why a session stopped.
const (
	EndPublisherDisconnected EndReason = "publisher_disconnected"
	EndIdleTimeout           EndReason = "idle_timeout"
	EndReadTimeout           EndReason = "read_timeout"
	EndDownstreamFailure     EndReason = "downstream_failure"
	EndServerShutdown        EndReason = "server_shutdown"
)

// legal lists the states reachable from each state.
var legal = map[State][]State{
	StateHandshaking: {StateConnected, StateClosed},
	StateConnected:   {StatePublishing, StateDraining, StateClosed},
	StatePublishing:  {StateDraining, StateClosed},
	StateDraining:    {StateClosed},
	StateClosed:      {},
}

// Session is one publisher connection. Every field below the mutex is
// guarded; the exported fields above it are written once during the
// connect/publish handshake, before any other goroutine observes them.
type Session struct {
	// ID is control's session id. Empty until StartSession succeeds —
	// which it may never do, since session bookkeeping fails open.
	ID          string
	ChannelID   string
	ChannelSlug string
	StreamName  string
	RemoteAddr  string
	StartedAt   time.Time

	mu        sync.Mutex
	state     State
	endReason EndReason
	ended     bool
}

// New returns a session in the handshaking state.
func New(remoteAddr string) *Session {
	return &Session{
		RemoteAddr: remoteAddr,
		StartedAt:  time.Now(),
		state:      StateHandshaking,
	}
}

// State reports the current lifecycle state.
func (s *Session) State() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// Transition moves to a new state, refusing illegal moves.
func (s *Session) Transition(to State) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, allowed := range legal[s.state] {
		if allowed == to {
			s.state = to
			return nil
		}
	}
	return fmt.Errorf("session: illegal transition %s -> %s", s.state, to)
}

// End closes the session, recording why.
//
// It returns the reason that was actually recorded and whether this call
// is the one that ended the session. Both the read loop and the shutdown
// sequence call this, and the first reason is the true one: a later
// server_shutdown must not overwrite the read_timeout that really ended
// the stream. The bool is what lets exactly one caller own the
// EndSession RPC and the metrics decrement.
func (s *Session) End(reason EndReason) (EndReason, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.ended {
		return s.endReason, false
	}
	s.ended = true
	s.endReason = reason
	s.state = StateClosed
	return reason, true
}
