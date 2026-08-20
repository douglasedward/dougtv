package pipeline

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// stalledSink blocks every write until released.
type stalledSink struct {
	release chan struct{}
	mu      sync.Mutex
	written int
}

func newStalledSink() *stalledSink {
	return &stalledSink{release: make(chan struct{})}
}

func (s *stalledSink) Write(ctx context.Context, _ Frame) error {
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	s.mu.Lock()
	s.written++
	s.mu.Unlock()
	return nil
}

func (s *stalledSink) Close(context.Context) error { return nil }

type recordingSink struct {
	mu     sync.Mutex
	frames []Frame
}

func (s *recordingSink) Write(_ context.Context, f Frame) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frames = append(s.frames, f)
	return nil
}

func (s *recordingSink) Close(context.Context) error { return nil }

func (s *recordingSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.frames)
}

func audio(ts uint32) Frame {
	return Frame{Kind: KindAudio, Timestamp: ts, Payload: []byte{0xAF, 0x01}}
}

func keyframe(ts uint32) Frame {
	return Frame{Kind: KindVideo, Timestamp: ts, Keyframe: true, Payload: []byte{0x17, 0x01}}
}

func interframe(ts uint32) Frame {
	return Frame{Kind: KindVideo, Timestamp: ts, Payload: []byte{0x27, 0x01}}
}

// The exit criterion for Phase 1a: a stalled consumer must never reach
// back and block the RTMP read loop. Blocking it would stall the TCP
// receive window and corrupt the publisher's timing — turning a
// downstream problem into an upstream encoding problem.
func TestSubmitNeverBlocks(t *testing.T) {
	sink := newStalledSink()
	p := New(sink, 4, quietLogger())
	p.Start(context.Background())
	defer func() {
		close(sink.release)
		_ = p.Close(context.Background())
	}()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 10_000; i++ {
			p.Submit(audio(uint32(i)))
		}
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Submit blocked against a stalled sink")
	}

	if p.Dropped() == 0 {
		t.Fatal("Dropped() = 0 — frames vanished without being counted")
	}
}

func TestDropsAreCounted(t *testing.T) {
	sink := newStalledSink()
	p := New(sink, 2, quietLogger())
	p.Start(context.Background())
	defer func() {
		close(sink.release)
		_ = p.Close(context.Background())
	}()

	const submitted = 100
	for i := 0; i < submitted; i++ {
		p.Submit(audio(uint32(i)))
	}

	dropped := p.Dropped()
	// Capacity 2 plus at most one in flight in the consumer.
	if dropped < submitted-3 {
		t.Fatalf("Dropped() = %d, want at least %d", dropped, submitted-3)
	}
}

func TestResumesOnlyAtAKeyframe(t *testing.T) {
	sink := newStalledSink()
	p := New(sink, 1, quietLogger())
	p.Start(context.Background())

	// Fill the buffer and force the pipeline into dropping.
	for i := 0; i < 50; i++ {
		p.Submit(interframe(uint32(i)))
	}
	if p.Dropped() == 0 {
		t.Fatal("expected to be dropping")
	}

	// Drain, so there is room again.
	close(sink.release)
	time.Sleep(50 * time.Millisecond)

	// An inter-frame must still be dropped: resuming mid-GOP would emit
	// frames the decoder cannot use.
	before := p.Dropped()
	p.Submit(interframe(999))
	if p.Dropped() != before+1 {
		t.Error("resumed on an inter-frame; must wait for a keyframe")
	}

	p.Submit(keyframe(1000))
	time.Sleep(50 * time.Millisecond)
	p.Submit(audio(1001))
	time.Sleep(50 * time.Millisecond)

	if p.Dropped() != before+1 {
		t.Errorf("still dropping after a keyframe: %d", p.Dropped())
	}

	_ = p.Close(context.Background())
}

func TestDeliversInOrderWhenKeepingUp(t *testing.T) {
	sink := &recordingSink{}
	p := New(sink, 64, quietLogger())
	p.Start(context.Background())

	for i := 0; i < 20; i++ {
		p.Submit(audio(uint32(i)))
	}
	if err := p.Close(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if sink.count() != 20 {
		t.Fatalf("sink received %d frames, want 20", sink.count())
	}
	for i, f := range sink.frames {
		if f.Timestamp != uint32(i) {
			t.Fatalf("frame %d has timestamp %d — order was not preserved", i, f.Timestamp)
		}
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	p := New(DiscardSink{}, 4, quietLogger())
	p.Start(context.Background())

	if err := p.Close(context.Background()); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := p.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestSubmitAfterCloseDoesNotPanic(t *testing.T) {
	p := New(DiscardSink{}, 4, quietLogger())
	p.Start(context.Background())
	_ = p.Close(context.Background())

	// The read loop can race the shutdown path. A send on a closed
	// channel would panic and take the process down.
	p.Submit(audio(1))
}

func TestIsKeyframe(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
		want    bool
	}{
		{"keyframe avc", []byte{0x17, 0x01, 0x00}, true},
		{"inter frame avc", []byte{0x27, 0x01, 0x00}, false},
		{"disposable inter frame", []byte{0x37, 0x01}, false},
		{"empty", nil, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsKeyframe(tt.payload); got != tt.want {
				t.Errorf("IsKeyframe(% x) = %v, want %v", tt.payload, got, tt.want)
			}
		})
	}
}
