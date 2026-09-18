// Package pipeline is the bounded buffer between the RTMP read loop and
// whatever consumes frames.
//
// The capacity and the drop policy are the point. An unbounded channel
// here would turn a slow consumer into an out-of-memory kill twenty
// minutes later, and would hide the backpressure decision that the whole
// service exists to make.
package pipeline

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/douglasedward/dougtv/packages/go/flv"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/metrics"
)

// FrameKind distinguishes the three things an RTMP publisher sends.
type FrameKind uint8

// Frame kinds.
const (
	KindAudio FrameKind = iota
	KindVideo
	KindMetadata
)

// Frame is one FLV tag body with the metadata the consumer needs.
type Frame struct {
	Kind      FrameKind
	Timestamp uint32
	Keyframe  bool
	Payload   []byte
}

// IsKeyframe reports whether an FLV video tag body is a keyframe.
//
// Delegates to packages/go/flv, which is now the single definition —
// transcoder needs the same predicate and two copies of a bit-twiddle
// is one too many.
func IsKeyframe(flvVideoPayload []byte) bool {
	return flv.IsKeyframe(flvVideoPayload)
}

// Pipeline moves frames from the read loop to a Sink without ever
// blocking the read loop.
type Pipeline struct {
	frames chan Frame
	sink   Sink
	log    *slog.Logger

	// dropping and runLength are touched only by Submit, which one
	// goroutine — the connection's read loop — owns. No lock needed, and
	// adding one would be a lie about the concurrency model.
	dropping  bool
	runLength int64

	dropped atomic.Int64
	err     atomic.Pointer[error]

	closeOnce sync.Once
	closed    atomic.Bool
	done      chan struct{}
}

// New returns a pipeline with the given buffer capacity.
func New(sink Sink, capacity int, log *slog.Logger) *Pipeline {
	return &Pipeline{
		frames: make(chan Frame, capacity),
		sink:   sink,
		log:    log,
		done:   make(chan struct{}),
	}
}

// Start launches the consumer goroutine.
func (p *Pipeline) Start(ctx context.Context) {
	go func() {
		defer close(p.done)
		for f := range p.frames {
			if err := p.sink.Write(ctx, f); err != nil {
				p.err.Store(&err)
				p.log.Error("sink write failed, stopping pipeline", "error", err)
				// Drain the rest so Submit's non-blocking send keeps
				// succeeding and Close does not deadlock. The frames go
				// nowhere; the connection is about to end anyway.
				for range p.frames {
				}
				return
			}
		}
	}()
}

// Submit offers a frame. It never blocks.
//
// Policy when the buffer is full: drop frames until the next keyframe,
// then resume. Dropping to a GOP boundary keeps the output decodable —
// resuming mid-GOP would emit frames whose reference frames were thrown
// away.
func (p *Pipeline) Submit(f Frame) {
	if p.closed.Load() {
		return
	}

	if p.dropping {
		if !(f.Kind == KindVideo && f.Keyframe) {
			p.drop()
			return
		}
		select {
		case p.frames <- f:
			p.log.Warn("pipeline resumed at keyframe", "dropped_frames", p.runLength)
			p.dropping = false
			p.runLength = 0
		default:
			p.drop()
		}
		return
	}

	select {
	case p.frames <- f:
	default:
		p.dropping = true
		p.log.Warn("pipeline buffer full, dropping until the next keyframe",
			"capacity", cap(p.frames))
		p.drop()
	}
}

func (p *Pipeline) drop() {
	p.runLength++
	p.dropped.Add(1)
	if metrics.FramesDropped != nil {
		metrics.FramesDropped.Add(context.Background(), 1)
	}
}

// Dropped is the total number of frames discarded.
func (p *Pipeline) Dropped() int64 { return p.dropped.Load() }

// Err reports a sink failure, if one happened.
func (p *Pipeline) Err() error {
	if e := p.err.Load(); e != nil {
		return *e
	}
	return nil
}

// Close stops accepting frames, waits for the consumer to finish what is
// buffered, and closes the sink. Safe to call more than once, and safe
// to race with Submit.
func (p *Pipeline) Close(ctx context.Context) error {
	var err error
	p.closeOnce.Do(func() {
		// Set before closing the channel: Submit checks this flag, so a
		// racing Submit either sees closed and returns, or completes its
		// send before the close below.
		p.closed.Store(true)
		close(p.frames)
		<-p.done
		err = p.sink.Close(ctx)
	})
	return err
}
