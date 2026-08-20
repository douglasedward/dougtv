package pipeline

import "context"

// Sink is whatever consumes decoded frames.
//
// Phase 1a ships DiscardSink; Phase 1b substitutes the gRPC client that
// streams to transcoder. The interface exists now so the bounded buffer
// and its drop policy — which is the interesting part — can be built and
// measured before a transcoder exists.
type Sink interface {
	// Write consumes one frame. It may block; the pipeline's whole job
	// is to make sure that blocking never reaches the RTMP read loop.
	Write(ctx context.Context, f Frame) error

	Close(ctx context.Context) error
}

// DiscardSink throws frames away.
type DiscardSink struct{}

// Write discards the frame.
func (DiscardSink) Write(context.Context, Frame) error { return nil }

// Close does nothing.
func (DiscardSink) Close(context.Context) error { return nil }
