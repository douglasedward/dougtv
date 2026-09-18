// Package transcoder is ingest's client for the media RPC.
//
// The failure direction is spec §3.4: one retry inside a short window,
// then terminate the RTMP session. Buffering live video through a
// transcoder outage accumulates frames nobody will watch, and
// delivering them late is worse than not delivering them at all.
package transcoder

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/douglasedward/dougtv/packages/go/flv"
	mediav1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/media/v1"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/metrics"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/pipeline"
)

// ErrDownstream means the transcoder could not be reached, including
// after the one permitted retry. The caller ends the session.
var ErrDownstream = errors.New("transcoder: downstream unavailable")

// Options configures one session's sink.
type Options struct {
	Client mediav1.MediaServiceClient

	// Open is the first message on every stream this sink establishes,
	// including a re-established one.
	Open *mediav1.StreamOpen

	// ConnectTimeout bounds establishing the stream.
	ConnectTimeout time.Duration

	// RetryWindow bounds the single reconnection attempt.
	RetryWindow time.Duration

	Log *slog.Logger
}

// Sink streams frames to transcoder. It satisfies pipeline.Sink.
type Sink struct {
	opts Options

	// The pipeline calls Write from exactly one goroutine and Close
	// from another, so the stream pointer and the summary are guarded.
	mu      sync.Mutex
	stream  mediav1.MediaService_IngestMediaClient
	retried bool
	closed  bool
	summary *mediav1.IngestMediaResponse

	// cache holds the sequence headers, so a re-established stream can
	// replay them. A fresh transcoder session means a fresh ffmpeg, and
	// the publisher sent its headers once, minutes ago.
	cache flv.Cache
}

// NewSink returns a sink that has not connected to anything. Opening is
// deferred to the first frame so constructing one cannot fail.
func NewSink(o Options) *Sink {
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if o.ConnectTimeout <= 0 {
		o.ConnectTimeout = 2 * time.Second
	}
	if o.RetryWindow <= 0 {
		o.RetryWindow = 2 * time.Second
	}
	return &Sink{opts: o}
}

// Write sends one frame, opening or re-opening the stream as needed.
func (s *Sink) Write(ctx context.Context, f pipeline.Frame) error {
	kind, ok := frameKind(f.Kind)
	if !ok {
		return nil // nothing downstream can do with it
	}
	s.cache.Observe(tagType(f.Kind), f.Timestamp, f.Payload)

	stream, err := s.ensure(ctx)
	if err != nil {
		return err
	}

	msg := &mediav1.IngestMediaRequest{
		Payload: &mediav1.IngestMediaRequest_Frame{
			Frame: &mediav1.MediaFrame{
				Kind:        kind,
				TimestampMs: f.Timestamp,
				Keyframe:    f.Keyframe,
				Payload:     f.Payload,
			},
		},
	}

	if err := stream.Send(msg); err == nil {
		return nil
	}

	// One retry, then fail closed.
	fresh, err := s.reconnect(ctx)
	if err != nil {
		return err
	}
	if err := fresh.Send(msg); err != nil {
		s.recordFailure(ctx)
		return fmt.Errorf("%w: send after reconnect: %w", ErrDownstream, err)
	}
	return nil
}

// ensure returns the current stream, opening one if there is none.
func (s *Sink) ensure(ctx context.Context) (mediav1.MediaService_IngestMediaClient, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: sink closed", ErrDownstream)
	}
	if s.stream != nil {
		stream := s.stream
		s.mu.Unlock()
		return stream, nil
	}
	s.mu.Unlock()

	stream, err := s.open(ctx, false)
	if err != nil {
		s.recordFailure(ctx)
		return nil, err
	}
	return stream, nil
}

// reconnect re-establishes the stream once per session and replays the
// cached sequence headers into it.
func (s *Sink) reconnect(ctx context.Context) (mediav1.MediaService_IngestMediaClient, error) {
	s.mu.Lock()
	if s.retried {
		s.mu.Unlock()
		s.recordFailure(ctx)
		// A stream that breaks twice is not a blip. Retrying forever
		// would hide a broken transcoder behind a stuttering broadcast.
		return nil, fmt.Errorf("%w: already retried once this session", ErrDownstream)
	}
	s.retried = true
	s.stream = nil
	s.mu.Unlock()

	s.opts.Log.Warn("media stream broke, reconnecting once",
		"channel", s.opts.Open.GetChannelSlug(), "session", s.opts.Open.GetSessionId())

	retryCtx, cancel := context.WithTimeout(ctx, s.opts.RetryWindow)
	defer cancel()

	stream, err := s.open(retryCtx, true)
	if err != nil {
		s.recordFailure(ctx)
		return nil, err
	}
	if metrics.DownstreamReconnects != nil {
		metrics.DownstreamReconnects.Add(ctx, 1)
	}
	return stream, nil
}

// open establishes a stream and sends the opening message, replaying
// the cached headers when this is a reconnection.
func (s *Sink) open(ctx context.Context, replay bool) (mediav1.MediaService_IngestMediaClient, error) {
	// context.WithoutCancel, and deliberately no timeout on this
	// context: grpc-go ties the stream's whole lifetime to it, so a
	// WithTimeout context here would tear down a healthy broadcast the
	// moment the timeout elapsed. ConnectTimeout is spent instead on
	// the eager cc.Connect() in main, where it bounds the dial rather
	// than the stream.
	stream, err := s.opts.Client.IngestMedia(context.WithoutCancel(ctx))
	if err != nil {
		return nil, fmt.Errorf("%w: open stream: %w", ErrDownstream, err)
	}

	if err := stream.Send(&mediav1.IngestMediaRequest{
		Payload: &mediav1.IngestMediaRequest_Open{Open: s.opts.Open},
	}); err != nil {
		return nil, fmt.Errorf("%w: send open: %w", ErrDownstream, err)
	}

	if replay {
		for _, e := range s.cache.Prelude() {
			kind, ok := frameKindForTag(e.Type)
			if !ok {
				continue
			}
			if err := stream.Send(&mediav1.IngestMediaRequest{
				Payload: &mediav1.IngestMediaRequest_Frame{
					Frame: &mediav1.MediaFrame{
						Kind:        kind,
						TimestampMs: e.TimestampMS,
						Keyframe:    e.Type == flv.TagVideo,
						Payload:     e.Body,
					},
				},
			}); err != nil {
				return nil, fmt.Errorf("%w: replay sequence headers: %w", ErrDownstream, err)
			}
		}
	}

	s.mu.Lock()
	s.stream = stream
	s.mu.Unlock()
	return stream, nil
}

// Close ends the stream and keeps the summary.
func (s *Sink) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	stream := s.stream
	s.stream = nil
	s.mu.Unlock()

	if stream == nil {
		// A publish that was rejected, or one that sent no frames,
		// still reaches here through the pipeline's teardown.
		return nil
	}

	summary, err := stream.CloseAndRecv()
	if err != nil {
		// Losing the summary costs a renditions column, not a stream.
		s.opts.Log.Warn("could not read the transcode summary", "error", err,
			"channel", s.opts.Open.GetChannelSlug())
		return nil
	}

	s.mu.Lock()
	s.summary = summary
	s.mu.Unlock()

	s.opts.Log.Info("transcode finished",
		"channel", s.opts.Open.GetChannelSlug(),
		"renditions", summary.GetRenditions(),
		"segments", summary.GetSegmentsUploaded(),
		"encoder_restarts", summary.GetEncoderRestarts(),
		"playback_url", summary.GetPlaybackUrl())
	return nil
}

// Renditions is what the transcoder reported producing. Empty until
// Close, and empty forever if the summary never arrived.
func (s *Sink) Renditions() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.summary == nil {
		return nil
	}
	return s.summary.GetRenditions()
}

// Summary is the full response, for callers that want more than the
// renditions.
func (s *Sink) Summary() *mediav1.IngestMediaResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.summary
}

func (s *Sink) recordFailure(ctx context.Context) {
	if metrics.DownstreamFailures != nil {
		metrics.DownstreamFailures.Add(ctx, 1)
	}
}

func frameKind(k pipeline.FrameKind) (mediav1.FrameKind, bool) {
	switch k {
	case pipeline.KindAudio:
		return mediav1.FrameKind_FRAME_KIND_AUDIO, true
	case pipeline.KindVideo:
		return mediav1.FrameKind_FRAME_KIND_VIDEO, true
	case pipeline.KindMetadata:
		return mediav1.FrameKind_FRAME_KIND_METADATA, true
	default:
		return mediav1.FrameKind_FRAME_KIND_UNSPECIFIED, false
	}
}

func frameKindForTag(t flv.TagType) (mediav1.FrameKind, bool) {
	switch t {
	case flv.TagAudio:
		return mediav1.FrameKind_FRAME_KIND_AUDIO, true
	case flv.TagVideo:
		return mediav1.FrameKind_FRAME_KIND_VIDEO, true
	case flv.TagScript:
		return mediav1.FrameKind_FRAME_KIND_METADATA, true
	default:
		return mediav1.FrameKind_FRAME_KIND_UNSPECIFIED, false
	}
}

func tagType(k pipeline.FrameKind) flv.TagType {
	switch k {
	case pipeline.KindAudio:
		return flv.TagAudio
	case pipeline.KindVideo:
		return flv.TagVideo
	default:
		return flv.TagScript
	}
}
