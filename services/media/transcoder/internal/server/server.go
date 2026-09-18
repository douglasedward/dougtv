// Package server implements the media RPC.
package server

import (
	"context"
	"errors"
	"io"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/douglasedward/dougtv/packages/go/flv"
	mediav1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/media/v1"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/session"
)

// Stream is the part of a session this package drives. Narrow on
// purpose: it is the seam tests substitute.
type Stream interface {
	Start(ctx context.Context) error
	Write(kind flv.TagType, timestampMS uint32, body []byte) error
	Close(ctx context.Context) (session.Summary, error)
}

// Options configures the server.
type Options struct {
	NewStream func(open *mediav1.StreamOpen) (Stream, error)
	Log       *slog.Logger
}

// Server implements mediav1.MediaServiceServer.
type Server struct {
	mediav1.UnimplementedMediaServiceServer
	opts Options
}

// New returns a server.
func New(o Options) *Server {
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &Server{opts: o}
}

// IngestMedia receives one publisher's frames.
//
// The receive loop writes to ffmpeg synchronously and never buffers.
// When the encoder is slow this blocks, we stop calling Recv, the
// HTTP/2 receive window fills, ingest's Send blocks, and ingest's
// bounded pipeline starts dropping to the next keyframe. That chain is
// the design: exactly one component decides what to discard, and it is
// the one closest to the publisher.
func (s *Server) IngestMedia(stream mediav1.MediaService_IngestMediaServer) error {
	ctx := stream.Context()

	var (
		live Stream
		slug string
	)
	defer func() {
		if live != nil {
			// context.WithoutCancel: the RPC's context is already dead
			// by the time a disconnect brings us here, and the final
			// flush and upload still have to happen.
			if _, err := live.Close(context.WithoutCancel(ctx)); err != nil {
				s.opts.Log.Warn("session close failed", "error", err, "channel", slug)
			}
		}
	}()

	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			// The publisher went away mid-stream. Not an error worth
			// reporting as one — the deferred Close still flushes.
			s.opts.Log.Info("media stream ended", "error", err, "channel", slug)
			return nil
		}

		switch payload := msg.GetPayload().(type) {
		case *mediav1.IngestMediaRequest_Open:
			if live != nil {
				return status.Error(codes.InvalidArgument, "stream already opened")
			}
			open := payload.Open
			if open.GetChannelSlug() == "" {
				return status.Error(codes.InvalidArgument, "channel_slug is required")
			}
			slug = open.GetChannelSlug()

			live, err = s.opts.NewStream(open)
			if err != nil {
				s.opts.Log.Error("could not create session", "error", err, "channel", slug)
				return status.Error(codes.Internal, "could not start transcode")
			}
			if err := live.Start(ctx); err != nil {
				s.opts.Log.Error("could not start session", "error", err, "channel", slug)
				return status.Error(codes.Internal, "could not start transcode")
			}
			s.opts.Log.Info("transcoding", "channel", slug, "session", open.GetSessionId(),
				"ingest_node", open.GetIngestNode())

		case *mediav1.IngestMediaRequest_Frame:
			if live == nil {
				return status.Error(codes.FailedPrecondition, "media before open")
			}
			f := payload.Frame
			kind, ok := tagType(f.GetKind())
			if !ok {
				// An unknown kind is a contract mismatch, not a reason
				// to end a broadcast. Skip it and keep going.
				s.opts.Log.Warn("unknown frame kind", "kind", f.GetKind(), "channel", slug)
				continue
			}
			if err := live.Write(kind, f.GetTimestampMs(), f.GetPayload()); err != nil {
				s.opts.Log.Error("could not write frame", "error", err, "channel", slug)
				return status.Error(codes.Internal, "transcode failed")
			}

		default:
			return status.Error(codes.InvalidArgument, "empty payload")
		}
	}

	if live == nil {
		return status.Error(codes.FailedPrecondition, "stream closed without opening")
	}

	summary, err := live.Close(context.WithoutCancel(ctx))
	live = nil // the deferred Close has nothing left to do
	if err != nil {
		s.opts.Log.Warn("session close reported an error", "error", err, "channel", slug)
	}

	return stream.SendAndClose(&mediav1.IngestMediaResponse{
		Renditions:       summary.Renditions,
		FramesReceived:   summary.FramesReceived,
		SegmentsUploaded: summary.SegmentsUploaded,
		EncoderRestarts:  summary.EncoderRestarts,
		PlaybackUrl:      summary.PlaybackURL,
	})
}

// tagType maps the wire enum to FLV's tag types. The only place the two
// vocabularies meet.
func tagType(k mediav1.FrameKind) (flv.TagType, bool) {
	switch k {
	case mediav1.FrameKind_FRAME_KIND_AUDIO:
		return flv.TagAudio, true
	case mediav1.FrameKind_FRAME_KIND_VIDEO:
		return flv.TagVideo, true
	case mediav1.FrameKind_FRAME_KIND_METADATA:
		return flv.TagScript, true
	default:
		return 0, false
	}
}
