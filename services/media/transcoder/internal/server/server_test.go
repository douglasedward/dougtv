package server_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/douglasedward/dougtv/packages/go/flv"
	mediav1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/media/v1"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/server"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/session"
)

// fakeStream is a MediaService_IngestMediaServer that replays a
// scripted sequence of messages. No network, no bufconn — the interface
// is small enough to implement.
type fakeStream struct {
	mediav1.MediaService_IngestMediaServer

	msgs []*mediav1.IngestMediaRequest
	i    int
	sent *mediav1.IngestMediaResponse
	err  error
}

func (f *fakeStream) Recv() (*mediav1.IngestMediaRequest, error) {
	if f.err != nil {
		return nil, f.err
	}
	if f.i >= len(f.msgs) {
		return nil, io.EOF
	}
	m := f.msgs[f.i]
	f.i++
	return m, nil
}

func (f *fakeStream) SendAndClose(res *mediav1.IngestMediaResponse) error {
	f.sent = res
	return nil
}

func (f *fakeStream) Context() context.Context { return context.Background() }

type recordedWrite struct {
	kind flv.TagType
	ts   uint32
	body []byte
}

type fakeSession struct {
	started  bool
	closed   bool
	writes   []recordedWrite
	writeErr error
}

func (s *fakeSession) Start(context.Context) error { s.started = true; return nil }

func (s *fakeSession) Write(kind flv.TagType, ts uint32, body []byte) error {
	if s.writeErr != nil {
		return s.writeErr
	}
	s.writes = append(s.writes, recordedWrite{kind, ts, body})
	return nil
}

func (s *fakeSession) Close(context.Context) (session.Summary, error) {
	s.closed = true
	return session.Summary{
		Renditions:     []string{"1080p", "720p", "480p"},
		FramesReceived: uint64(len(s.writes)),
		PlaybackURL:    "http://localhost:9000/dougtv-hls/live/demo/master.m3u8",
	}, nil
}

func open(slug string) *mediav1.IngestMediaRequest {
	return &mediav1.IngestMediaRequest{
		Payload: &mediav1.IngestMediaRequest_Open{
			Open: &mediav1.StreamOpen{SessionId: "sess-1", ChannelSlug: slug, ChannelId: "chan-1"},
		},
	}
}

func frame(kind mediav1.FrameKind, ts uint32, body []byte) *mediav1.IngestMediaRequest {
	return &mediav1.IngestMediaRequest{
		Payload: &mediav1.IngestMediaRequest_Frame{
			Frame: &mediav1.MediaFrame{Kind: kind, TimestampMs: ts, Payload: body},
		},
	}
}

func newServer(sess *fakeSession) *server.Server {
	return server.New(server.Options{
		NewStream: func(*mediav1.StreamOpen) (server.Stream, error) { return sess, nil },
		Log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func TestIngestMediaForwardsFrames(t *testing.T) {
	sess := &fakeSession{}
	stream := &fakeStream{msgs: []*mediav1.IngestMediaRequest{
		open("demo"),
		frame(mediav1.FrameKind_FRAME_KIND_METADATA, 0, []byte("onMetaData")),
		frame(mediav1.FrameKind_FRAME_KIND_VIDEO, 10, []byte{0x17, 0x00}),
		frame(mediav1.FrameKind_FRAME_KIND_AUDIO, 20, []byte{0xAF, 0x00}),
	}}

	if err := newServer(sess).IngestMedia(stream); err != nil {
		t.Fatalf("IngestMedia() error = %v", err)
	}

	if !sess.started {
		t.Error("the session was never started")
	}
	if len(sess.writes) != 3 {
		t.Fatalf("forwarded %d frames, want 3", len(sess.writes))
	}
	// The FLV tag types are what the encoder needs; the proto enum is
	// what the wire carries. This mapping is the only place they meet.
	wantKinds := []flv.TagType{flv.TagScript, flv.TagVideo, flv.TagAudio}
	for i, want := range wantKinds {
		if sess.writes[i].kind != want {
			t.Errorf("write %d kind = %d, want %d", i, sess.writes[i].kind, want)
		}
	}
	if sess.writes[1].ts != 10 {
		t.Errorf("timestamp = %d, want 10", sess.writes[1].ts)
	}
}

func TestIngestMediaReturnsTheSummary(t *testing.T) {
	sess := &fakeSession{}
	stream := &fakeStream{msgs: []*mediav1.IngestMediaRequest{
		open("demo"),
		frame(mediav1.FrameKind_FRAME_KIND_VIDEO, 1, []byte{0x17}),
	}}

	if err := newServer(sess).IngestMedia(stream); err != nil {
		t.Fatalf("IngestMedia() error = %v", err)
	}
	if !sess.closed {
		t.Error("the session was not closed when the stream ended")
	}
	if stream.sent == nil {
		t.Fatal("no summary was returned")
	}
	if len(stream.sent.GetRenditions()) != 3 {
		t.Errorf("renditions = %v, want three", stream.sent.GetRenditions())
	}
	if stream.sent.GetPlaybackUrl() == "" {
		t.Error("the summary carries no playback URL")
	}
}

func TestFirstMessageMustBeOpen(t *testing.T) {
	sess := &fakeSession{}
	stream := &fakeStream{msgs: []*mediav1.IngestMediaRequest{
		frame(mediav1.FrameKind_FRAME_KIND_VIDEO, 1, []byte{0x17}),
	}}

	err := newServer(sess).IngestMedia(stream)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("code = %s, want FailedPrecondition", status.Code(err))
	}
	if sess.started {
		t.Error("a session was created for a stream that never opened")
	}
}

func TestSecondOpenIsRefused(t *testing.T) {
	sess := &fakeSession{}
	stream := &fakeStream{msgs: []*mediav1.IngestMediaRequest{open("demo"), open("demo")}}

	err := newServer(sess).IngestMedia(stream)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %s, want InvalidArgument", status.Code(err))
	}
	if !sess.closed {
		t.Error("the session was left running after the stream was refused")
	}
}

func TestOpenWithoutASlugIsRefused(t *testing.T) {
	sess := &fakeSession{}
	stream := &fakeStream{msgs: []*mediav1.IngestMediaRequest{
		{Payload: &mediav1.IngestMediaRequest_Open{Open: &mediav1.StreamOpen{SessionId: "s"}}},
	}}

	// The slug is what the playback URL is built from. Without it there
	// is nowhere for the output to go.
	err := newServer(sess).IngestMedia(stream)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %s, want InvalidArgument", status.Code(err))
	}
}

func TestAWriteFailureEndsTheStream(t *testing.T) {
	sess := &fakeSession{writeErr: errors.New("encoder gone")}
	stream := &fakeStream{msgs: []*mediav1.IngestMediaRequest{
		open("demo"),
		frame(mediav1.FrameKind_FRAME_KIND_VIDEO, 1, []byte{0x17}),
	}}

	err := newServer(sess).IngestMedia(stream)
	if status.Code(err) != codes.Internal {
		t.Fatalf("code = %s, want Internal", status.Code(err))
	}
	// ingest treats this as its downstream failing and terminates the
	// RTMP session — spec §3.4, fail closed.
	if !sess.closed {
		t.Error("the session was not closed after a write failure")
	}
}
