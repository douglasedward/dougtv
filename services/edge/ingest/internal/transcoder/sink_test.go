package transcoder_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	mediav1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/media/v1"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/pipeline"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/transcoder"
)

// fakeClientStream implements the client side of IngestMedia. Only the
// methods the sink uses are real; the rest come from the embedded
// interface and would panic if called, which is the point.
type fakeClientStream struct {
	mediav1.MediaService_IngestMediaClient

	mu       sync.Mutex
	sent     []*mediav1.IngestMediaRequest
	sendErr  error
	closeRes *mediav1.IngestMediaResponse
	closeErr error
}

func (f *fakeClientStream) Send(m *mediav1.IngestMediaRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sendErr != nil {
		return f.sendErr
	}
	f.sent = append(f.sent, m)
	return nil
}

func (f *fakeClientStream) CloseAndRecv() (*mediav1.IngestMediaResponse, error) {
	if f.closeErr != nil {
		return nil, f.closeErr
	}
	if f.closeRes != nil {
		return f.closeRes, nil
	}
	return &mediav1.IngestMediaResponse{Renditions: []string{"1080p", "720p", "480p"}}, nil
}

func (f *fakeClientStream) messages() []*mediav1.IngestMediaRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*mediav1.IngestMediaRequest(nil), f.sent...)
}

// fakeClient hands out streams in a scripted order.
type fakeClient struct {
	mediav1.MediaServiceClient

	mu      sync.Mutex
	streams []*fakeClientStream
	opened  int
	openErr error
}

func (c *fakeClient) IngestMedia(context.Context, ...grpc.CallOption) (mediav1.MediaService_IngestMediaClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.openErr != nil {
		return nil, c.openErr
	}
	if c.opened >= len(c.streams) {
		return nil, errors.New("no more scripted streams")
	}
	s := c.streams[c.opened]
	c.opened++
	return s, nil
}

func (c *fakeClient) openCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opened
}

func newSink(client mediav1.MediaServiceClient) *transcoder.Sink {
	return transcoder.NewSink(transcoder.Options{
		Client: client,
		Open: &mediav1.StreamOpen{
			SessionId: "sess-1", ChannelId: "chan-1", ChannelSlug: "demo", IngestNode: "node-1",
		},
		ConnectTimeout: 100 * time.Millisecond,
		RetryWindow:    100 * time.Millisecond,
		Log:            slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func videoFrame(keyframe bool, body []byte) pipeline.Frame {
	return pipeline.Frame{Kind: pipeline.KindVideo, Timestamp: 10, Keyframe: keyframe, Payload: body}
}

func TestFirstWriteOpensTheStreamWithMetadata(t *testing.T) {
	stream := &fakeClientStream{}
	client := &fakeClient{streams: []*fakeClientStream{stream}}
	s := newSink(client)

	if err := s.Write(context.Background(), videoFrame(true, []byte{0x17, 0x01})); err != nil {
		t.Fatalf("Write() error = %v", err)
	}

	msgs := stream.messages()
	if len(msgs) != 2 {
		t.Fatalf("sent %d messages, want open + frame", len(msgs))
	}
	open := msgs[0].GetOpen()
	if open == nil {
		t.Fatal("the first message was not the open")
	}
	if open.GetChannelSlug() != "demo" || open.GetSessionId() != "sess-1" {
		t.Errorf("open = %+v", open)
	}
	if msgs[1].GetFrame().GetKind() != mediav1.FrameKind_FRAME_KIND_VIDEO {
		t.Errorf("frame kind = %v", msgs[1].GetFrame().GetKind())
	}
	if !msgs[1].GetFrame().GetKeyframe() {
		t.Error("the keyframe flag was not carried through")
	}
}

func TestASendFailureReconnectsOnceAndReplaysHeaders(t *testing.T) {
	broken := &fakeClientStream{}
	fresh := &fakeClientStream{}
	client := &fakeClient{streams: []*fakeClientStream{broken, fresh}}
	s := newSink(client)

	ctx := context.Background()
	// Sequence headers first, exactly as a publisher sends them.
	if err := s.Write(ctx, pipeline.Frame{Kind: pipeline.KindMetadata, Payload: []byte("onMetaData")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(ctx, videoFrame(true, []byte{0x17, 0x00, 0x01})); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(ctx, pipeline.Frame{Kind: pipeline.KindAudio, Payload: []byte{0xAF, 0x00, 0x12}}); err != nil {
		t.Fatal(err)
	}

	broken.mu.Lock()
	broken.sendErr = errors.New("transport is closing")
	broken.mu.Unlock()

	if err := s.Write(ctx, videoFrame(false, []byte{0x27, 0x01})); err != nil {
		t.Fatalf("Write() after a break error = %v — the first failure must be retried", err)
	}
	if client.openCount() != 2 {
		t.Fatalf("streams opened = %d, want 2", client.openCount())
	}

	msgs := fresh.messages()
	if msgs[0].GetOpen() == nil {
		t.Fatal("the reconnected stream did not open")
	}
	// A fresh transcoder session means a fresh ffmpeg. Without the
	// replayed headers it produces nothing and reports no error.
	var kinds []mediav1.FrameKind
	for _, m := range msgs[1:] {
		kinds = append(kinds, m.GetFrame().GetKind())
	}
	want := []mediav1.FrameKind{
		mediav1.FrameKind_FRAME_KIND_METADATA,
		mediav1.FrameKind_FRAME_KIND_VIDEO,
		mediav1.FrameKind_FRAME_KIND_AUDIO,
		mediav1.FrameKind_FRAME_KIND_VIDEO, // the frame that triggered the retry
	}
	if len(kinds) != len(want) {
		t.Fatalf("replayed %v, want %v", kinds, want)
	}
	for i := range want {
		if kinds[i] != want[i] {
			t.Fatalf("replayed %v, want %v", kinds, want)
		}
	}
}

func TestASecondFailureFailsClosed(t *testing.T) {
	first := &fakeClientStream{sendErr: errors.New("gone")}
	second := &fakeClientStream{sendErr: errors.New("still gone")}
	client := &fakeClient{streams: []*fakeClientStream{first, second}}
	s := newSink(client)

	err := s.Write(context.Background(), videoFrame(true, []byte{0x17, 0x01}))
	if err == nil {
		t.Fatal("Write() succeeded despite both attempts failing")
	}
	// The pipeline records this, conn.run sees pipe.Err(), and the RTMP
	// session ends with downstream_failure. Buffering through an
	// outage would accumulate frames nobody will watch.
	if !errors.Is(err, transcoder.ErrDownstream) {
		t.Fatalf("error = %v, want ErrDownstream", err)
	}
}

func TestRetryHappensOncePerSession(t *testing.T) {
	first := &fakeClientStream{}
	second := &fakeClientStream{}
	client := &fakeClient{streams: []*fakeClientStream{first, second}}
	s := newSink(client)

	ctx := context.Background()
	if err := s.Write(ctx, videoFrame(true, []byte{0x17, 0x00})); err != nil {
		t.Fatal(err)
	}

	first.mu.Lock()
	first.sendErr = errors.New("break one")
	first.mu.Unlock()
	if err := s.Write(ctx, videoFrame(false, []byte{0x27, 0x01})); err != nil {
		t.Fatalf("the first break should have been retried: %v", err)
	}

	second.mu.Lock()
	second.sendErr = errors.New("break two")
	second.mu.Unlock()
	// A stream that breaks repeatedly is not a blip. Retrying forever
	// would hide a broken transcoder behind a stuttering broadcast.
	if err := s.Write(ctx, videoFrame(false, []byte{0x27, 0x01})); err == nil {
		t.Fatal("a second break was retried; the budget is one per session")
	}
}

func TestOpenFailureFailsClosed(t *testing.T) {
	client := &fakeClient{openErr: errors.New("connection refused")}
	s := newSink(client)

	if err := s.Write(context.Background(), videoFrame(true, []byte{0x17})); err == nil {
		t.Fatal("Write() succeeded with no transcoder to write to")
	}
}

func TestCloseReturnsTheSummary(t *testing.T) {
	stream := &fakeClientStream{closeRes: &mediav1.IngestMediaResponse{
		Renditions:  []string{"1080p", "720p"},
		PlaybackUrl: "http://localhost:9000/dougtv-hls/live/demo/master.m3u8",
	}}
	client := &fakeClient{streams: []*fakeClientStream{stream}}
	s := newSink(client)

	ctx := context.Background()
	if err := s.Write(ctx, videoFrame(true, []byte{0x17})); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	if got := s.Renditions(); len(got) != 2 || got[0] != "1080p" {
		t.Fatalf("Renditions() = %v", got)
	}
}

func TestCloseWithoutAStreamIsHarmless(t *testing.T) {
	client := &fakeClient{}
	s := newSink(client)

	// A publish that was rejected, or one that never sent a frame,
	// still reaches Close through the pipeline's teardown.
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if got := s.Renditions(); len(got) != 0 {
		t.Fatalf("Renditions() = %v, want empty", got)
	}
}
