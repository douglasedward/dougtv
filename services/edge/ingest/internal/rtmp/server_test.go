package rtmp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/amf"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/auth"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/pipeline"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/session"
)

// --- test doubles -----------------------------------------------------

type fakeAuth struct {
	mu sync.Mutex

	validate        func(string) (auth.Channel, error)
	started         []string
	ended           []session.EndReason
	endedRenditions [][]string
	sessionID       string
	startErr        error
}

func (f *fakeAuth) ValidateStreamKey(_ context.Context, key string) (auth.Channel, error) {
	return f.validate(key)
}

func (f *fakeAuth) StartSession(_ context.Context, channelID, _ string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started = append(f.started, channelID)
	if f.startErr != nil {
		return "", f.startErr
	}
	return f.sessionID, nil
}

func (f *fakeAuth) EndSession(_ context.Context, _ string, reason session.EndReason, renditions []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ended = append(f.ended, reason)
	f.endedRenditions = append(f.endedRenditions, renditions)
	return nil
}

func (f *fakeAuth) startCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.started)
}

func (f *fakeAuth) endReasons() []session.EndReason {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]session.EndReason(nil), f.ended...)
}

type collectSink struct {
	mu     sync.Mutex
	frames []pipeline.Frame
}

func (s *collectSink) Write(_ context.Context, f pipeline.Frame) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frames = append(s.frames, f)
	return nil
}

func (s *collectSink) Close(context.Context) error { return nil }

func (s *collectSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.frames)
}

// Renditions makes collectSink satisfy the optional reporter interface
// finish looks for, so the happy-path test can assert the plumbing
// carries them through to EndSession.
func (s *collectSink) Renditions() []string { return []string{"1080p", "720p"} }

// --- a minimal RTMP client, enough to publish -------------------------

type testClient struct {
	t    *testing.T
	conn net.Conn
	w    *ChunkWriter
	r    *ChunkReader
}

func dial(t *testing.T, addr string) *testClient {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	if err := c.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}

	// Client handshake: C0+C1, read S0+S1+S2, send C2.
	c0c1 := make([]byte, 1+HandshakeSize)
	c0c1[0] = 0x03
	for i := 1; i < len(c0c1); i++ {
		c0c1[i] = byte(i)
	}
	if _, err := c.Write(c0c1); err != nil {
		t.Fatalf("write C0+C1: %v", err)
	}

	s0s1s2 := make([]byte, 1+HandshakeSize*2)
	if _, err := io.ReadFull(c, s0s1s2); err != nil {
		t.Fatalf("read S0+S1+S2: %v", err)
	}
	if s0s1s2[0] != 0x03 {
		t.Fatalf("S0 = %d, want 3", s0s1s2[0])
	}
	if !bytes.Equal(s0s1s2[1+HandshakeSize:], c0c1[1:]) {
		t.Fatal("S2 did not echo C1")
	}
	if _, err := c.Write(s0s1s2[1 : 1+HandshakeSize]); err != nil {
		t.Fatalf("write C2: %v", err)
	}

	return &testClient{t: t, conn: c, w: NewChunkWriter(c), r: NewChunkReader(c)}
}

func (tc *testClient) command(values ...amf.Value) {
	tc.t.Helper()
	payload, err := amf.Encode(nil, values...)
	if err != nil {
		tc.t.Fatalf("encode: %v", err)
	}
	if err := tc.w.WriteMessage(3, Message{TypeID: MsgCommandAMF0, Payload: payload}); err != nil {
		tc.t.Fatalf("write command: %v", err)
	}
}

// awaitStatus reads until it sees an onStatus or _error with the given
// code, so tests do not depend on how many control messages precede it.
func (tc *testClient) awaitStatus(code string) bool {
	tc.t.Helper()
	deadline := time.Now().Add(3 * time.Second)

	for time.Now().Before(deadline) {
		msg, err := tc.r.ReadMessage()
		if err != nil {
			return false
		}
		if msg.TypeID == MsgSetChunkSize && len(msg.Payload) >= 4 {
			size := uint32(msg.Payload[0])<<24 | uint32(msg.Payload[1])<<16 |
				uint32(msg.Payload[2])<<8 | uint32(msg.Payload[3])
			if err := tc.r.SetChunkSize(size); err != nil {
				tc.t.Fatalf("set chunk size: %v", err)
			}
			continue
		}
		if msg.TypeID != MsgCommandAMF0 {
			continue
		}
		values, err := amf.Decode(msg.Payload)
		if err != nil || len(values) < 4 {
			continue
		}
		if info, ok := values[3].(amf.Object); ok && info.String("code") == code {
			return true
		}
	}
	return false
}

func (tc *testClient) publish(key string) {
	tc.t.Helper()
	tc.command("connect", float64(1), amf.Object{{Key: "app", Value: "live"}})
	tc.command("createStream", float64(2), nil)
	tc.command("publish", float64(3), nil, key, "live")
}

func (tc *testClient) sendVideo(keyframe bool, timestamp uint32) {
	tc.t.Helper()
	first := byte(0x27)
	if keyframe {
		first = 0x17
	}
	if err := tc.w.WriteMessage(6, Message{
		TypeID:    MsgVideo,
		StreamID:  1,
		Timestamp: timestamp,
		Payload:   []byte{first, 0x01, 0x00, 0x00, 0x00},
	}); err != nil {
		tc.t.Fatalf("write video: %v", err)
	}
}

// --- tests ------------------------------------------------------------

func startServer(t *testing.T, a *fakeAuth, sink pipeline.Sink) *Server {
	t.Helper()

	srv := NewServer(Options{
		Addr:               "127.0.0.1:0",
		Auth:               a,
		NewSink:            func(*session.Session) pipeline.Sink { return sink },
		BufferFrames:       64,
		IngestNode:         "test-node",
		IdleTimeout:        3 * time.Second,
		PublishReadTimeout: 3 * time.Second,
		Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err := srv.Listen(); err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return srv
}

func TestPublishHappyPath(t *testing.T) {
	a := &fakeAuth{
		sessionID: "sess-123",
		validate: func(key string) (auth.Channel, error) {
			if key != "dtv_good" {
				return auth.Channel{}, auth.ErrInvalidKey
			}
			return auth.Channel{ID: "chan-1", Slug: "douglas"}, nil
		},
	}
	sink := &collectSink{}
	srv := startServer(t, a, sink)

	tc := dial(t, srv.Addr())
	tc.publish("dtv_good")

	if !tc.awaitStatus("NetStream.Publish.Start") {
		t.Fatal("never received NetStream.Publish.Start")
	}

	tc.sendVideo(true, 0)
	tc.sendVideo(false, 33)
	time.Sleep(200 * time.Millisecond)

	if sink.count() != 2 {
		t.Errorf("sink received %d frames, want 2", sink.count())
	}

	if a.startCount() != 1 {
		t.Errorf("StartSession called %d times, want 1", a.startCount())
	}

	_ = tc.conn.Close()
	time.Sleep(300 * time.Millisecond)

	reasons := a.endReasons()
	if len(reasons) != 1 {
		t.Fatalf("EndSession called %d times, want 1", len(reasons))
	}
	if reasons[0] != session.EndPublisherDisconnected {
		t.Errorf("end reason = %s, want %s", reasons[0], session.EndPublisherDisconnected)
	}
	if got := a.endedRenditions[0]; len(got) != 2 || got[0] != "1080p" {
		t.Errorf("EndSession renditions = %v, want [1080p 720p] from the sink", got)
	}
}

// The failure direction the spec is most specific about.
func TestPublishFailsClosedWhenControlIsDown(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
	}{
		{"invalid key", auth.ErrInvalidKey},
		{"control unavailable", auth.ErrUnavailable},
		{"breaker open", auth.ErrBreakerOpen},
	} {
		t.Run(tt.name, func(t *testing.T) {
			a := &fakeAuth{validate: func(string) (auth.Channel, error) { return auth.Channel{}, tt.err }}
			sink := &collectSink{}
			srv := startServer(t, a, sink)

			tc := dial(t, srv.Addr())
			tc.publish("dtv_whatever")

			if !tc.awaitStatus("NetStream.Publish.BadName") {
				t.Fatal("expected the publish to be rejected")
			}

			// Media sent anyway must go nowhere.
			tc.sendVideo(true, 0)
			time.Sleep(200 * time.Millisecond)

			if sink.count() != 0 {
				t.Errorf("sink received %d frames after a rejected publish, want 0", sink.count())
			}
			if a.startCount() != 0 {
				t.Errorf("StartSession called %d times for a rejected publish, want 0", a.startCount())
			}
		})
	}
}

// Session bookkeeping fails open — the broadcast survives a control
// outage that happens after validation succeeded.
func TestPublishSurvivesStartSessionFailure(t *testing.T) {
	a := &fakeAuth{
		startErr: errors.New("control down"),
		validate: func(string) (auth.Channel, error) {
			return auth.Channel{ID: "chan-1", Slug: "douglas"}, nil
		},
	}
	sink := &collectSink{}
	srv := startServer(t, a, sink)

	tc := dial(t, srv.Addr())
	tc.publish("dtv_good")

	if !tc.awaitStatus("NetStream.Publish.Start") {
		t.Fatal("a failed StartSession ended the broadcast; it must fail open")
	}

	tc.sendVideo(true, 0)
	time.Sleep(200 * time.Millisecond)
	if sink.count() != 1 {
		t.Errorf("sink received %d frames, want 1", sink.count())
	}
}

func TestShutdownRefusesNewPublishers(t *testing.T) {
	a := &fakeAuth{
		sessionID: "sess-1",
		validate: func(string) (auth.Channel, error) {
			return auth.Channel{ID: "chan-1", Slug: "douglas"}, nil
		},
	}
	srv := startServer(t, a, &collectSink{})
	addr := srv.Addr()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	if _, err := net.Dial("tcp", addr); err == nil {
		t.Fatal("listener still accepting after shutdown")
	}
}

func TestIdleConnectionIsClosed(t *testing.T) {
	a := &fakeAuth{validate: func(string) (auth.Channel, error) { return auth.Channel{}, auth.ErrInvalidKey }}

	srv := NewServer(Options{
		Addr:               "127.0.0.1:0",
		Auth:               a,
		BufferFrames:       8,
		IngestNode:         "test-node",
		IdleTimeout:        300 * time.Millisecond,
		PublishReadTimeout: 300 * time.Millisecond,
		Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err := srv.Listen(); err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})

	c, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	// Connect and then say nothing at all.
	if err := c.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1)
	if _, err := c.Read(buf); err == nil {
		t.Fatal("expected the server to hang up on an idle connection")
	}
}
