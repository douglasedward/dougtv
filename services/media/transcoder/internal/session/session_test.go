package session_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/packages/go/flv"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/encoder"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/session"
)

// fakeEncoder records everything written to it, standing in for ffmpeg.
type fakeEncoder struct {
	mu      sync.Mutex
	written bytes.Buffer
	closed  bool
	exit    chan error
	once    sync.Once
}

func newFakeEncoder() *fakeEncoder { return &fakeEncoder{exit: make(chan error, 1)} }

func (f *fakeEncoder) Write(b []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.written.Write(b)
}

func (f *fakeEncoder) CloseInput() error {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	f.once.Do(func() { f.exit <- nil; close(f.exit) })
	return nil
}

func (f *fakeEncoder) Wait() error { return <-f.exit }

func (f *fakeEncoder) Kill() error {
	f.once.Do(func() { f.exit <- nil; close(f.exit) })
	return nil
}

func (f *fakeEncoder) bytesWritten() []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]byte(nil), f.written.Bytes()...)
}

type noopUploader struct{}

func (noopUploader) PutFile(context.Context, string, string, string) error { return nil }

func newSession(t *testing.T, enc **fakeEncoder) *session.Session {
	t.Helper()
	s, err := session.New(session.Options{
		ID:              "sess-1",
		ChannelSlug:     "demo",
		WorkRoot:        t.TempDir(),
		Ladder:          encoder.DefaultLadder(),
		SegmentDuration: 2 * time.Second,
		ListSize:        3,
		StallTimeout:    time.Hour, // the watchdog is Task 6's subject, not this one's
		RestartBackoff:  time.Millisecond,
		MaxRestarts:     2,
		Uploader:        noopUploader{},
		PollInterval:    50 * time.Millisecond,
		Bucket:          "dougtv-hls",
		PublicBaseURL:   "http://localhost:9000",
		StartEncoder: func(context.Context, int) (encoder.Process, error) {
			e := newFakeEncoder()
			*enc = e
			return e, nil
		},
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return s
}

func TestNewCreatesOneDirectoryPerRendition(t *testing.T) {
	root := t.TempDir()
	s, err := session.New(session.Options{
		ID: "sess-1", ChannelSlug: "demo", WorkRoot: root,
		Ladder: encoder.DefaultLadder(), SegmentDuration: 2 * time.Second, ListSize: 3,
		Uploader: noopUploader{}, Bucket: "dougtv-hls", PublicBaseURL: "http://localhost:9000",
		StartEncoder: func(context.Context, int) (encoder.Process, error) { return newFakeEncoder(), nil },
		Log:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { _, _ = s.Close(context.Background()) })

	for _, name := range []string{"1080p", "720p", "480p"} {
		// ffmpeg will not create the variant directories itself; a
		// missing one makes it fail on the first segment, minutes into
		// a broadcast that looked fine.
		if _, err := os.Stat(filepath.Join(s.Dir(), name)); err != nil {
			t.Errorf("rendition directory %s: %v", name, err)
		}
	}
}

func TestStartWritesTheFLVHeaderFirst(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	t.Cleanup(func() { _, _ = s.Close(context.Background()) })

	got := enc.bytesWritten()
	if !bytes.HasPrefix(got, flv.FileHeader(true, true)) {
		t.Fatalf("first bytes = %v, want the FLV file header", got[:min(13, len(got))])
	}
}

func TestWriteEncodesTags(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = s.Close(context.Background()) })

	body := []byte{0x17, 0x01, 0xAA, 0xBB}
	if err := s.Write(flv.TagVideo, 1234, body); err != nil {
		t.Fatalf("Write() error = %v", err)
	}

	want := flv.Tag(flv.TagVideo, 1234, body)
	if !bytes.Contains(enc.bytesWritten(), want) {
		t.Fatal("the encoded tag did not reach the encoder")
	}
}

func TestPreludeCarriesTheHeaderAndTheSequenceHeaders(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = s.Close(context.Background()) })

	videoConfig := []byte{0x17, 0x00, 0x01, 0x02}
	audioConfig := []byte{0xAF, 0x00, 0x12, 0x10}
	if err := s.Write(flv.TagVideo, 0, videoConfig); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(flv.TagAudio, 0, audioConfig); err != nil {
		t.Fatal(err)
	}

	prelude := s.Prelude()
	// A restarted ffmpeg reads a brand-new stream. Codec configuration
	// with no container in front of it makes it exit immediately.
	if !bytes.HasPrefix(prelude, flv.FileHeader(true, true)) {
		t.Error("prelude does not start with the FLV file header")
	}
	if !bytes.Contains(prelude, flv.Tag(flv.TagVideo, 0, videoConfig)) {
		t.Error("prelude is missing the video sequence header")
	}
	if !bytes.Contains(prelude, flv.Tag(flv.TagAudio, 0, audioConfig)) {
		t.Error("prelude is missing the audio sequence header")
	}
}

func TestCloseSummarisesTheSession(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(flv.TagVideo, 1, []byte{0x17, 0x01}); err != nil {
		t.Fatal(err)
	}

	summary, err := s.Close(ctx)
	if err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	if len(summary.Renditions) != 3 || summary.Renditions[0] != "1080p" {
		t.Errorf("Renditions = %v, want the three ladder names", summary.Renditions)
	}
	if summary.FramesReceived != 1 {
		t.Errorf("FramesReceived = %d, want 1", summary.FramesReceived)
	}
	if summary.PlaybackURL != "http://localhost:9000/dougtv-hls/live/demo/master.m3u8" {
		t.Errorf("PlaybackURL = %q", summary.PlaybackURL)
	}
	if !enc.closed {
		t.Error("Close() did not close the encoder's stdin, so its final segment was never flushed")
	}
}

func TestCloseRemovesTheWorkingDirectory(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)
	dir := s.Dir()

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// A pod that leaks a directory per broadcast fills its emptyDir and
	// starts failing days later, for reasons nobody connects to this.
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("work directory still exists after Close(): %v", err)
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	// Both the RPC's end and the server's shutdown can reach Close.
	if _, err := s.Close(ctx); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
}

func TestWriteAfterCloseIsRefused(t *testing.T) {
	var enc *fakeEncoder
	s := newSession(t, &enc)

	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(flv.TagVideo, 1, []byte{0x17}); err == nil {
		t.Fatal("Write() succeeded after Close()")
	}
}

func TestNextSegmentNumberContinuesAfterARestart(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "1080p"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"seg_00000.ts", "seg_00001.ts", "seg_00007.ts"} {
		if err := os.WriteFile(filepath.Join(dir, "1080p", name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	// Reusing numbers overwrites segments a player may still be
	// fetching, which shows up as a corrupted frame rather than a 404.
	if got := session.NextSegmentNumber(dir, "1080p"); got != 8 {
		t.Fatalf("NextSegmentNumber = %d, want 8", got)
	}
	if got := session.NextSegmentNumber(dir, "720p"); got != 0 {
		t.Fatalf("NextSegmentNumber on an empty rendition = %d, want 0", got)
	}
}
