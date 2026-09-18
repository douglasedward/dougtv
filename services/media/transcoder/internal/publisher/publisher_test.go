package publisher_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/publisher"
)

type recordingUploader struct {
	mu   sync.Mutex
	keys []string
	fail error
}

func (u *recordingUploader) PutFile(_ context.Context, key, _, _ string) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.fail != nil {
		return u.fail
	}
	u.keys = append(u.keys, key)
	return nil
}

func (u *recordingUploader) uploaded() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.keys...)
}

func write(t *testing.T, dir, rel, content string) string {
	t.Helper()
	full := filepath.Join(dir, rel)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return full
}

func newPublisher(dir string, up publisher.Uploader) *publisher.Publisher {
	return publisher.New(publisher.Options{
		Dir:      dir,
		Prefix:   "live/demo",
		Uploader: up,
		Interval: 10 * time.Millisecond,
		Log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func indexOf(keys []string, suffix string) int {
	for i, k := range keys {
		if strings.HasSuffix(k, suffix) {
			return i
		}
	}
	return -1
}

func TestSegmentsUploadBeforeTheirPlaylist(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "1080p/seg_00001.ts", "segment bytes")
	write(t, dir, "1080p/index.m3u8", "#EXTM3U")
	write(t, dir, "master.m3u8", "#EXTM3U")

	up := &recordingUploader{}
	if err := newPublisher(dir, up).Sync(context.Background()); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}

	keys := up.uploaded()
	seg, media, master := indexOf(keys, "seg_00001.ts"), indexOf(keys, "1080p/index.m3u8"), indexOf(keys, "master.m3u8")
	if seg < 0 || media < 0 || master < 0 {
		t.Fatalf("not everything was uploaded: %v", keys)
	}
	// Publishing a playlist that names a segment nobody can fetch yet
	// is a 404 on the live edge — the deterministic bug that looks
	// intermittent.
	if !(seg < media && media < master) {
		t.Fatalf("upload order was %v, want segment, then media playlist, then master", keys)
	}
}

func TestKeysAreNamespacedByPrefix(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "720p/seg_00002.ts", "x")

	up := &recordingUploader{}
	if err := newPublisher(dir, up).Sync(context.Background()); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}

	if got := up.uploaded()[0]; got != "live/demo/720p/seg_00002.ts" {
		t.Fatalf("key = %q, want live/demo/720p/seg_00002.ts", got)
	}
}

func TestPartialFilesAreSkipped(t *testing.T) {
	dir := t.TempDir()
	// ffmpeg's temp_file flag writes this and renames on completion.
	// Uploading it produces a truncated segment the player cannot
	// decode, and a rename later means it is never corrected.
	write(t, dir, "1080p/seg_00003.ts.tmp", "half a segment")

	up := &recordingUploader{}
	if err := newPublisher(dir, up).Sync(context.Background()); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}
	if len(up.uploaded()) != 0 {
		t.Fatalf("uploaded %v, want nothing — the file was still being written", up.uploaded())
	}
}

func TestSegmentsUploadOnce(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "1080p/seg_00001.ts", "segment bytes")

	up := &recordingUploader{}
	p := newPublisher(dir, up)
	for i := 0; i < 3; i++ {
		if err := p.Sync(context.Background()); err != nil {
			t.Fatalf("Sync() error = %v", err)
		}
	}
	if got := len(up.uploaded()); got != 1 {
		t.Fatalf("uploaded %d times, want 1 — a segment's bytes never change", got)
	}
	if p.Uploaded() != 1 {
		t.Fatalf("Uploaded() = %d, want 1", p.Uploaded())
	}
}

func TestPlaylistsReuploadWhenTheyChange(t *testing.T) {
	dir := t.TempDir()
	path := write(t, dir, "1080p/index.m3u8", "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:0\n")

	up := &recordingUploader{}
	p := newPublisher(dir, up)
	if err := p.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	// A live playlist is rewritten every segment; treating it like a
	// segment would freeze the stream at whatever it said first.
	if err := os.WriteFile(path, []byte("#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := p.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	if got := len(up.uploaded()); got != 2 {
		t.Fatalf("playlist uploaded %d times, want 2", got)
	}
}

func TestProgressCountsFilesNotUploads(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "1080p/seg_00001.ts", "a")
	write(t, dir, "720p/seg_00001.ts", "b")
	write(t, dir, "1080p/index.m3u8", "#EXTM3U")

	// The uploader is broken; the encoder is not. The watchdog must
	// not mistake one for the other.
	up := &recordingUploader{fail: context.DeadlineExceeded}
	p := newPublisher(dir, up)
	_ = p.Sync(context.Background())

	count, newest := p.Progress()
	if count != 2 {
		t.Fatalf("Progress() count = %d, want 2 segments (playlists do not count)", count)
	}
	if newest.IsZero() {
		t.Fatal("Progress() newest is zero despite segments on disk")
	}
}

func TestSyncReportsUploadFailures(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "1080p/seg_00001.ts", "a")

	up := &recordingUploader{fail: context.DeadlineExceeded}
	if err := newPublisher(dir, up).Sync(context.Background()); err == nil {
		t.Fatal("Sync() reported success despite a failed upload")
	}
}

func TestFailedUploadsAreRetriedNextPass(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "1080p/seg_00001.ts", "a")

	up := &recordingUploader{fail: context.DeadlineExceeded}
	p := newPublisher(dir, up)
	_ = p.Sync(context.Background())

	up.mu.Lock()
	up.fail = nil
	up.mu.Unlock()

	if err := p.Sync(context.Background()); err != nil {
		t.Fatalf("Sync() error = %v", err)
	}
	if got := len(up.uploaded()); got != 1 {
		t.Fatalf("uploaded %d, want 1 — a failed upload must not be marked done", got)
	}
}

func TestRunStopsWithTheContext(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "1080p/seg_00001.ts", "a")

	up := &recordingUploader{}
	p := newPublisher(dir, up)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run() did not return after its context was cancelled")
	}
}
