package store_test

import (
	"strings"
	"testing"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/store"
)

func TestContentType(t *testing.T) {
	tests := map[string]string{
		"live/demo/1080p/seg_00001.ts": "video/mp2t",
		"live/demo/1080p/index.m3u8":   "application/vnd.apple.mpegurl",
		"live/demo/master.m3u8":        "application/vnd.apple.mpegurl",
		"live/demo/mystery":            "application/octet-stream",
	}
	for path, want := range tests {
		if got := store.ContentType(path); got != want {
			t.Errorf("ContentType(%q) = %q, want %q", path, got, want)
		}
	}
}

func TestCacheControl(t *testing.T) {
	// A playlist is rewritten every segment. Letting anything cache it
	// makes the stream appear to freeze at a segment boundary, which
	// looks like an encoder fault and is not one.
	if got := store.CacheControl("live/demo/index.m3u8"); !strings.Contains(got, "no-cache") {
		t.Errorf("playlist Cache-Control = %q, want no-cache", got)
	}
	// A segment's name is unique within a session and its bytes never
	// change, so it can be cached hard.
	if got := store.CacheControl("live/demo/1080p/seg_00001.ts"); !strings.Contains(got, "max-age=") {
		t.Errorf("segment Cache-Control = %q, want a max-age", got)
	}
}

func TestNewRejectsAnEmptyBucket(t *testing.T) {
	_, err := store.New(store.Config{Endpoint: "localhost:9000", AccessKey: "k", SecretKey: "s"})
	if err == nil {
		t.Fatal("New() accepted an empty bucket name")
	}
}
