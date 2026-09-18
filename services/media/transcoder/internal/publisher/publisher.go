// Package publisher moves ffmpeg's output directory into object
// storage, in an order the player can follow.
package publisher

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/store"
)

// Uploader is the part of the object store this package needs. Narrow
// on purpose: it is the seam tests substitute.
type Uploader interface {
	PutFile(ctx context.Context, key, localPath, contentType string) error
}

// Options configures one session's publisher.
type Options struct {
	// Dir is ffmpeg's output directory.
	Dir string

	// Prefix is the object-key namespace, e.g. "live/<channel-slug>".
	Prefix string

	Uploader Uploader

	// Interval is how often Run scans. It lands directly in the
	// latency breakdown, so it is configuration rather than a constant.
	Interval time.Duration

	Log *slog.Logger
}

// Publisher uploads what ffmpeg writes.
type Publisher struct {
	opts Options

	// mu guards the upload bookkeeping. Sync may be called from Run's
	// goroutine and once more from the session's teardown.
	mu   sync.Mutex
	done map[string]string // relative path -> the version already stored

	uploaded atomic.Uint64
}

// New returns a publisher that has uploaded nothing.
func New(o Options) *Publisher {
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if o.Interval <= 0 {
		o.Interval = 200 * time.Millisecond
	}
	return &Publisher{opts: o, done: make(map[string]string)}
}

// Run scans and uploads until ctx is cancelled.
func (p *Publisher) Run(ctx context.Context) {
	ticker := time.NewTicker(p.opts.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.Sync(ctx); err != nil && !errors.Is(err, context.Canceled) {
				// Not fatal: the next pass retries whatever failed.
				// A segment lost to a blip is a gap in the playlist,
				// not a reason to end a broadcast.
				p.opts.Log.Warn("publish pass failed", "error", err)
			}
		}
	}
}

// Sync performs one upload pass.
//
// The ordering is the correctness rule: segments, then the media
// playlists that name them, then the master that names those. Publish a
// playlist first and the player 404s on the newest segment.
func (p *Publisher) Sync(ctx context.Context) error {
	segments, media, master, err := p.scan()
	if err != nil {
		return err
	}

	var errs []error
	for _, group := range [][]string{segments, media, master} {
		for _, rel := range group {
			if err := p.upload(ctx, rel); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// scan partitions the output directory into the three upload groups.
func (p *Publisher) scan() (segments, media, master []string, err error) {
	err = filepath.WalkDir(p.opts.Dir, func(full string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		// ffmpeg's temp_file flag writes name.tmp and renames on
		// completion. Uploading one produces a truncated segment that
		// is never corrected, because the rename is not a new write.
		if strings.HasSuffix(d.Name(), ".tmp") {
			return nil
		}

		rel, err := filepath.Rel(p.opts.Dir, full)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)

		switch {
		case strings.HasSuffix(rel, ".ts"):
			segments = append(segments, rel)
		case rel == "master.m3u8":
			master = append(master, rel)
		case strings.HasSuffix(rel, ".m3u8"):
			media = append(media, rel)
		}
		return nil
	})
	if err != nil {
		return nil, nil, nil, err
	}

	// Deterministic within a group, so a failure is reproducible.
	sort.Strings(segments)
	sort.Strings(media)
	return segments, media, master, nil
}

// upload stores one file if its current version has not been stored.
func (p *Publisher) upload(ctx context.Context, rel string) error {
	full := filepath.Join(p.opts.Dir, filepath.FromSlash(rel))
	info, err := os.Stat(full)
	if err != nil {
		// The file was renamed or rotated away between scan and stat.
		// Nothing to do; the next pass sees the truth.
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	version := version(info)

	p.mu.Lock()
	stored := p.done[rel]
	p.mu.Unlock()

	// A segment's bytes never change, so its version never changes and
	// it uploads once. A playlist is rewritten every segment, so its
	// version moves and it uploads again — which is exactly right.
	if stored == version {
		return nil
	}

	key := path.Join(p.opts.Prefix, rel)
	if err := p.opts.Uploader.PutFile(ctx, key, full, store.ContentType(key)); err != nil {
		// Deliberately not recorded as done: the next pass retries.
		return err
	}

	p.mu.Lock()
	p.done[rel] = version
	p.mu.Unlock()
	p.uploaded.Add(1)
	return nil
}

func version(info fs.FileInfo) string {
	return info.ModTime().UTC().Format(time.RFC3339Nano) + ":" + strconv.FormatInt(info.Size(), 10)
}

// Uploaded is how many objects have been stored.
func (p *Publisher) Uploaded() uint64 { return p.uploaded.Load() }

// Progress reports what is on disk: how many segments exist and when
// the newest appeared.
//
// It counts files, not uploads, on purpose. The encoder watchdog reads
// this, and a MinIO outage must not be diagnosed as a wedged encoder.
func (p *Publisher) Progress() (int, time.Time) {
	count, newest, err := ScanSegments(p.opts.Dir)
	if err != nil {
		p.opts.Log.Warn("could not scan for progress", "error", err)
	}
	return count, newest
}

// ScanSegments counts finished segments under dir and reports the
// newest modification time.
func ScanSegments(dir string) (int, time.Time, error) {
	var (
		count  int
		newest time.Time
	)
	err := filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".ts") {
			return nil
		}
		count++
		info, err := d.Info()
		if err != nil {
			return nil
		}
		if info.ModTime().After(newest) {
			newest = info.ModTime()
		}
		return nil
	})
	return count, newest, err
}
