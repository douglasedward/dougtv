// Package session owns one publisher's transcode: its directory, its
// encoder, its publisher goroutine, and its summary.
//
// Everything here is per-session on purpose. One wedged encoder must be
// survivable by every other stream, which it only is if nothing is
// shared but the object store.
package session

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/douglasedward/dougtv/packages/go/flv"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/encoder"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/metrics"
	"github.com/douglasedward/dougtv/services/media/transcoder/internal/publisher"
)

// Options configures one session.
type Options struct {
	// ID is control's session id. It may be empty — session
	// bookkeeping fails open in ingest, so a live publisher can have
	// no row. It is used for the directory name and for logs, never
	// for the playback URL.
	ID          string
	ChannelSlug string

	WorkRoot  string
	FFmpegBin string

	Ladder          []encoder.Rendition
	SegmentDuration time.Duration
	ListSize        int

	StallTimeout   time.Duration
	RestartBackoff time.Duration
	MaxRestarts    int

	Uploader     publisher.Uploader
	PollInterval time.Duration

	Bucket        string
	PublicBaseURL string

	// StartEncoder is the seam tests substitute. Nil means the real
	// ffmpeg binary.
	StartEncoder encoder.StartFunc

	Log *slog.Logger
}

// Summary is what the media RPC returns when the stream ends.
type Summary struct {
	Renditions       []string
	FramesReceived   uint64
	SegmentsUploaded uint64
	EncoderRestarts  uint32
	PlaybackURL      string
}

// Session is one live transcode.
type Session struct {
	opts   Options
	dir    string
	prefix string

	sup   *encoder.Supervisor
	pub   *publisher.Publisher
	cache flv.Cache

	frames atomic.Uint64

	cancelPublisher context.CancelFunc
	publisherDone   chan struct{}

	mu      sync.Mutex
	started bool
	closed  bool
	summary Summary
}

// slugPattern keeps an attacker-controlled stream name out of the
// filesystem and out of object keys. The slug comes from control, but
// defence in depth is cheap here.
var slugPattern = regexp.MustCompile(`[^a-zA-Z0-9_-]+`)

// New creates the session's directory tree. It starts nothing.
func New(o Options) (*Session, error) {
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if len(o.Ladder) == 0 {
		o.Ladder = encoder.DefaultLadder()
	}
	if o.FFmpegBin == "" {
		o.FFmpegBin = "ffmpeg"
	}
	slug := slugPattern.ReplaceAllString(o.ChannelSlug, "-")
	if slug == "" {
		return nil, fmt.Errorf("session: channel slug is required")
	}

	id := slugPattern.ReplaceAllString(o.ID, "-")
	if id == "" {
		id = strconv.FormatInt(time.Now().UnixNano(), 36)
	}

	dir := filepath.Join(o.WorkRoot, slug+"-"+id)
	for _, r := range o.Ladder {
		// ffmpeg does not create the variant directories itself, and
		// discovers they are missing only when it writes its first
		// segment — two seconds into what looked like a healthy start.
		if err := os.MkdirAll(filepath.Join(dir, r.Name), 0o755); err != nil {
			return nil, fmt.Errorf("session: work dir: %w", err)
		}
	}

	s := &Session{
		opts:   o,
		dir:    dir,
		prefix: path.Join("live", slug),
	}
	s.pub = publisher.New(publisher.Options{
		Dir:      dir,
		Prefix:   s.prefix,
		Uploader: o.Uploader,
		Interval: o.PollInterval,
		Log:      o.Log.With("session", o.ID, "channel", slug),
	})
	return s, nil
}

// Dir is the session's working directory.
func (s *Session) Dir() string { return s.dir }

// PlaybackURL is the master playlist a player fetches.
//
// Keyed by channel, not by session: the player resolves a URL from a
// slug alone, and there is no VOD in this phase for an old session's
// playlist to be worth keeping.
func (s *Session) PlaybackURL() string {
	return strings.TrimSuffix(s.opts.PublicBaseURL, "/") + "/" +
		path.Join(s.opts.Bucket, s.prefix, "master.m3u8")
}

// Prelude is the byte sequence a freshly started encoder needs before
// it can decode anything: the FLV file header, then whatever sequence
// headers the publisher has sent.
func (s *Session) Prelude() []byte {
	out := flv.FileHeader(true, true)
	for _, e := range s.cache.Prelude() {
		out = flv.AppendTag(out, e.Type, e.TimestampMS, e.Body)
	}
	return out
}

// Start launches the encoder and the publisher.
func (s *Session) Start(ctx context.Context) error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return fmt.Errorf("session: already started")
	}
	s.started = true
	s.mu.Unlock()

	start := s.opts.StartEncoder
	if start == nil {
		start = encoder.FFmpegStarter(s.opts.FFmpegBin, s.ffmpegArgs, s.opts.Log)
	}

	s.sup = encoder.NewSupervisor(encoder.SupervisorOptions{
		Start:        start,
		Prelude:      s.Prelude,
		Progress:     s.pub.Progress,
		StallTimeout: s.opts.StallTimeout,
		Backoff:      s.opts.RestartBackoff,
		MaxRestarts:  s.opts.MaxRestarts,
		Log:          s.opts.Log.With("session", s.opts.ID),
	})
	if err := s.sup.Start(ctx); err != nil {
		return err
	}

	// The container header goes in before any tag, or ffmpeg has tags
	// with nothing to put them in.
	if _, err := s.sup.Write(flv.FileHeader(true, true)); err != nil {
		return fmt.Errorf("session: write flv header: %w", err)
	}

	// context.WithoutCancel: the publisher must outlive the RPC's
	// context so the final flush after a disconnect still uploads.
	pubCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	s.cancelPublisher = cancel
	s.publisherDone = make(chan struct{})
	go func() {
		defer close(s.publisherDone)
		s.pub.Run(pubCtx)
	}()

	if metrics.SessionsActive != nil {
		metrics.SessionsActive.Add(ctx, 1, metric.WithAttributes(attribute.String("channel", s.opts.ChannelSlug)))
	}
	return nil
}

// ffmpegArgs builds the argument list for attempt n. A restart appends
// to the existing playlist and continues the segment numbering.
func (s *Session) ffmpegArgs(restart int) []string {
	startNumber := 0
	if restart > 0 {
		startNumber = NextSegmentNumber(s.dir, s.opts.Ladder[0].Name)
	}
	return encoder.Args(encoder.Options{
		Ladder:          s.opts.Ladder,
		SegmentDuration: s.opts.SegmentDuration,
		ListSize:        s.opts.ListSize,
		OutDir:          s.dir,
		StartNumber:     startNumber,
		Resuming:        restart > 0,
	})
}

// Write encodes one frame as an FLV tag and hands it to the encoder.
//
// It blocks when the encoder is slow. That is the whole backpressure
// design: the block propagates through the gRPC receive loop into
// HTTP/2 flow control and lands in ingest's bounded pipeline, which is
// the one component with a drop policy.
func (s *Session) Write(kind flv.TagType, timestampMS uint32, body []byte) error {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return fmt.Errorf("session: closed")
	}

	s.cache.Observe(kind, timestampMS, body)

	if _, err := s.sup.Write(flv.Tag(kind, timestampMS, body)); err != nil {
		return fmt.Errorf("session: write frame: %w", err)
	}
	s.frames.Add(1)
	if metrics.FramesReceived != nil {
		metrics.FramesReceived.Add(context.Background(), 1,
			metric.WithAttributes(attribute.String("channel", s.opts.ChannelSlug)))
	}
	return nil
}

// Close flushes the encoder, uploads whatever it produced, and removes
// the working directory. Safe to call more than once: both the RPC and
// the server's shutdown path can reach it.
func (s *Session) Close(ctx context.Context) (Summary, error) {
	s.mu.Lock()
	if s.closed {
		summary := s.summary
		s.mu.Unlock()
		return summary, nil
	}
	s.closed = true
	s.mu.Unlock()

	var closeErr error
	if s.sup != nil {
		// Closing stdin first is what makes ffmpeg write its final
		// segment instead of abandoning it.
		closeErr = s.sup.Close(ctx)
	}

	// Stop the polling loop, then do one last pass by hand: the final
	// segment and playlist appear after ffmpeg exits, and the loop may
	// not have ticked since.
	if s.cancelPublisher != nil {
		s.cancelPublisher()
		<-s.publisherDone
	}
	if err := s.pub.Sync(ctx); err != nil {
		s.opts.Log.Warn("final publish pass failed", "error", err, "session", s.opts.ID)
	}

	summary := Summary{
		Renditions:       encoder.RenditionNames(s.opts.Ladder),
		FramesReceived:   s.frames.Load(),
		SegmentsUploaded: s.pub.Uploaded(),
		PlaybackURL:      s.PlaybackURL(),
	}
	if s.sup != nil {
		summary.EncoderRestarts = uint32(s.sup.Restarts())
	}

	s.mu.Lock()
	s.summary = summary
	s.mu.Unlock()

	if metrics.SessionsActive != nil {
		metrics.SessionsActive.Add(ctx, -1, metric.WithAttributes(attribute.String("channel", s.opts.ChannelSlug)))
	}

	// A pod that leaks a directory per broadcast fills its emptyDir and
	// starts failing days later, for reasons nobody connects to this.
	if err := os.RemoveAll(s.dir); err != nil {
		s.opts.Log.Warn("could not remove work dir", "dir", s.dir, "error", err)
	}
	return summary, closeErr
}

var segmentPattern = regexp.MustCompile(`^seg_(\d+)\.ts$`)

// NextSegmentNumber returns one past the highest segment index already
// written for a rendition.
//
// Restarting at zero would overwrite segments a player may still be
// fetching, which surfaces as a corrupted frame rather than a 404 and
// is correspondingly harder to trace.
func NextSegmentNumber(dir, rendition string) int {
	entries, err := os.ReadDir(filepath.Join(dir, rendition))
	if err != nil {
		return 0
	}

	highest := -1
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		m := segmentPattern.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		n, err := strconv.Atoi(m[1])
		if err != nil {
			continue
		}
		if n > highest {
			highest = n
		}
	}
	return highest + 1
}
