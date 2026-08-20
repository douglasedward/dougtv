package rtmp

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/pipeline"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/session"
)

// Options configures the RTMP server. Every timeout and size is
// explicit; none of them has a hidden default.
type Options struct {
	Addr string
	Auth Authenticator

	// NewSink builds the downstream consumer for one session. Phase 1a
	// returns pipeline.DiscardSink; Phase 1b returns the transcoder
	// client.
	NewSink func(*session.Session) pipeline.Sink

	BufferFrames int
	IngestNode   string

	IdleTimeout        time.Duration
	PublishReadTimeout time.Duration

	// WindowAckSize is how many bytes we accept before acknowledging.
	// 2500000 is what every server in the wild advertises.
	WindowAckSize uint32

	// ChunkSize is what we ask the peer to use. 4096 matches OBS.
	ChunkSize uint32

	Logger *slog.Logger

	// draining is wired by NewServer; connections consult it to refuse
	// new publishes once shutdown has begun.
	draining func() bool
}

// Server accepts RTMP publishers.
type Server struct {
	opts     Options
	ln       net.Listener
	draining atomic.Bool

	mu    sync.Mutex
	conns map[*conn]struct{}
	wg    sync.WaitGroup
}

// NewServer applies defaults and returns a server that is not yet bound.
func NewServer(opts Options) *Server {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.WindowAckSize == 0 {
		opts.WindowAckSize = 2_500_000
	}
	if opts.ChunkSize == 0 {
		opts.ChunkSize = 4096
	}
	if opts.NewSink == nil {
		opts.NewSink = func(*session.Session) pipeline.Sink { return pipeline.DiscardSink{} }
	}

	s := &Server{conns: make(map[*conn]struct{})}
	opts.draining = s.draining.Load
	s.opts = opts
	return s
}

// Addr reports the bound address, which is how tests find the port when
// Addr was ":0".
func (s *Server) Addr() string {
	if s.ln == nil {
		return s.opts.Addr
	}
	return s.ln.Addr().String()
}

// Listen binds the socket. Split from ListenAndServe so callers can
// discover the port, and so a bind failure surfaces before the goroutine
// starts.
func (s *Server) Listen() error {
	ln, err := net.Listen("tcp", s.opts.Addr)
	if err != nil {
		return err
	}
	s.ln = ln
	return nil
}

// ListenAndServe binds if needed, then serves until shutdown.
func (s *Server) ListenAndServe() error {
	if s.ln == nil {
		if err := s.Listen(); err != nil {
			return err
		}
	}
	return s.Serve()
}

// Serve accepts connections until the listener closes.
func (s *Server) Serve() error {
	for {
		netConn, err := s.ln.Accept()
		if err != nil {
			if s.draining.Load() || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}

		c := &conn{
			net:  netConn,
			opts: s.opts,
			log:  s.opts.Logger,
			sess: session.New(netConn.RemoteAddr().String()),
			r:    NewChunkReader(netConn),
			w:    NewChunkWriter(netConn),
			ack:  NewAckWindow(s.opts.WindowAckSize),
		}

		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()

		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
			}()
			c.serve(context.Background())
		}()
	}
}

// Shutdown stops accepting publishers and waits for the live ones to
// finish, up to ctx's deadline.
//
// Live sessions are NOT cut off immediately: a broadcaster mid-stream
// gets to keep streaming until the deadline, and only then is dropped.
// That is the opposite of the HTTP server's behaviour, and deliberately
// so — an HTTP request lasts milliseconds, a broadcast lasts hours, and
// the useful guarantee here is "no new publishers" rather than "wait for
// everyone".
func (s *Server) Shutdown(ctx context.Context) error {
	s.draining.Store(true)

	if s.ln != nil {
		if err := s.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			return err
		}
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.opts.Logger.Warn("shutdown deadline reached, closing live sessions")
		s.mu.Lock()
		for c := range s.conns {
			c.sess.End(session.EndServerShutdown)
			_ = c.net.Close()
		}
		s.mu.Unlock()
		<-done
		return ctx.Err()
	}
}
