package rtmp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/douglasedward/dougtv/services/edge/ingest/internal/auth"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/metrics"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/pipeline"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/session"
)

// Authenticator is the part of control that ingest needs. Narrow on
// purpose: it is the seam tests substitute.
type Authenticator interface {
	ValidateStreamKey(ctx context.Context, key string) (auth.Channel, error)
	StartSession(ctx context.Context, channelID, node string) (string, error)
	EndSession(ctx context.Context, sessionID string, reason session.EndReason, renditions []string) error
}

// defaultStreamID is the stream id handed out by createStream. One
// publisher publishes one stream, so it never varies.
const defaultStreamID uint32 = 1

type conn struct {
	net  net.Conn
	opts Options
	log  *slog.Logger

	sess *session.Session
	r    *ChunkReader
	w    *ChunkWriter
	ack  *AckWindow
	pipe *pipeline.Pipeline

	// sink is kept so finish can read the transcode summary. The
	// pipeline owns writing to it; this is a read-only reference.
	sink pipeline.Sink
}

func (c *conn) serve(ctx context.Context) {
	defer c.net.Close()

	tracer := otel.Tracer("ingest")
	ctx, span := tracer.Start(ctx, "rtmp.connection",
		trace.WithAttributes(attribute.String("net.peer.addr", c.sess.RemoteAddr)))
	defer span.End()

	if err := c.run(ctx); err != nil && !errors.Is(err, io.EOF) {
		c.log.Info("connection ended", "error", err, "remote", c.sess.RemoteAddr)
		span.RecordError(err)
	}

	c.finish(context.WithoutCancel(ctx))
}

func (c *conn) run(ctx context.Context) error {
	// The handshake gets the idle budget: a peer that connects and says
	// nothing must not hold a goroutine and a socket indefinitely.
	if err := c.net.SetReadDeadline(time.Now().Add(c.opts.IdleTimeout)); err != nil {
		return err
	}
	if err := Handshake(c.net); err != nil {
		return err
	}
	if err := c.sess.Transition(session.StateConnected); err != nil {
		return err
	}

	for {
		deadline := c.opts.IdleTimeout
		if c.sess.State() == session.StatePublishing {
			// A publisher that stops sending is a different failure from
			// one that never started, and gets a tighter budget.
			deadline = c.opts.PublishReadTimeout
		}
		if err := c.net.SetReadDeadline(time.Now().Add(deadline)); err != nil {
			return err
		}

		msg, err := c.r.ReadMessage()
		if err != nil {
			return c.classifyReadError(err)
		}

		if c.ack.Due(c.r.BytesRead()) {
			// Without this the publisher stalls once its unacknowledged
			// window fills — silently, on both sides.
			if err := c.w.SendAck(c.r.BytesRead()); err != nil {
				return fmt.Errorf("send ack: %w", err)
			}
		}

		if err := c.handle(ctx, msg); err != nil {
			return err
		}

		if c.pipe != nil {
			if err := c.pipe.Err(); err != nil {
				c.sess.End(session.EndDownstreamFailure)
				return fmt.Errorf("downstream failed: %w", err)
			}
		}
	}
}

// classifyReadError turns a transport error into the reason the session
// row will record.
func (c *conn) classifyReadError(err error) error {
	var netErr net.Error
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		c.sess.End(session.EndPublisherDisconnected)
	case errors.As(err, &netErr) && netErr.Timeout():
		if c.sess.State() == session.StatePublishing {
			c.sess.End(session.EndReadTimeout)
		} else {
			c.sess.End(session.EndIdleTimeout)
		}
	default:
		c.sess.End(session.EndPublisherDisconnected)
	}
	return err
}

func (c *conn) handle(ctx context.Context, msg *Message) error {
	switch msg.TypeID {
	case MsgSetChunkSize:
		if len(msg.Payload) < 4 {
			return fmt.Errorf("rtmp: short Set Chunk Size")
		}
		size := uint32(msg.Payload[0])<<24 | uint32(msg.Payload[1])<<16 |
			uint32(msg.Payload[2])<<8 | uint32(msg.Payload[3])
		return c.r.SetChunkSize(size)

	case MsgWindowAckSize, MsgSetPeerBandwidth, MsgAck, MsgAbort, MsgUserControl:
		// Nothing to do; the peer telling us its own limits does not
		// change our behaviour.
		return nil

	case MsgCommandAMF0:
		cmd, err := DecodeCommand(msg.Payload)
		if err != nil {
			return err
		}
		return c.handleCommand(ctx, cmd)

	case MsgDataAMF0:
		c.submit(pipeline.Frame{Kind: pipeline.KindMetadata, Timestamp: msg.Timestamp, Payload: msg.Payload})
		return nil

	case MsgAudio:
		c.submit(pipeline.Frame{Kind: pipeline.KindAudio, Timestamp: msg.Timestamp, Payload: msg.Payload})
		return nil

	case MsgVideo:
		c.submit(pipeline.Frame{
			Kind:      pipeline.KindVideo,
			Timestamp: msg.Timestamp,
			Keyframe:  pipeline.IsKeyframe(msg.Payload),
			Payload:   msg.Payload,
		})
		return nil

	default:
		c.log.Debug("ignoring unhandled message type", "type", msg.TypeID)
		return nil
	}
}

func (c *conn) submit(f pipeline.Frame) {
	if c.pipe == nil {
		return // media before publish; the client is confused, we are not
	}
	c.pipe.Submit(f)
}

func (c *conn) handleCommand(ctx context.Context, cmd Command) error {
	switch cmd.Name {
	case "connect":
		// Order matters to real clients: limits first, then the result.
		if err := c.w.SendWindowAckSize(c.opts.WindowAckSize); err != nil {
			return err
		}
		if err := c.w.SendSetPeerBandwidth(c.opts.WindowAckSize, 2); err != nil {
			return err
		}
		if err := c.w.SendSetChunkSize(c.opts.ChunkSize); err != nil {
			return err
		}
		return c.w.SendConnectSuccess(cmd.TransactionID)

	case "createStream":
		return c.w.SendCreateStreamSuccess(cmd.TransactionID, defaultStreamID)

	case "publish":
		return c.handlePublish(ctx, cmd)

	case "deleteStream", "closeStream", "FCUnpublish":
		c.sess.End(session.EndPublisherDisconnected)
		return io.EOF

	case "releaseStream", "FCPublish":
		// Legacy Flash Media Server commands. OBS sends them and ignores
		// whether they are answered.
		return nil

	default:
		c.log.Debug("ignoring unhandled command", "command", cmd.Name)
		return nil
	}
}

func (c *conn) handlePublish(ctx context.Context, cmd Command) error {
	if c.opts.draining != nil && c.opts.draining() {
		metrics.RecordRejection(ctx, metrics.ReasonDraining)
		_ = c.w.SendCommandError(cmd.TransactionID, "NetStream.Publish.Denied", "server is draining")
		return errors.New("rtmp: refusing publish while draining")
	}

	key, err := StreamKeyFromPublish(cmd.Args)
	if err != nil {
		metrics.RecordRejection(ctx, metrics.ReasonBadPublishCommand)
		_ = c.w.SendCommandError(cmd.TransactionID, "NetStream.Publish.BadName", "malformed publish command")
		return err
	}

	channel, err := c.opts.Auth.ValidateStreamKey(ctx, key)
	if err != nil {
		// Fail closed. Every error path below rejects; none admits.
		reason := metrics.ReasonControlUnavailable
		switch {
		case errors.Is(err, auth.ErrInvalidKey):
			reason = metrics.ReasonInvalidKey
		case errors.Is(err, auth.ErrBreakerOpen):
			reason = metrics.ReasonBreakerOpen
		}
		metrics.RecordRejection(ctx, reason)

		// The same message whatever the reason: a publisher must not be
		// able to distinguish "wrong key" from "control is down".
		_ = c.w.SendCommandError(cmd.TransactionID, "NetStream.Publish.BadName", "stream key rejected")
		c.log.Warn("publish rejected", "reason", reason, "remote", c.sess.RemoteAddr)
		return fmt.Errorf("publish rejected: %w", err)
	}

	c.sess.ChannelID = channel.ID
	c.sess.ChannelSlug = channel.Slug
	c.sess.StreamName = key

	if err := c.sess.Transition(session.StatePublishing); err != nil {
		return err
	}

	// Session bookkeeping fails open: an error here loses a row, and
	// losing a row is not worth ending a broadcast over.
	sessionID, err := c.opts.Auth.StartSession(ctx, channel.ID, c.opts.IngestNode)
	if err != nil {
		c.log.Error("could not open session row, continuing anyway",
			"error", err, "channel", channel.Slug)
	}
	c.sess.ID = sessionID

	c.sink = c.opts.NewSink(c.sess)
	c.pipe = pipeline.New(c.sink, c.opts.BufferFrames, c.log)
	c.pipe.Start(ctx)

	if metrics.SessionsActive != nil {
		metrics.SessionsActive.Add(ctx, 1)
	}

	if err := c.w.SendStreamBegin(defaultStreamID); err != nil {
		return err
	}
	if err := c.w.SendOnStatus(defaultStreamID, "status", "NetStream.Publish.Start", "publishing"); err != nil {
		return err
	}

	c.log.Info("publishing", "channel", channel.Slug, "session", sessionID, "remote", c.sess.RemoteAddr)
	return nil
}

// finish runs exactly once per connection, whatever ended it.
func (c *conn) finish(ctx context.Context) {
	// End is idempotent and returns the reason recorded first, which is
	// normally the one classifyReadError already set. The bool is
	// deliberately ignored: by the time finish runs the session has
	// almost always been ended already, so gating the RPC on "did this
	// call do the ending" would skip the report entirely.
	reason, _ := c.sess.End(session.EndPublisherDisconnected)

	if c.pipe != nil {
		// Close first: the transcode summary does not exist until the
		// media stream has been closed and answered.
		if err := c.pipe.Close(ctx); err != nil {
			c.log.Warn("pipeline close failed", "error", err)
		}
		if dropped := c.pipe.Dropped(); dropped > 0 {
			c.log.Warn("session dropped frames", "dropped", dropped, "session", c.sess.ID)
		}
		if metrics.SessionsActive != nil {
			metrics.SessionsActive.Add(ctx, -1)
		}
	}

	var renditions []string
	// Not every sink reports renditions — DiscardSink does not, and
	// rtmp's own tests use it.
	if reporter, ok := c.sink.(interface{ Renditions() []string }); ok {
		renditions = reporter.Renditions()
	}

	// finish is the only place that reports, and it runs once per
	// connection, so there is no double-report to guard against. A
	// racing Shutdown records a reason but never calls the RPC itself.
	if c.sess.ID != "" {
		if err := c.opts.Auth.EndSession(ctx, c.sess.ID, reason, renditions); err != nil {
			c.log.Error("could not close session row", "error", err, "session", c.sess.ID)
		}
	}
}
