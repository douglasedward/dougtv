// Package auth is ingest's client for control's StreamService.
//
// Two failure directions live here, and they are deliberately different:
//
//   - ValidateStreamKey fails CLOSED. A stream that cannot be
//     authorised is not accepted, whatever the reason.
//   - StartSession and EndSession fail OPEN. Losing a session row is a
//     bookkeeping problem; ending a live broadcast to fix bookkeeping is
//     the wrong trade. This package reports the error and lets the
//     caller carry on.
package auth

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"

	streamv1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/stream/v1"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/metrics"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/session"
)

var (
	// ErrInvalidKey means control answered, and the answer was no.
	ErrInvalidKey = errors.New("auth: stream key rejected")

	// ErrUnavailable means control did not answer. Treated identically
	// to a rejection at the call site — that is what fail closed means.
	ErrUnavailable = errors.New("auth: control unavailable")

	// ErrBreakerOpen means we did not even try.
	ErrBreakerOpen = errors.New("auth: control circuit breaker open")
)

// Channel is the subset of a channel that ingest needs.
type Channel struct {
	ID   string
	Slug string
}

// Client calls control's StreamService with per-call budgets.
type Client struct {
	svc            streamv1.StreamServiceClient
	timeout        time.Duration
	sessionTimeout time.Duration
	breaker        *Breaker
}

// New builds a Client over an existing gRPC connection.
func New(cc grpc.ClientConnInterface, timeout, sessionTimeout time.Duration, br *Breaker) *Client {
	return NewWithService(streamv1.NewStreamServiceClient(cc), timeout, sessionTimeout, br)
}

// NewWithService is the seam tests use to supply a fake.
func NewWithService(svc streamv1.StreamServiceClient, timeout, sessionTimeout time.Duration, br *Breaker) *Client {
	return &Client{svc: svc, timeout: timeout, sessionTimeout: sessionTimeout, breaker: br}
}

// ValidateStreamKey resolves a key to its channel.
//
// Every error path returns an error, and the caller rejects the publish
// on any of them. There is no branch here that admits a stream when
// control is unhappy or unreachable.
func (c *Client) ValidateStreamKey(ctx context.Context, key string) (Channel, error) {
	if !c.breaker.Allow() {
		return Channel{}, ErrBreakerOpen
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	started := time.Now()
	res, err := c.svc.ValidateStreamKey(ctx, &streamv1.ValidateStreamKeyRequest{StreamKey: key})
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	c.record(ctx, "ValidateStreamKey", outcome, started)

	if err != nil {
		// Only transport-level failures move the breaker. A wrong key is
		// control working correctly.
		c.breaker.Failure()
		return Channel{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	c.breaker.Success()

	if !res.GetValid() {
		return Channel{}, ErrInvalidKey
	}
	return Channel{ID: res.GetChannelId(), Slug: res.GetChannelSlug()}, nil
}

// StartSession opens a session row. Fails open: on error the caller logs
// and keeps the stream, leaving Session.ID empty.
func (c *Client) StartSession(ctx context.Context, channelID, node string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, c.sessionTimeout)
	defer cancel()

	started := time.Now()
	res, err := c.svc.StartSession(ctx, &streamv1.StartSessionRequest{
		ChannelId:  channelID,
		IngestNode: node,
	})
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	c.record(ctx, "StartSession", outcome, started)

	if err != nil {
		// Deliberately not c.breaker.Failure(): the breaker exists to
		// speed up publish rejection, and bookkeeping trouble must not
		// start refusing valid streams.
		return "", fmt.Errorf("auth: start session: %w", err)
	}
	return res.GetSessionId(), nil
}

// EndSession closes a session row, recording what the transcoder
// produced. Best effort by design.
func (c *Client) EndSession(ctx context.Context, sessionID string, reason session.EndReason, renditions []string) error {
	ctx, cancel := context.WithTimeout(ctx, c.sessionTimeout)
	defer cancel()

	started := time.Now()
	_, err := c.svc.EndSession(ctx, &streamv1.EndSessionRequest{
		SessionId:  sessionID,
		Reason:     protoReason(reason),
		Renditions: renditions,
	})
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	c.record(ctx, "EndSession", outcome, started)

	if err != nil {
		return fmt.Errorf("auth: end session: %w", err)
	}
	return nil
}

func (c *Client) record(ctx context.Context, method, outcome string, started time.Time) {
	if metrics.ControlCallDuration == nil {
		return
	}
	metrics.ControlCallDuration.Record(ctx, time.Since(started).Seconds(),
		metric.WithAttributes(
			attribute.String("method", method),
			attribute.String("outcome", outcome),
		))
}

func protoReason(r session.EndReason) streamv1.EndReason {
	switch r {
	case session.EndPublisherDisconnected:
		return streamv1.EndReason_END_REASON_PUBLISHER_DISCONNECTED
	case session.EndIdleTimeout:
		return streamv1.EndReason_END_REASON_IDLE_TIMEOUT
	case session.EndReadTimeout:
		return streamv1.EndReason_END_REASON_READ_TIMEOUT
	case session.EndDownstreamFailure:
		return streamv1.EndReason_END_REASON_DOWNSTREAM_FAILURE
	case session.EndServerShutdown:
		return streamv1.EndReason_END_REASON_SERVER_SHUTDOWN
	default:
		return streamv1.EndReason_END_REASON_UNSPECIFIED
	}
}
