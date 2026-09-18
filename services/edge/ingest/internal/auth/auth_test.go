package auth

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	streamv1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/stream/v1"
	"github.com/douglasedward/dougtv/services/edge/ingest/internal/session"
)

// fakeService implements streamv1.StreamServiceClient. The generated
// interface is what makes this possible without a network.
type fakeService struct {
	streamv1.StreamServiceClient

	validate func(context.Context, *streamv1.ValidateStreamKeyRequest) (*streamv1.ValidateStreamKeyResponse, error)
	start    func(context.Context, *streamv1.StartSessionRequest) (*streamv1.StartSessionResponse, error)
	end      func(context.Context, *streamv1.EndSessionRequest) (*streamv1.EndSessionResponse, error)
}

func (f *fakeService) ValidateStreamKey(ctx context.Context, in *streamv1.ValidateStreamKeyRequest, _ ...grpc.CallOption) (*streamv1.ValidateStreamKeyResponse, error) {
	return f.validate(ctx, in)
}

func (f *fakeService) StartSession(ctx context.Context, in *streamv1.StartSessionRequest, _ ...grpc.CallOption) (*streamv1.StartSessionResponse, error) {
	return f.start(ctx, in)
}

func (f *fakeService) EndSession(ctx context.Context, in *streamv1.EndSessionRequest, _ ...grpc.CallOption) (*streamv1.EndSessionResponse, error) {
	return f.end(ctx, in)
}

func clientWith(f *fakeService) *Client {
	return NewWithService(f, 200*time.Millisecond, 500*time.Millisecond, NewBreaker(3, time.Minute))
}

func TestValidateStreamKeyAccepts(t *testing.T) {
	c := clientWith(&fakeService{
		validate: func(_ context.Context, in *streamv1.ValidateStreamKeyRequest) (*streamv1.ValidateStreamKeyResponse, error) {
			if in.GetStreamKey() != "dtv_good" {
				t.Errorf("stream key = %q", in.GetStreamKey())
			}
			return &streamv1.ValidateStreamKeyResponse{
				Valid: true, ChannelId: "chan-1", ChannelSlug: "douglas",
			}, nil
		},
	})

	ch, err := c.ValidateStreamKey(context.Background(), "dtv_good")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ch.ID != "chan-1" || ch.Slug != "douglas" {
		t.Fatalf("channel = %+v", ch)
	}
}

func TestValidateStreamKeyRejects(t *testing.T) {
	c := clientWith(&fakeService{
		validate: func(context.Context, *streamv1.ValidateStreamKeyRequest) (*streamv1.ValidateStreamKeyResponse, error) {
			return &streamv1.ValidateStreamKeyResponse{Valid: false}, nil
		},
	})

	if _, err := c.ValidateStreamKey(context.Background(), "dtv_bad"); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("error = %v, want ErrInvalidKey", err)
	}
}

// The failure direction that matters: control being unreachable must
// reject the stream, never admit it.
func TestValidateStreamKeyFailsClosed(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
	}{
		{"unavailable", status.Error(codes.Unavailable, "connection refused")},
		{"internal", status.Error(codes.Internal, "boom")},
		{"deadline", status.Error(codes.DeadlineExceeded, "too slow")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := clientWith(&fakeService{
				validate: func(context.Context, *streamv1.ValidateStreamKeyRequest) (*streamv1.ValidateStreamKeyResponse, error) {
					return nil, tt.err
				},
			})

			_, err := c.ValidateStreamKey(context.Background(), "dtv_any")
			if err == nil {
				t.Fatal("control failure admitted the stream — this must fail closed")
			}
			if !errors.Is(err, ErrUnavailable) {
				t.Fatalf("error = %v, want ErrUnavailable", err)
			}
		})
	}
}

func TestValidateStreamKeyAppliesItsBudget(t *testing.T) {
	c := clientWith(&fakeService{
		validate: func(ctx context.Context, _ *streamv1.ValidateStreamKeyRequest) (*streamv1.ValidateStreamKeyResponse, error) {
			deadline, ok := ctx.Deadline()
			if !ok {
				t.Error("no deadline on the outgoing context — the dependency is unbounded")
				return nil, errors.New("no deadline")
			}
			if remaining := time.Until(deadline); remaining > 250*time.Millisecond {
				t.Errorf("deadline is %s away, want about 200ms", remaining)
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	})

	started := time.Now()
	_, err := c.ValidateStreamKey(context.Background(), "dtv_slow")
	elapsed := time.Since(started)

	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("error = %v, want ErrUnavailable", err)
	}
	if elapsed > time.Second {
		t.Fatalf("took %s — the timeout is not being enforced", elapsed)
	}
}

func TestBreakerShortCircuitsAfterRepeatedFailure(t *testing.T) {
	calls := 0
	c := clientWith(&fakeService{
		validate: func(context.Context, *streamv1.ValidateStreamKeyRequest) (*streamv1.ValidateStreamKeyResponse, error) {
			calls++
			return nil, status.Error(codes.Unavailable, "down")
		},
	})

	for i := 0; i < 3; i++ {
		if _, err := c.ValidateStreamKey(context.Background(), "dtv_any"); err == nil {
			t.Fatal("expected failure")
		}
	}

	_, err := c.ValidateStreamKey(context.Background(), "dtv_any")
	if !errors.Is(err, ErrBreakerOpen) {
		t.Fatalf("error = %v, want ErrBreakerOpen", err)
	}
	if calls != 3 {
		t.Errorf("made %d RPCs, want 3 — the fourth should not have left the process", calls)
	}
}

// Session bookkeeping fails open: a control outage must not kill a live
// broadcast.
func TestSessionCallsFailOpen(t *testing.T) {
	c := clientWith(&fakeService{
		validate: func(context.Context, *streamv1.ValidateStreamKeyRequest) (*streamv1.ValidateStreamKeyResponse, error) {
			return &streamv1.ValidateStreamKeyResponse{Valid: true, ChannelId: "chan-1"}, nil
		},
		start: func(context.Context, *streamv1.StartSessionRequest) (*streamv1.StartSessionResponse, error) {
			return nil, status.Error(codes.Unavailable, "down")
		},
		end: func(context.Context, *streamv1.EndSessionRequest) (*streamv1.EndSessionResponse, error) {
			return nil, status.Error(codes.Unavailable, "down")
		},
	})

	id, err := c.StartSession(context.Background(), "chan-1", "ingest-0")
	if err == nil {
		t.Fatal("expected an error to be reported")
	}
	if id != "" {
		t.Errorf("session id = %q, want empty", id)
	}
	// The caller decides to continue; the client's job is to report, not
	// to decide. What it must NOT do is trip the validation breaker.
	if _, err := c.ValidateStreamKey(context.Background(), "x"); errors.Is(err, ErrBreakerOpen) {
		t.Error("session failures tripped the validation breaker")
	}

	if err := c.EndSession(context.Background(), "sess-1", session.EndServerShutdown, nil); err == nil {
		t.Error("expected EndSession to report the failure")
	}
}

func TestEndSessionMapsReasons(t *testing.T) {
	var got streamv1.EndReason
	c := clientWith(&fakeService{
		end: func(_ context.Context, in *streamv1.EndSessionRequest) (*streamv1.EndSessionResponse, error) {
			got = in.GetReason()
			return &streamv1.EndSessionResponse{}, nil
		},
	})

	if err := c.EndSession(context.Background(), "sess-1", session.EndReadTimeout, nil); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != streamv1.EndReason_END_REASON_READ_TIMEOUT {
		t.Fatalf("reason = %v, want END_REASON_READ_TIMEOUT", got)
	}
}

func TestEndSessionCarriesRenditions(t *testing.T) {
	var got *streamv1.EndSessionRequest
	c := clientWith(&fakeService{
		end: func(_ context.Context, in *streamv1.EndSessionRequest) (*streamv1.EndSessionResponse, error) {
			got = in
			return &streamv1.EndSessionResponse{}, nil
		},
	})

	err := c.EndSession(context.Background(), "sess-1", session.EndPublisherDisconnected, []string{"1080p", "720p"})
	if err != nil {
		t.Fatalf("EndSession() error = %v", err)
	}
	// The transcoder is the only component that knows what it actually
	// produced, and its summary arrives when the stream ends — so this
	// is the call that records it.
	if got := got.GetRenditions(); len(got) != 2 || got[0] != "1080p" {
		t.Fatalf("renditions = %v, want [1080p 720p]", got)
	}
}
