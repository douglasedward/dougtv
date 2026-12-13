// Package store puts HLS output into an S3-compatible origin (SeaweedFS
// today; MinIO until it withdrew its images — plan deviation 6). The
// client is minio-go, which is a generic S3 SDK, not a MinIO binding.
//
// transcoder is the only writer to this bucket. Nothing else in the
// system PUTs to it, and the player only ever GETs.
package store

import (
	"context"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/metrics"
)

// Config is everything needed to reach the bucket.
type Config struct {
	Endpoint  string
	AccessKey string
	SecretKey string
	Bucket    string
	UseSSL    bool

	// Timeout bounds a single object PUT. A segment that cannot be
	// stored within a few segment durations is not worth waiting for —
	// the live edge has moved on.
	Timeout time.Duration
}

// Uploader writes objects to one bucket.
type Uploader struct {
	client  *minio.Client
	bucket  string
	timeout time.Duration
}

// New builds an uploader. It does not contact the server: an
// unreachable S3 origin must not stop the service from starting, for the
// same reason an unreachable control does not stop ingest.
func New(cfg Config) (*Uploader, error) {
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("store: bucket is required")
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}

	client, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: cfg.UseSSL,
	})
	if err != nil {
		return nil, fmt.Errorf("store: client: %w", err)
	}
	return &Uploader{client: client, bucket: cfg.Bucket, timeout: cfg.Timeout}, nil
}

// Bucket is the bucket every key lands in.
func (u *Uploader) Bucket() string { return u.bucket }

// EnsureBucket creates the bucket if it is missing. In every deployed
// environment the bucket is created by configuration; this exists so a
// test does not have to.
func (u *Uploader) EnsureBucket(ctx context.Context) error {
	exists, err := u.client.BucketExists(ctx, u.bucket)
	if err != nil {
		return fmt.Errorf("store: bucket exists: %w", err)
	}
	if exists {
		return nil
	}
	if err := u.client.MakeBucket(ctx, u.bucket, minio.MakeBucketOptions{}); err != nil {
		return fmt.Errorf("store: make bucket: %w", err)
	}
	return nil
}

// PutFile uploads one local file under key.
func (u *Uploader) PutFile(ctx context.Context, key, localPath, contentType string) error {
	ctx, cancel := context.WithTimeout(ctx, u.timeout)
	defer cancel()

	kind := "segment"
	if strings.HasSuffix(key, ".m3u8") {
		kind = "playlist"
	}

	started := time.Now()
	_, err := u.client.FPutObject(ctx, u.bucket, key, localPath, minio.PutObjectOptions{
		ContentType:  contentType,
		CacheControl: CacheControl(key),
	})
	record(ctx, kind, err, started)

	if err != nil {
		return fmt.Errorf("store: put %s: %w", key, err)
	}
	return nil
}

// Get reads an object back. Used by tests and by nothing on the live
// path — transcoder writes, the player reads.
func (u *Uploader) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	obj, err := u.client.GetObject(ctx, u.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("store: get %s: %w", key, err)
	}
	return obj, nil
}

func record(ctx context.Context, kind string, err error, started time.Time) {
	outcome := "ok"
	if err != nil {
		outcome = "error"
		if metrics.SegmentUploadFailures != nil {
			metrics.SegmentUploadFailures.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind)))
		}
	}
	if metrics.SegmentUploadDuration != nil {
		metrics.SegmentUploadDuration.Record(ctx, time.Since(started).Seconds(),
			metric.WithAttributes(
				attribute.String("kind", kind),
				attribute.String("outcome", outcome),
			))
	}
}

// ContentType maps an object key to what the player expects to be told.
func ContentType(key string) string {
	switch path.Ext(key) {
	case ".ts":
		return "video/mp2t"
	case ".m3u8":
		return "application/vnd.apple.mpegurl"
	default:
		return "application/octet-stream"
	}
}

// CacheControl is a correctness header, not a tuning knob. See the
// package tests for what each value prevents.
func CacheControl(key string) string {
	if path.Ext(key) == ".m3u8" {
		return "no-cache, no-store, must-revalidate"
	}
	return "public, max-age=31536000, immutable"
}
