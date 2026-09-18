//go:build integration

// Real MinIO, not a mock. A mocked object store encodes beliefs about
// S3 semantics, and discovering those beliefs are wrong is the point.
//
// Behind a build tag so `make test` keeps working without Docker.
// `make test-int` runs it.
package store_test

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	tcminio "github.com/testcontainers/testcontainers-go/modules/minio"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/store"
)

func TestPutFileRoundTrip(t *testing.T) {
	ctx := context.Background()

	// quay.io, not Docker Hub: MinIO withdrew minio/minio there. See
	// CLAUDE.md's Tooling traps.
	container, err := tcminio.Run(ctx, "quay.io/minio/minio:RELEASE.2025-04-22T22-12-26Z")
	if err != nil {
		t.Fatalf("start minio: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("terminate: %v", err)
		}
	})

	endpoint, err := container.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}

	up, err := store.New(store.Config{
		Endpoint:  endpoint,
		AccessKey: container.Username,
		SecretKey: container.Password,
		Bucket:    "dougtv-hls",
		Timeout:   10 * time.Second,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := up.EnsureBucket(ctx); err != nil {
		t.Fatalf("EnsureBucket: %v", err)
	}

	local := filepath.Join(t.TempDir(), "seg_00001.ts")
	payload := []byte("not really mpeg-ts, but bytes are bytes")
	if err := os.WriteFile(local, payload, 0o600); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	key := "live/demo/1080p/seg_00001.ts"
	if err := up.PutFile(ctx, key, local, store.ContentType(key)); err != nil {
		t.Fatalf("PutFile: %v", err)
	}

	// Fetch it back over plain HTTP the way the player will, rather
	// than through the SDK — the SDK would hide a content-type or
	// header problem that a browser will not.
	res, err := http.Get("http://" + endpoint + "/dougtv-hls/" + key)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer func() { _ = res.Body.Close() }()

	// 403 here is expected: the bucket is private until the anonymous
	// download policy is applied, which infra/compose and the k8s Job
	// both do. What matters is that the object exists.
	if res.StatusCode == http.StatusNotFound {
		t.Fatalf("object was not stored: %s", res.Status)
	}

	obj, err := up.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer func() { _ = obj.Close() }()

	got, err := io.ReadAll(obj)
	if err != nil {
		t.Fatalf("read object: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("round-tripped %q, want %q", got, payload)
	}
}
