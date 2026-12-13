//go:build integration

// A real S3 origin, not a mock. A mocked object store encodes beliefs
// about S3 semantics, and discovering those beliefs are wrong is the
// point.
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
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/douglasedward/dougtv/services/media/transcoder/internal/store"
)

// The same image and identity file compose and the cluster run, so this
// test exercises the access rules the player actually meets.
const (
	seaweedImage = "chrislusf/seaweedfs:4.57"
	identityFile = "../../../../../infra/k8s/base/seaweedfs-s3.json"
	s3Port       = "8333/tcp"
)

func TestPutFileRoundTrip(t *testing.T) {
	ctx := context.Background()

	container, err := testcontainers.Run(ctx, seaweedImage,
		testcontainers.WithCmd("server", "-dir=/data", "-s3", "-s3.config=/etc/seaweedfs/s3.json"),
		// Copied, not bind-mounted: under Colima only $HOME is shared
		// into the VM, and a missing bind source arrives as an empty
		// directory that SeaweedFS then refuses to read as a file.
		testcontainers.WithFiles(testcontainers.ContainerFile{
			HostFilePath:      identityFile,
			ContainerFilePath: "/etc/seaweedfs/s3.json",
			FileMode:          0o644,
		}),
		testcontainers.WithExposedPorts(s3Port),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/healthz").WithPort(s3Port).WithStartupTimeout(60*time.Second)),
	)
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatalf("start seaweedfs: %v", err)
	}

	endpoint, err := container.PortEndpoint(ctx, s3Port, "")
	if err != nil {
		t.Fatalf("endpoint: %v", err)
	}

	up, err := store.New(store.Config{
		Endpoint:  endpoint,
		AccessKey: "dougtv",
		SecretKey: "dougtv-secret",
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

	// Fetch it back anonymously over plain HTTP, the way the player
	// will, rather than through the SDK — the SDK would hide a header
	// problem that a browser will not.
	url := "http://" + endpoint + "/dougtv-hls/" + key
	res, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	body, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()

	if res.StatusCode != http.StatusOK {
		t.Fatalf("anonymous GET = %s, want 200 — the player reads without credentials", res.Status)
	}
	if string(body) != string(payload) {
		t.Fatalf("anonymous GET returned %q, want %q", body, payload)
	}
	if got, want := res.Header.Get("Content-Type"), store.ContentType(key); got != want {
		t.Fatalf("Content-Type = %q, want %q", got, want)
	}
	if got, want := res.Header.Get("Cache-Control"), store.CacheControl(key); got != want {
		t.Fatalf("Cache-Control = %q, want %q — the uploader's correctness header was lost", got, want)
	}

	// The bucket is world-readable, so it must not be world-writable.
	req, _ := http.NewRequestWithContext(ctx, http.MethodPut, url, strings.NewReader("vandal"))
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("anonymous PUT: %v", err)
	}
	_ = res.Body.Close()
	if res.StatusCode < 400 {
		t.Fatalf("anonymous PUT = %s, want it refused", res.Status)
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
