# How Phase 1a was measured

Companion to [`phase-1a-results.md`](phase-1a-results.md), which records _what_ the numbers were. This records _how_ they were produced, so a future reader can reproduce them, distrust them for the right reasons, or improve the method.

The phase exit criterion is a measurement, not a feature, so the instrument matters as much as the result. Where a number is weak, that is said here rather than smoothed over.

---

## The measurements, and what each one answers

| Measurement                     | Question it answers                                 | Instrument                                                           | Reproducible?            |
| ------------------------------- | --------------------------------------------------- | -------------------------------------------------------------------- | ------------------------ |
| `ValidateStreamKey` percentiles | Is the 200 ms budget comfortable or tight?          | Throwaway Go client, 200 sequential RPCs                             | Yes — program below      |
| Frames dropped                  | Does the bounded buffer shed load as designed?      | `internal/pipeline` tests + a live run at `PIPELINE_BUFFER_FRAMES=8` | Yes — `go test`          |
| Drain behaviour                 | Does `/readyz` fail before the listener closes?     | `curl` against a real binary mid-SIGTERM                             | Yes — script below       |
| Failure directions              | Does auth fail closed and bookkeeping fail open?    | Killing `control` mid-publish                                        | Yes — script below       |
| Image shape                     | Non-root, small, and does it contain what it needs? | `docker inspect` + a `node -e` probe                                 | Yes                      |
| End-to-end path                 | Is a session opened, closed, and a bad key refused? | `scripts/stream-test.sh`                                             | Yes — `make stream-test` |

Everything was measured with `control` and `ingest` running **natively** against Postgres in Compose. That is the loop §8.3 of the spec prescribes, and it matters for the numbers: ffmpeg and the Go services got real cores rather than a slice of a 6 GB VM.

---

## 1. The control hop percentiles

**Question.** The spec fixes a 200 ms budget on `ingest → control` stream-key validation and makes it fail closed. Is that budget generous or is the design living near its limit?

**Why not the metrics pipeline.** `ingest` records `ingest_control_call_duration_seconds` as an OTel histogram, which is the right instrument in production. But reading it requires a collector and Prometheus, and standing the observability stack up alongside everything else is exactly the workload that OOM'd the VM during this phase. For a one-off number, a direct client is cheaper and more honest — it measures the RPC rather than the export path.

**Instrument.** A throwaway Go program, deliberately not committed. Save as `latency.go` at the repo root and `go run latency.go` with `control` running:

```go
//go:build ignore

package main

import (
	"context"
	"fmt"
	"sort"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	streamv1 "github.com/douglasedward/dougtv/packages/proto/gen/go/dougtv/stream/v1"
)

func main() {
	cc, _ := grpc.NewClient("localhost:50051",
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer cc.Close()
	cc.Connect()
	svc := streamv1.NewStreamServiceClient(cc)

	// Warm the channel so we measure the RPC, not the dial. Skipping this
	// is what makes the first call look like a 200 ms outlier.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_, _ = svc.ValidateStreamKey(ctx, &streamv1.ValidateStreamKeyRequest{StreamKey: "warm"})
	cancel()

	const n = 200
	samples := make([]float64, 0, n)
	for i := 0; i < n; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		start := time.Now()
		_, err := svc.ValidateStreamKey(ctx,
			&streamv1.ValidateStreamKeyRequest{StreamKey: "dtv_not_a_real_key_but_shaped_right"})
		cancel()
		if err != nil {
			fmt.Println("error:", err)
			return
		}
		samples = append(samples, float64(time.Since(start).Microseconds())/1000.0)
	}

	sort.Float64s(samples)
	p := func(q float64) float64 { return samples[int(float64(len(samples)-1)*q)] }
	fmt.Printf("ValidateStreamKey over %d calls (ms): p50=%.2f p90=%.2f p99=%.2f max=%.2f\n",
		n, p(0.50), p(0.90), p(0.99), samples[len(samples)-1])
}
```

**Result.** `p50=1.10 p90=3.21 p99=11.61 max=12.78` — 17× headroom at p99.

**Three deliberate choices, and what each costs.**

- **The key is invalid.** It is shaped like a real key but matches nothing, so the query is a unique-index probe that misses. A hit and a miss cost the same on an index of this size, and using a fake key means the measurement leaves no session rows behind.
- **The channel is warmed first.** Without the warm-up the first sample includes connection establishment and reads ~200 ms. That is not noise — it is the real cold-start defect described in the results — but averaging it into a steady-state percentile would describe neither honestly.
- **Calls are sequential.** This measures latency, not throughput, and says nothing about behaviour under concurrent publishers. Phase 3 is where concurrency gets measured properly.

**What it does not cover.** One process, one machine, localhost, no TLS, no network hop, no contention, and `control` had a warm V8 and a warm connection pool. In-cluster numbers will be worse and should be re-measured from the histogram once the observability stack is up.

---

## 2. Frames dropped — a measurement that correctly reads zero

**Question.** Does the bounded buffer shed load to a keyframe boundary instead of blocking the read loop or growing without limit?

**Live procedure.** Run `ingest` with a deliberately tiny buffer and publish a demanding stream:

```bash
PIPELINE_BUFFER_FRAMES=8 ./ingest &
ffmpeg -re -f lavfi -i "testsrc=size=1920x1080:rate=30" \
       -t 10 -c:v libx264 -preset ultrafast -g 60 \
       -f flv "rtmp://localhost:1935/live/$STREAM_KEY"
```

**Result: zero drops, and that is the correct answer.** Phase 1a's sink is `DiscardSink`, which returns immediately. The consumer never falls behind, so a buffer of 8 is as sufficient as a buffer of 256. **There is no load to shed until something downstream can be slow**, and Phase 1b's transcoder is the first thing that can.

**So the real instrument is the test suite.** `internal/pipeline` drives the policy against a sink that blocks until released, which is the only way to observe the behaviour today:

```bash
go test ./services/edge/ingest/internal/pipeline/ -race -v
```

**And the test was checked for teeth.** A guard nobody has watched fail is not evidence, so the non-blocking send was temporarily replaced with a plain `p.frames <- f`:

```
with a blocking send:   FAIL  Submit blocked against a stalled sink
with the drop policy:   ok
```

That inversion is what makes the passing result mean something. The same technique was used on the cross-schema foreign-key guard, where adding `.references(() => users.id)` produced:

```
constraint_name: "channels_user_id_users_id_fk"
from_schema: "channel"  →  to_schema: "identity"
```

**Recommendation for 1b.** Once the transcoder is the sink, re-run the live procedure. The number stops being zero, and the interesting question becomes how application-level dropping interacts with HTTP/2 flow control underneath it.

---

## 3. Drain behaviour

**Question.** Does readiness fail _before_ the listener closes, and does liveness deliberately stay healthy?

**Procedure.** Probe a real binary on both sides of a SIGTERM:

```bash
go build -o /tmp/ingest ./services/edge/ingest/cmd/ingest
DRAIN_DELAY=2s /tmp/ingest & PID=$!
sleep 2
curl -s -o /dev/null -w '%{http_code}' localhost:8080/readyz   # before
kill -TERM $PID
sleep 1
curl -s localhost:8080/readyz                                  # during
curl -s localhost:8080/healthz                                 # during
wait $PID; echo "exit=$?"
```

**Result.**

| Probe      | Before drain          | During drain                |
| ---------- | --------------------- | --------------------------- |
| `/readyz`  | `200 {"status":"ok"}` | `503 {"status":"draining"}` |
| `/healthz` | `200`                 | `200`                       |

Exit 0, and the process served for exactly `DRAIN_DELAY`. Liveness staying 200 is the load-bearing part: a draining pod is shutting down on purpose, and failing liveness would have the kubelet restart it mid-drain.

---

## 4. Failure directions, by killing things

**Question.** The spec assigns opposite failure directions to two calls on the same hop. Do they actually behave that way when `control` disappears?

**Procedure.** Start a long publish, kill `control` in the middle of it, then attempt a second publish while it is still down:

```bash
ffmpeg -re -f lavfi -i "testsrc=size=640x360:rate=30" -t 20 \
       -c:v libx264 -preset ultrafast -g 60 \
       -f flv "rtmp://localhost:1935/live/$STREAM_KEY" &
FF=$!
sleep 6
lsof -nP -iTCP:3000 -sTCP:LISTEN -t | xargs kill -9   # control dies mid-stream
sleep 4
kill -0 $FF && echo "stream survived"

# and a new publish while control is down
ffmpeg -f lavfi -i "testsrc=size=320x240:rate=15" -t 3 -c:v libx264 \
       -f flv "rtmp://localhost:1935/live/$STREAM_KEY"
```

**Result — both directions demonstrated in one experiment:**

| Event                           | Behaviour                                               | Direction       |
| ------------------------------- | ------------------------------------------------------- | --------------- |
| `control` killed mid-publish    | Live stream survived                                    | fail **open**   |
| New publish while down          | `stream key rejected`                                   | fail **closed** |
| Session row could not be closed | `ERROR could not close session row`, nothing else broke | fail **open**   |

This is the most economical measurement in the phase: one kill exercises three decisions that are otherwise only assertions in a design document.

---

## 5. Image shape

**Question.** Are the images non-root, small, and do they contain the files they load at runtime?

```bash
docker inspect ingest:test --format '{{.Config.User}} / {{.Config.ExposedPorts}}'
#   65532:65532 / map[1935/tcp:{} 8080/tcp:{}]

docker images ingest:test --format '{{.Size}}'
#   26.5MB

# control loads .proto at runtime through proto-loader, and pnpm deploy
# copies only what `files` declares — so this probe is not academic.
docker run --rm --entrypoint node control:test -e "
  const {dirname,join}=require('path');
  const r=dirname(require.resolve('@dougtv/proto/package.json'));
  console.log(require('fs').existsSync(join(r,'dougtv/stream/v1/stream.proto')));"
#   true
```

That last probe caught nothing only because the plan had already anticipated it. Without `dougtv` in the proto package's `files` array, `control` would start fine locally and fail to start in the image — the kind of defect that surfaces in CI and looks like a cluster problem.

**Build timing is a measurement too.** With the k3d cluster stopped, `docker build` for `ingest` took **39 s**. The project's notes record the same build not finishing in 10 minutes with the cluster and observability stack running. Stop the cluster before building; it is the difference between a coffee and an afternoon.

---

## Measurement mistakes made during this phase

Recorded because each one produced a confident, wrong number before it was caught.

**Killing the wrapper instead of the process.** `pnpm start` and `go run` both fork a child. `kill -TERM $!` reaches the wrapper, the child keeps running, and the "shutdown took 0s, exit 1" reading describes nothing. Both drain measurements were re-taken against a **built binary** with the PID of the actual process. If a shutdown measurement looks impossibly fast, this is why.

**Orphans holding the port.** A survivor from the previous mistake kept port 8080, so the next run died on bind while `curl` cheerfully answered from the orphan. The reading looked like a working service that logged a fatal error. Free the ports before measuring:

```bash
lsof -nP -iTCP:8080 -iTCP:1935 -sTCP:LISTEN -t | xargs -r kill -9
```

**Asserting from intuition instead of arithmetic.** Two test expectations were wrong in ways that made them assert nothing: `16<<20` as an "absurd" RTMP message length truncates to **zero** in a 24-bit field, and an acknowledgement-window case expected an ack that correct wrapping subtraction should not produce. Both were caught only because the implementation disagreed with them.

**Trusting a green gate.** `pnpm lint` reported success while the module-boundary rule matched no files and enforced nothing. A passing check is evidence only if it has been seen to fail.

---

## What Phase 1b should measure differently

1. **Read the histogram, not a bespoke client.** Once the observability stack is up, `ingest_control_call_duration_seconds` gives real percentiles under real traffic, and the throwaway program above can be retired.
2. **Publish a breakdown, not a figure.** The glass-to-glass number is only defensible as `receive | encode | package | upload | player buffer`. The control hop has 17× headroom, so it will not be the term that matters.
3. **Calibrate the automated number once.** `EXT-X-PROGRAM-DATE-TIME` and spans can both be wrong in the same direction; a photograph of a millisecond clock beside the player cannot.
4. **Re-run the drop measurement.** It reads zero today only because nothing downstream can stall. With a real transcoder it becomes the interesting number in the phase.
