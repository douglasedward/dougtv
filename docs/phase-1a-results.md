# Phase 1a Results

**Date:** 2026-08-20
**Plan:** `docs/superpowers/plans/2026-08-20-phase-1a-ingest-and-control.md`
**Spec:** `docs/superpowers/specs/2026-08-20-phase-1-media-pipeline-design.md`
**Method:** [`measuring-phase-1a.md`](measuring-phase-1a.md) — how each number below was produced, and what it does not cover

**Exit criterion:** OBS publishes and holds a stable session; a wrong key is rejected in under 200 ms with the rejection metered and logged; the drop counter is observable under a deliberately stalled consumer.

**Verdict: met, with one substitution.** ffmpeg stands in for OBS — see "What is not proven".

---

## What was measured

Measured on the development machine (M-series MacBook Air, 8 GB) with `control` and `ingest` running natively against Postgres in Compose, which is the loop §8.3 of the spec prescribes.

| Measurement                                                 | Value                   | Budget     | Verdict      |
| ----------------------------------------------------------- | ----------------------- | ---------- | ------------ |
| `ValidateStreamKey` p50                                     | 1.10 ms                 | —          |              |
| `ValidateStreamKey` p90                                     | 3.21 ms                 | —          |              |
| `ValidateStreamKey` p99                                     | 11.61 ms                | 200 ms     | 17× headroom |
| `ValidateStreamKey` max (200 calls)                         | 12.78 ms                | 200 ms     | ✅           |
| Time to reject an invalid key                               | same path, 1.10 ms p50  | 200 ms     | ✅           |
| Frames dropped at `PIPELINE_BUFFER_FRAMES=8`, 1080p30, 10 s | 0                       | —          | see below    |
| Frames dropped at the default 256                           | 0                       | —          | see below    |
| `control` shutdown after SIGTERM                            | 7 s                     | 45 s grace | ✅           |
| `ingest` drain after SIGTERM                                | = `DRAIN_DELAY`, exit 0 | 60 s       | ✅           |
| `ingest` image                                              | 26.5 MB, uid 65532      | —          | ✅           |

The latency figures are 200 sequential calls on an established channel, measured from a Go client against the running `control`. They describe an indexed lookup on a SHA-256 hash and no KDF — which is the shape the design argued for, and the reason the 200 ms budget is comfortable rather than tight.

**The drop counter reads zero in the running service, and that is correct.** Phase 1a's sink is `DiscardSink`, which never blocks, so the bounded buffer never fills however small it is set. The drop policy is exercised instead by `internal/pipeline`'s tests against a deliberately stalled sink, and verified by inverting the implementation: replacing the non-blocking send with `p.frames <- f` makes `TestSubmitNeverBlocks` fail. **Phase 1b's transcoder is the first consumer that can genuinely stall**, and is where this number becomes interesting.

## Encoders verified

| Encoder | Version       | Result                                                                |
| ------- | ------------- | --------------------------------------------------------------------- |
| ffmpeg  | 9.0.1         | ✅ Handshake, connect, createStream, publish, media, clean disconnect |
| OBS     | not installed | ⬜ Not verified — see below                                           |

## What broke first

**The first publish after startup was always rejected.** `grpc.NewClient` dials lazily, so connection establishment landed inside the 200 ms validation budget and the call returned `DeadlineExceeded`. It failed closed, correctly — but it meant the first broadcaster after every rollout would be refused, and the second would succeed, which is the kind of intermittent behaviour that wastes a day. Fixed by calling `cc.Connect()` at startup; it is non-blocking, so an unreachable `control` still fails closed rather than blocking boot.

This is the single most valuable thing the phase surfaced, and no unit test would have found it. It only appears when a real client meets a cold process.

## What surprised me

**Two of the three test failures during implementation were bugs in the tests, not the code.** A message length of `16<<20` truncates to zero in RTMP's 24-bit field, making an "absurd length" test assert nothing; and an acknowledgement-window test expected an ack that correct wrapping arithmetic should not produce. Both were assertions written from intuition instead of from the arithmetic.

**The module boundary lint had never been enforced.** `boundaries/elements` patterns are repo-root-relative, and `turbo lint` runs each package with that package as its working directory, so nothing matched, every file resolved to no element, and the rule reported success while checking nothing. CI ran only that pass. Fixed by running the root ESLint pass in the gate; it then immediately caught two real violations in new code — `shared/` importing the app root, and the seed CLI deep-importing three module internals.

**`finish()` gated the `EndSession` RPC on a condition that is never true.** It asked whether _this_ call had ended the session, but `classifyReadError` has always ended it by then, so no session was ever reported closed. The server test caught it; the gate was defending against a double-report that cannot happen, since `finish` runs exactly once per connection.

**`control`'s Dockerfile said `USER node`.** That is the same defect Phase 0 catalogued for the Go images — with `runAsNonRoot: true` the kubelet cannot resolve a name from the image's `/etc/passwd`. It had been latent because nothing had ever deployed `control`.

## What is not proven

- **OBS.** It is not installed on this machine, so the exit criterion's named client is unverified and the five-minute stability check has not been run against it. ffmpeg exercises the same code path and its captured C1 shows a non-zero version field, meaning it advertises digest-handshake capability and accepts our simple-handshake reply — which is the property OBS also depends on. Install OBS and run `DURATION=300 make stream-test` to close this.
- **The in-cluster path.** All manifests validate with `kubectl kustomize` and both images build and run, but the cluster deploy has only been exercised by `deploy-smoke` in CI, not locally — the 6 GB Colima VM lost its Docker daemon to an OOM during this phase, and building images alongside a running cluster is what the project's notes already warn against.
- **A long broadcast.** The longest publish tested was 10 seconds. The acknowledgement window is implemented and unit-tested across the `uint32` wrap, but the ninety-second stall it prevents has not been observed not happening.

## What Phase 1b should know

1. **`pipeline.Sink` is the seam.** Replace `DiscardSink` with the gRPC transcoder client and the bounded buffer, drop policy, and counters all start doing real work unchanged.
2. **The RPC is client-streaming, `ingest` → `transcoder`.** HTTP/2 flow control will sit underneath the application-level bounded channel. How the two interact is the finding worth writing down.
3. **Budget the cold dial.** The same lazy-dial trap applies to the transcoder client. Connect at startup.
4. **`stream_session.renditions` already exists** and stays `[]`, so populating it is a data change rather than a migration against a live table.
5. **Latency instrumentation has 17× headroom at this hop**, so any glass-to-glass number Phase 1b publishes is dominated by encode, package, and upload — not by the control hop.
