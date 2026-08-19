# Go syntax and idioms, read out of `packages/go`

A tour of the language grounded in the two shared packages in this repo:
[`packages/go/health`](../packages/go/health) and
[`packages/go/telemetry`](../packages/go/telemetry). Every example is real code
from those files, not a toy.

---

## 1. Packages and the doc comment

[`health/health.go:1-7`](../packages/go/health/health.go#L1-L7)

```go
// Package health provides liveness and readiness HTTP handlers.
package health
```

A package is a **directory**, not a file. Every `.go` file in `packages/go/health/`
says `package health`, and they all share one namespace — `writeJSON` in
`health.go` is visible to `health_test.go` without any import. There's no
`export`/`import` between files in the same package.

The comment directly above `package X`, starting with the words `Package X`, is
the package doc. `go doc ./packages/go/health` renders it. Convention, not
syntax — but tooling (`godoc`, pkg.go.dev, linters) depends on it.

The import path is **module path + directory**:
`github.com/douglasedward/dougtv/packages/go/health`. The last path element
(`health`) is how you refer to it in code — there's no explicit "export name".

---

## 2. Imports

[`telemetry/telemetry.go:3-17`](../packages/go/telemetry/telemetry.go#L3-L17)

```go
import (
	"context"
	"errors"
	"sync"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)
```

Three things worth noting:

- **The blank line is meaningful to humans, not the compiler.** Convention:
  stdlib first, then third-party. `gofmt` sorts within each group but won't
  merge groups; `goimports` maintains it.
- **Aliasing** (`sdkmetric "…/sdk/metric"`). Without the alias, that package's
  name is `metric` — which collides with `go.opentelemetry.io/otel/metric` (the
  API vs the SDK). The `sdk` prefix is the OTel community convention.
- **Unused imports are a compile error.** Not a warning. This is deliberate and
  it's why `goimports`-on-save is basically mandatory.

`semconv "…/semconv/v1.26.0"` also shows Go's version-in-path scheme — the alias
is needed because the package's real name is `semconv` but the path ends in
`v1.26.0`.

---

## 3. Visibility is capitalization

There is no `public`/`private` keyword. An identifier starting with an uppercase
letter is exported from its package; lowercase is not.

| Identifier                                | Where                                                 | Visible outside `health`? |
| ----------------------------------------- | ----------------------------------------------------- | ------------------------- |
| `Registry`, `New`, `Check`                | [`health.go:30`](../packages/go/health/health.go#L30) | yes                       |
| `response`, `writeJSON`, `defaultTimeout` | [`health.go:24`](../packages/go/health/health.go#L24) | no                        |

This applies to **struct fields too**: `response.Status` is exported, so
`encoding/json` (a different package, using reflection) can read it. If you'd
written `status string`, JSON encoding would silently emit `{}`. That's the
single most common Go beginner bug, and it's why
[`health.go:24-27`](../packages/go/health/health.go#L24-L27) has an unexported
type with exported fields — perfectly normal.

---

## 4. Types: functions are values

[`health.go:22`](../packages/go/health/health.go#L22)

```go
type Check func(context.Context) error
```

`type X Y` defines a **new named type** with `Y`'s underlying structure. Here it
names a function signature, which makes `Check` a first-class value you can
store in a map, pass around, and call.

Note the parameter has no name — legal when you don't need it in a
signature-only declaration. Same trick at
[`health.go:106`](../packages/go/health/health.go#L106) where `_ *http.Request`
says "I must accept this to satisfy the signature, and I'm deliberately ignoring
it."

In the tests, a plain function literal becomes a `Check` with no conversion and
no `implements` clause:

```go
r.Register("postgres", func(context.Context) error { return nil })
```

---

## 5. Structs, zero values, and constructors

[`health.go:29-42`](../packages/go/health/health.go#L29-L42)

```go
type Registry struct {
	mu      sync.RWMutex
	checks  map[string]Check
	timeout time.Duration
}

func New() *Registry {
	return &Registry{
		checks:  make(map[string]Check),
		timeout: defaultTimeout,
	}
}
```

Several idioms stacked here:

**Zero values are meant to be useful.** `sync.RWMutex`'s zero value is a
ready-to-use unlocked mutex — that's why `mu` is never initialized. Same for
`sync.WaitGroup` and `sync.Once` at
[`telemetry.go:77`](../packages/go/telemetry/telemetry.go#L77). You never call a
constructor on those.

**Maps are the exception.** The zero value of a map is `nil`. Reading from a nil
map is fine (returns the zero value); _writing_ to one panics. That's the entire
reason `New()` exists — `make(map[string]Check)` allocates the hash table.
`Registry{}` would compile and then panic on the first `Register`.

**`New` is the constructor convention.** Called as `health.New()`, so
`health.NewRegistry()` would stutter. Returning `*Registry` (a pointer) is
required here: a `Registry` contains a mutex, and copying a mutex breaks it
(`go vet` will catch you).

**`&Registry{...}` is a composite literal + address-of in one expression.** No
`new` keyword needed, and unlike C, returning a pointer to a local is safe —
escape analysis moves it to the heap.

**`time.Duration` is a typed int64 of nanoseconds.** `2 * time.Second`
([`health.go:19`](../packages/go/health/health.go#L19)) is untyped-constant `2`
multiplied by a `Duration` — the result is a `Duration`. But `n * time.Second`
where `n` is an `int` variable is a compile error; you'd need
`time.Duration(n) * time.Second`. Go has no implicit numeric conversion,
anywhere.

---

## 6. Methods and receivers

Two receiver styles appear in this code, and the difference matters:

```go
func (r *Registry) Register(name string, c Check)   // health.go:46  — pointer
func (c Config) Validate() error                    // config.go:36  — value
```

A **value receiver** gets a copy. `Config` is small, immutable in use, and safe
to copy — value receiver is right. A **pointer receiver** shares the original;
required if you mutate (`Register` writes to the map) or if the struct contains a
mutex.

Rule of thumb: pick one style per type and stay consistent. Mixing is legal but
leads to surprises around interface satisfaction (a `*T` method set includes
value methods; a `T` method set does not include pointer methods).

Also: `Register(name string, c Check)` — parameters of the same type can share
it, as in `envOr(key, fallback string)` at
[`config.go:46`](../packages/go/telemetry/config.go#L46).

---

## 7. Interfaces are implicit

[`health.go:54-55`](../packages/go/health/health.go#L54-L55)

```go
func (r *Registry) ReadinessHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
```

`http.Handler` is a one-method interface: `ServeHTTP(ResponseWriter, *Request)`.
Nothing declares "implements Handler" — if the method set matches, it satisfies.
This is Go's core polymorphism model, and it's why you can define an interface
_in the consuming package_ for a type you don't own.

`http.HandlerFunc` is the **adapter idiom**, worth internalizing because you'll
write your own:

```go
type HandlerFunc func(ResponseWriter, *Request)
func (f HandlerFunc) ServeHTTP(w ResponseWriter, r *Request) { f(w, r) }
```

A named function type with a method on it. `http.HandlerFunc(fn)` is a _type
conversion_, not a call — it converts a plain function into a type that has
`ServeHTTP`. That's how a function becomes an interface value.

[`telemetry/http.go:9`](../packages/go/telemetry/http.go#L9) shows the companion
pattern, **middleware**: `func(http.Handler) http.Handler`. Take a handler,
return a wrapping handler. Compose by nesting:
`telemetry.Middleware(health.LivenessHandler())`.

---

## 8. Errors are values

Go has no exceptions. Errors are ordinary return values, and the last return is
`error` by convention.

**The `if err := …; err != nil` form**
([`health.go:79`](../packages/go/health/health.go#L79)) declares `err` scoped to
the `if`/`else` — it doesn't leak into the surrounding function. Use it whenever
you don't need the value afterward.

**Wrapping with `%w`**
([`telemetry.go:38`](../packages/go/telemetry/telemetry.go#L38)):

```go
return nil, fmt.Errorf("telemetry: build resource: %w", err)
```

`%w` (vs `%v`) records the original error inside the new one, so `errors.Is` /
`errors.As` can still find it up the stack. The `telemetry:` prefix is the
convention: error strings are lowercase, no trailing punctuation, and read as a
colon-joined chain when nested — `telemetry: trace exporter: connection refused`.

**`errors.Join`**
([`telemetry.go:81`](../packages/go/telemetry/telemetry.go#L81)) combines
multiple errors into one so a failed trace shutdown doesn't hide a failed metric
shutdown. Both `Shutdown` calls run regardless — the arguments are evaluated
before `Join`.

**Deliberately ignoring an error** uses the blank identifier
([`health.go:114`](../packages/go/health/health.go#L114)):

```go
_ = json.NewEncoder(w).Encode(v)
```

Headers are already written at that point, so there's nothing useful to do.
Writing `_ =` rather than nothing is the signal to a reader (and to `errcheck`)
that the omission is intentional.

---

## 9. `defer`

[`health.go:47-49`](../packages/go/health/health.go#L47-L49)

```go
r.mu.Lock()
defer r.mu.Unlock()
r.checks[name] = c
```

`defer` schedules a call to run when the **function** returns — not when the
block ends. Arguments are evaluated immediately, the call happens later. It runs
on panic too, which is what makes it safe for locks and file handles.

Deferred calls run LIFO. The classic misuse is `defer` inside a loop: the cleanup
piles up until the whole function exits. Note
[`health.go:64-65`](../packages/go/health/health.go#L64-L65) — `defer cancel()`
is at handler-function scope, so it fires when the request completes, exactly
right.

---

## 10. Multiple return, and the context pattern

[`health.go:64`](../packages/go/health/health.go#L64)

```go
ctx, cancel := context.WithTimeout(req.Context(), timeout)
defer cancel()
```

`:=` is short variable declaration with type inference; it requires **at least
one** variable on the left to be new. That's why `traceExp, err := …` at
[`telemetry.go:48`](../packages/go/telemetry/telemetry.go#L48) compiles even
though `err` already exists at
[`telemetry.go:27`](../packages/go/telemetry/telemetry.go#L27) — `traceExp` is
new. (Watch for shadowing here: inside an `if` block, `x, err := …` creates a
_new_ `err`, and assignments to it won't be visible outside.)

`context.Context` is the cancellation and deadline carrier. Conventions:

- It's always the first parameter, always named `ctx`.
- It's passed, never stored in a struct.
- `cancel` must always be called — even on the success path — or you leak the
  timer. Hence the unconditional `defer`.

The `Check` contract at [`health.go:21`](../packages/go/health/health.go#L21) —
"It must respect ctx" — is what makes the deadline real.
[`health_test.go:89-96`](../packages/go/health/health_test.go#L89-L96) shows the
receiving side:

```go
select {
case <-time.After(2 * time.Second):
	return nil
case <-ctx.Done():
	return ctx.Err()
}
```

`select` blocks until one case's channel operation is ready. `ctx.Done()` is a
channel that closes on cancellation; a closed channel is _always_ ready to
receive, so this returns immediately when the deadline hits. This is the single
most important concurrency pattern in Go, and it's the shape you'll write
hundreds of times in `ws-gateway`.

---

## 11. Goroutines and `sync`

[`health.go:67-90`](../packages/go/health/health.go#L67-L90) is the
fan-out/join pattern:

```go
var (
	wg      sync.WaitGroup
	mu      sync.Mutex
	results = make(map[string]string, len(checks))
	healthy = true
)

for name, check := range checks {
	wg.Add(1)
	go func(name string, check Check) {
		defer wg.Done()
		...
	}(name, check)
}
wg.Wait()
```

- **`var (...)`** groups declarations. Note mixed forms inside:
  `wg sync.WaitGroup` declares a type (zero value ready), `healthy = true` infers
  from the value.
- **`go f()`** starts a goroutine. It returns immediately; the function runs
  concurrently.
- **`WaitGroup`**: `Add` before launching (never inside the goroutine — a race
  with `Wait`), `defer wg.Done()` as the first line so it fires even on panic,
  `Wait` blocks until the counter hits zero.
- **The map needs a mutex.** Go maps are not safe for concurrent writes, and
  unlike most languages the runtime _detects_ this and hard-crashes the process.
  `go test -race` is the tool for finding these; make it a habit.
- **Passing `name, check` as goroutine params** was mandatory before Go 1.22,
  when the loop variable was reused across iterations and every goroutine saw
  the last value. This module is on `go 1.26` ([`go.mod:3`](../go.mod#L3)), where
  loop variables are per-iteration, so closing over them directly would now be
  correct. The explicit form is still fine and unambiguous — just know that if
  you see "always pass loop vars as args" cited as a hard requirement, it's
  describing pre-1.22 Go.

**The snapshot at
[`health.go:56-62`](../packages/go/health/health.go#L56-L62)** is a pattern to
note: copy the map under `RLock`, release, _then_ do slow work. `RWMutex` allows
many concurrent readers or one writer. Holding the lock across the check calls
would serialize every readiness probe behind the slowest dependency.

**`sync.Once`** at
[`telemetry.go:77-84`](../packages/go/telemetry/telemetry.go#L77-L84):

```go
var once sync.Once
shutdown := func(ctx context.Context) error {
	var err error
	once.Do(func() { err = errors.Join(...) })
	return err
}
```

`Do` runs its argument exactly once, ever, even under concurrent calls. This is a
**closure** — `shutdown` captures `once`, `tp`, and `mp` from the enclosing scope
and keeps them alive after `Init` returns. Returning a closure as a cleanup
handle is very idiomatic Go (compare `context.WithTimeout` returning `cancel`).

One subtlety worth seeing: `err` is declared _inside_ `shutdown`, so the second
call returns `nil` rather than replaying the first call's error.
[`telemetry_test.go:41-52`](../packages/go/telemetry/telemetry_test.go#L41-L52)
pins that behavior.

---

## 12. Slices, `append`, and variadics

[`telemetry.go:41-67`](../packages/go/telemetry/telemetry.go#L41-L67)

```go
traceOpts := []sdktrace.TracerProviderOption{
	sdktrace.WithResource(res),
	sdktrace.WithSampler(...),
}
...
traceOpts = append(traceOpts, sdktrace.WithBatcher(traceExp))
...
tp := sdktrace.NewTracerProvider(traceOpts...)
```

- `[]T{...}` is a slice literal. A slice is a view (pointer, length, capacity)
  over a backing array.
- `append` may reallocate, so you **must** reassign the result. The real trap is
  `s2 := append(s, x)` silently sharing a backing array with `s`.
- `f(xs...)` **spreads** a slice into a variadic parameter.
  `NewTracerProvider(opts ...Option)` accepts either individual args or one
  spread slice, not both.

The `WithResource` / `WithSampler` / `WithEndpoint` calls are the **functional
options pattern** — each returns a function that mutates a config struct. It's
how Go libraries do optional named parameters, since the language has neither.
You'll write this yourself for `ws-gateway`'s server config.

---

## 13. Struct tags

[`health.go:24-27`](../packages/go/health/health.go#L24-L27)

```go
type response struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks"`
}
```

The backtick string after a field is a **tag** — an arbitrary string literal
attached to the field, readable at runtime via reflection. `encoding/json` reads
the `json:"..."` key to map Go's `Status` to wire `status`. Common additions:
`json:"checks,omitempty"`, `json:"-"` to skip a field entirely.

Tags are unvalidated by the compiler — a typo like `jsn:"status"` compiles and
silently does nothing. `go vet` catches the malformed cases.

---

## 14. `any` and the empty interface

[`health.go:111`](../packages/go/health/health.go#L111):
`func writeJSON(w http.ResponseWriter, code int, v any)`

`any` is an alias for `interface{}` — the interface with no methods, which every
type satisfies. It's how `writeJSON` accepts both a `response` struct
([`health.go:99`](../packages/go/health/health.go#L99)) and a
`map[string]string` ([`health.go:107`](../packages/go/health/health.go#L107)).
Modern Go prefers `any`; generics would be over-engineering here since
`json.Encode` takes `any` anyway.

---

## 15. Testing

Go's test framework is stdlib, no assertion library needed. Files end
`_test.go`, functions are `func TestXxx(t *testing.T)`, run with `go test ./...`.

**These tests are in the same package** (`package health`, not `health_test`),
which makes them white-box — that's how
[`health_test.go:88`](../packages/go/health/health_test.go#L88) can set the
unexported `r.timeout` and how
[`health_test.go:50`](../packages/go/health/health_test.go#L50) can unmarshal
into the unexported `response`. The alternative, `package health_test`, forces
you to test only the public API. Both are valid; same-package is more common
when you need to inject a timeout.

**`Fatalf` vs `Errorf`**
([`health_test.go:46`](../packages/go/health/health_test.go#L46) vs
[`:54`](../packages/go/health/health_test.go#L54)): `Fatal*` stops this test
immediately, `Error*` marks failure and continues. Rule: `Fatal` when continuing
would panic or produce noise (a failed unmarshal means `body` is garbage),
`Error` when you want to see all failures at once.

Note `Fatalf` may only be called from the test goroutine — calling it inside a
`go func` doesn't do what you expect.

**Failure message convention:** `got = X, want Y`. These tests follow it
consistently, e.g. `t.Fatalf("status = %d, want 200", rec.Code)`. `%+v` prints
struct field names; `%q` adds quotes, which is how you spot a trailing space.

**Table-driven tests**
([`config_test.go:6-60`](../packages/go/telemetry/config_test.go#L6-L60)) are
_the_ Go testing idiom:

```go
tests := []struct {
	name string
	env  map[string]string
	want Config
}{
	{name: "defaults when nothing is set", ...},
}

for _, tt := range tests {
	t.Run(tt.name, func(t *testing.T) { ... })
}
```

That's an **anonymous struct type** declared inline. `t.Run` creates a subtest
with its own `*testing.T`, so you get per-case pass/fail and can target one with
`go test -run TestFromEnv/defaults`.

**`got != tt.want`** on a struct
([`config_test.go:56`](../packages/go/telemetry/config_test.go#L56)) works
because `Config` is _comparable_ — all fields are strings and a float64. Add a
slice, map, or function field and this becomes a compile error, at which point
you'd reach for `reflect.DeepEqual` or `go-cmp`.

**`t.Setenv`**
([`config_test.go:53`](../packages/go/telemetry/config_test.go#L53)) sets an env
var and restores it automatically at test end. It also marks the test as
non-parallel-safe — calling `t.Parallel()` alongside it panics, which is exactly
the guardrail you want.

**`t.Cleanup`**
([`telemetry_test.go:18`](../packages/go/telemetry/telemetry_test.go#L18))
registers teardown that runs LIFO after the test, including subtests. Preferred
over `defer` in tests because it survives helper-function boundaries.

**`httptest`**
([`health_test.go:14-15`](../packages/go/health/health_test.go#L14-L15)):
`NewRecorder()` is a fake `ResponseWriter` capturing code/headers/body;
`NewRequest` builds a request without a network. Then you call `ServeHTTP`
directly — no server, no ports, microsecond tests. This is the payoff of
`http.Handler` being an interface.

---

## The three things to internalize first

1. **Zero values and `make`.** Mutexes/WaitGroups/Onces work at zero; maps and
   channels need `make`. This distinction explains why `New()` exists in
   [`health.go:37`](../packages/go/health/health.go#L37).
2. **`ctx.Done()` in a `select`.** Every blocking operation in `ws-gateway`
   needs this arm, or graceful shutdown becomes a hang.
3. **Errors are values you wrap with `%w` and check with
   `if err := …; err != nil`.** No exceptions means every failure path is
   visible in the code — verbose, and the reason Go services stay legible under
   pressure.

**Next topic worth a pass:** channels and backpressure — buffered channels,
`select` with `default`, and the "drop vs block vs disconnect" decision behind
the no-unbounded-queues rule in [`CLAUDE.md`](../CLAUDE.md).
