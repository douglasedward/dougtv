# AI Workflow Rules

## Approach

Work is phase-driven and plan-driven. Each phase has a design spec in
`docs/superpowers/specs/` and an implementation plan in
`docs/superpowers/plans/`, written just before the phase starts. Plans are
executed task by task with the superpowers `subagent-driven-development` or
`executing-plans` skill. Implement against the plan and spec; do not infer or
invent behaviour. Phase 1 is split into two plans (1a, 1b); every other
phase gets one.

The project's goal is depth for learning, so when choosing between
approaches, prefer the one that exposes the hard problem over the one that
hides it behind a library, unless the plan says otherwise.

## Scoping Rules

- One plan task at a time, committed on its own.
- Prefer small, verifiable increments over large speculative changes.
- Do not combine unrelated system boundaries (e.g. a `control` module and a Go
  service) in one step unless the plan task does.
- Do not create a service directory ahead of the phase that builds it.

## When to Split Work

Split a step if it combines:

- a contract change (`.proto`) with its consumers' behaviour changes;
- Go service code with Kubernetes/CI changes;
- behaviour not defined by the current plan or spec.

If a change cannot be verified end to end quickly, the scope is too broad.

## Handling Missing Requirements

- Do not invent behaviour not in the spec, plan or these context files.
- If a requirement is ambiguous, resolve it in the spec or plan before
  implementing, and flag the deviation inline as the plans already do.
- If a requirement is missing, add it under Open Questions in
  `progress-tracker.md` before continuing.
- Reversing an architecture decision needs a reason, not a preference.

## Protected Files

Do not modify without explicit instruction:

- `packages/proto/gen/**`: generated; change the `.proto` and regenerate.
- `services/control/drizzle/*.sql` and `drizzle/meta/`: applied migrations;
  add a new one instead.
- Specs, plans and results docs of **completed** phases (0, 1a): they are
  the historical record.
- The shutdown sequence in service `main.go` files, and the load-bearing fixes
  listed in `code-standards.md`.

## Keeping Docs in Sync

Update the relevant context file when implementation changes:

- system boundaries or a new service → `architecture.md`
- storage or ownership → `architecture.md`
- conventions, or a newly discovered pitfall → `code-standards.md`
- scope → `project-overview.md`
- task completed, question raised or decision made → `progress-tracker.md`

Plan checkboxes have historically not been ticked, so `progress-tracker.md` is
the record of progress. Trust the filesystem over either.

## Before Moving to the Next Unit

1. The task's own verification step passes.
2. `make test` and `make lint` pass; `gofmt -l` reports nothing.
3. `make test-int` passes if the task touched integration-tested code.
4. No invariant in `architecture.md` was violated.
5. `progress-tracker.md` reflects the work, and the task is committed.

Do not build images while the observability stack is running locally: the 6 GB
Colima VM hit load average 64 doing that. In-cluster verification belongs in
CI.
