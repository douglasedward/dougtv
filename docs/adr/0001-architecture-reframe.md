# ADR-0001: Collapse the 22-service topology to 7

**Date:** 2026-08-06
**Status:** Accepted

## Context

The initial scaffold defined 22 deployable services across three runtimes,
plus 3 frontends, on Docker Swarm. Every service was a hello-world. Ten of
them were byte-identical NestJS applications differing only in name and
port, and two of those were configured to share one Postgres database.

The project's actual goal is a learning vehicle and portfolio piece at
50+ hrs/week, with depth prioritised over breadth. There are no users.

## Decision

Collapse to 7 services, allocating process count by learning-per-hour
rather than domain tidiness. Replace Swarm with k3s. Make protobuf the
single schema source for both sync and async contracts. Treat the load
harness and observability stack as first-class components. Create each
service in the phase that builds it rather than scaffolding all of them
up front.

## Rationale

Because there are no users, operational cost was never the binding
constraint — so "too much ops" was the wrong objection. The real ones:

1. **Zero marginal learning across the CRUD tier.** The tenth NestJS
   service teaches nothing the second did.
2. **Shared-database microservices** gave every cost of the split and none
   of the benefit. Collapsing the tier makes one database correct.
3. **Empty services are portfolio liabilities.** Breadth of unimplemented
   directories reads as generated scaffold; depth in one hot path reads as
   competence.
4. **Nothing could generate load or show what was happening.** Backpressure
   and partial failure — the stated learning targets — are invisible until
   instrumented.

## Consequences

**Positive.** Hard problems are reachable in week one rather than month
three. One database, one deploy, no distributed transactions in the
control tier. Module boundaries stay enforced by lint, so extraction under
real pressure remains cheap. "I collapsed ten services and split back out
when I had a measurement" is a stronger claim than "I built twenty-two."

**Negative.** The repository looks less impressive at a glance. Extracting
a module later costs real work — deliberately, since that cost is what
makes the decision honest.

**Reversal criteria.** Extract a module from `control` when it has a
measurably distinct scaling profile, a compliance boundary (billing is the
likely first), or a team boundary.
