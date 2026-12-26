# 0001: One program in Rust

- Status: accepted
- Date: 2026-12-06

## Context

The service collects, checks rules, stores and publishes. These parts could be separate services. The project
is small, and it has to run on a cheap server.

## Decision

One program, `weatherd`. Its parts are crates and tasks that talk through channels of limited size. The
database and the broker are separate and ready-made. The language is Rust.

## Alternatives

- Several services: they would need a queue between them, more memory, and an answer to what happens when only
  one of them is down.
- Go or C for the busy parts: only if profiling shows that Rust is too slow. It does not: with 30,000 stations
  the service uses about 1 % of one core on average ([Performance](../develop/internals/performance.md)).

## Consequences

- Installing is copying one file, and a batch goes from task to task without being encoded.
- A failure in one task stops the whole program, and systemd starts it again.
- Only one copy can run at a time.
- If a part ever has to be separate, the collector is the first candidate: only channels connect it to the
  rest.
