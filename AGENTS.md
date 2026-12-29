# AGENTS.md

Downstream coding-agent handoff for `wakecontract`.

## Goal and claim

Build a local-first, embeddable durable event-driven continuation engine for long-running coding agents. An agent commits its episode checkpoint and a restricted declarative continuation contract into SQLite WAL, then exits. The runtime owns waiting between episodes and guarantees three invariants:

1. **Source-complete absence and sustained evaluation:** `absent(source.event, d)` and `sustained(source.field op val, d)` evaluate to `Unknown` (never `True`) unless the source has `activated_at_ms <= eval_ts - d` and `watermark_ms >= eval_ts`.
2. **Occurrence preservation:** Distinct transitions (such as multiple `changed(review.state)` events during a cooldown or across a process restart) are persisted individually in `wakes` with deterministic `wake_id` and `idempotency_key` derived from `(objective_id, trigger_version, reason, source_cursor)`, never collapsed into a reason set.
3. **Transactional sleep outbox:** `sleep` writes the objective checkpoint (`PendingSleep`) and an uncommitted `outbox` row in one SQLite WAL transaction. `reconcile` idempotently validates and arms uncommitted outbox rows into `Armed` after any crash.

## Real versus stubbed status

- **Implemented and verified:** Rust library and CLI (`src/model.rs`, `src/dsl.rs`, `src/eval.rs`, `src/store.rs`, `src/main.rs`), SQLite WAL persistence (`rusqlite` bundled), 5 integration tests (`tests/integration.rs`), and `demo.sh` (normal and `--break` modes).
- **Synthetic / not yet built:** `demo.sh` drives the CLI with synthetic PR #412 events. Live source connectors (such as `gh event listen` CloudEvent ingestion), worker lease timeouts, and automatic agent-process wake dispatch are not implemented yet.

## Core data shape

Defined in `src/model.rs`:

- `EvalTri`: `True | False | Unknown` with Kleene `and` / `or`.
- `Expr`: `Compare`, `Sustained`, `Changed`, `Absent`, `Deadline`, `And`, `Or`.
- `Rule`: `{ reason, expr, cooldown_ms }`.
- `ContinuationContract`: `{ version, rules }`.
- `SourceWatermark`: `{ source, activated_at_ms, watermark_ms }` (enforced monotonic in `Store::set_watermark`).
- `Observation`: `{ seq, source, event_type, ts_ms, payload }`.
- `Objective`: `{ id, state (Active | PendingSleep | Armed | Queued | Complete | Zombie), contract_version, armed_at_ms, checkpoint_json }`. `Zombie` is only reachable in `--naive` break mode.
- `WakeOccurrence`: `{ wake_id, objective_id, trigger_version, reason, source_cursor, fired_at_ms, status (Pending | Suppressed | Delivered | Acked), idempotency_key, detail }`.

## Repo map

- `Cargo.toml` - package manifest (`rusqlite` bundled, `serde`, `serde_json`, `sha2`).
- `src/model.rs` - core domain types and state enums.
- `src/dsl.rs` - tokenizer and recursive-descent parser for the restricted continuation DSL.
- `src/eval.rs` - pure three-valued evaluator and change-occurrence extractor.
- `src/store.rs` - SQLite WAL schema, transactional sleep outbox, `reconcile`, watermark monotonicity, occurrence-preserving `eval`, and wake ack.
- `src/main.rs` - CLI entrypoint (`sleep`, `reconcile`, `watermark`, `observe`, `eval`, `wakes`, `ack`, `status`, `complete`).
- `tests/integration.rs` - unit, persistence, watermark completeness, occurrence preservation, and crash-recovery tests.
- `demo.sh` - end-to-end PR #412 lifecycle demo and `--break` naive-mode failure proof.
- `README.md` - user-facing overview and quick start.

## Fresh-clone setup, run, and verify

```bash
git clone https://github.com/ideator-labs/wakecontract.git
cd wakecontract
cargo test
./demo.sh
./demo.sh --break
```

Expected results:
- `cargo test` passes 5/5 integration tests.
- `./demo.sh` exits 0 with `Summary: 5 passed, 0 failed`.
- `./demo.sh --break` exits 1 with `Summary: 2 passed, 3 failed` (fails on crash recovery, source-outage false absence wake, and lost cooldown occurrences).

## Design decisions

- **SQLite WAL with `synchronous = FULL`:** Keeps the engine single-binary and embeddable (direct fit for `graphrun` and local agent harnesses) while surviving hard process kills.
- **No Turing-complete scripting in contracts:** An untrusted coding agent emits the continuation contract; restricting it to typed comparisons, windows, and boolean composition keeps evaluation deterministic and side-effect free.
- **Monotonic watermarks enforced at the boundary:** `Store::set_watermark` rejects `watermark_ms < activated_at_ms` and backward watermark regressions so completeness proofs cannot be forged.
- **Naive mode isolated to `--naive` flag:** Keeps `--break` honest by disabling the exact three protections (completeness check, cursor-keyed occurrence IDs, transactional outbox) inside the same binary.

## Known limits

- `changed(source.field)` treats the first observed value for a field as initial state and emits occurrences on subsequent distinct values. If callers need a wake on the very first observation, use a `Compare` rule.
- `cooldown_ms` currently checks `eval_ts_ms >= last_delivered_ms + cooldown_ms` and promotes all suppressed occurrences for that rule together when cooldown expires; per-occurrence staggered pacing is a next step.
- No daemon loop or source adapter ships in this vertical slice; callers invoke `observe`, `watermark`, and `eval` explicitly.

## Prioritized next steps

1. **`gh event listen` CloudEvent adapter (`src/adapters/github.rs`):** Stream GitHub CLI v2.105+ CloudEvents into `observations` and advance `watermarks` on heartbeat/reconcile ticks.
   - *Done when:* A live or recorded `gh event listen` JSONL stream updates `ci` and `review` observations and watermarks, and a simulated stream disconnect freezes the watermark so `absent()` stays `Unknown`.
2. **Worker lease & wake dispatcher daemon (`wakecontract daemon`):** Lease `Queued` objectives with expiring `lease_until_ms`, invoke a configured agent command with the wake JSON envelope on stdin, and recover expired leases on worker crash.
   - *Done when:* Killing a spawned worker mid-episode causes lease expiry and redelivery with the exact same `idempotency_key`.
3. **`graphrun` / `Workflow Core` bridge:** Expose `ContinuationContract` as a durable wait node in `graphrun` (Rust crate import) and via JSON-RPC / CLI bridge for `Workflow Core` (`WaitForContinuationContract`).
   - *Done when:* A `graphrun` workflow suspends on a `WakeContract`, exits the process, and resumes on the emitted wake envelope.
4. **Property / differential test harness:** Port the differential trace and metamorphic checks described in `arXiv:2612.45175` (randomized event reordering, watermark lag injection, repeated crash kills).
   - *Done when:* 1,000 randomized traces pass with zero coverage-invariant violations and zero false absence wakes.

## Working rules

- Keep evaluation pure in `src/eval.rs` and boundary validation in `src/dsl.rs` and `src/store.rs`.
- Never allow `absent()` or `sustained()` to return `True` when `source_is_complete` is false (outside `naive_mode`).
- Every bug fix or new operator needs a regression test in `tests/integration.rs`.

## Sources

- Mukul Singh (Microsoft), *Real Work Takes Time: Durable Event-Driven Continuation for AI Agents*, arXiv:2612.45175 (Dec 28, 2026): https://arxiv.org/abs/2612.45175
- AIConnector, *How Coding Agents Wait for PR Review Without Polling* (Nov 19, 2026, covering GitHub CLI v2.105.0 `gh event listen`): https://www.aiconnector.ai/blogs/how-coding-agents-wait-for-pr-review-without-polling.html
- Andre Burgstahler, *Stop Paying Your Agent to Wait* (Oct 28, 2026): https://medium.com/@r3dtuxedo/stop-paying-your-agent-to-wait-cb5150b99c8e
- Artemiy Kosarev, *Coding agents that sleep while they wait for me* (Dec 14, 2026): https://dev.to/artemiy_kosarev_76633b0cd/coding-agents-that-sleep-while-they-wait-for-me-1m6i
