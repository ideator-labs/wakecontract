# WakeContract

Local-first durable event-driven continuation engine for long-running coding agents.

Coding agents should not stay alive polling CI, PR reviews, or canary windows while burning input tokens and sandbox minutes. WakeContract separates bounded agent episodes from waiting: an agent writes a checkpoint and a small declarative continuation contract into an embedded SQLite WAL database, then exits. The runtime owns waiting, evaluates composite conditions with three-valued logic, preserves every distinct wake occurrence across cooldowns and process restarts, and commits sleep atomically through a transactional outbox.

See [AGENTS.md](./AGENTS.md) for architecture, design decisions, known limits, and prioritized next steps.

## Why naive glue code breaks

Three failure modes recur in polling loops, cron scripts, and thin webhook wrappers (formalized in Singh, [arXiv:2612.45175](https://arxiv.org/abs/2612.45175), Dec 2026):

1. **False absence wakes during source outages.** Evaluating `absent(review.event, 4h)` against wall-clock time fires a false timeout whenever the GitHub poller or webhook ingester stalls. WakeContract requires source completeness (`activated_at <= t - d` and `watermark >= t`) and returns `Unknown` instead of `True` when evidence is incomplete.
2. **Silent occurrence loss during cooldown or restart.** Storing a latest-value checkpoint or a set of pending reasons collapses multiple transitions (`pending -> changes_requested -> approved -> changes_requested`) into one event. WakeContract persists every distinct occurrence keyed by `(objective_id, trigger_version, reason, source_cursor)` with a stable `idempotency_key`.
3. **Orphaned objectives across crashes.** If a process crashes after an agent commits its checkpoint but before the monitor arms its trigger, the objective is stranded. WakeContract writes the checkpoint and sleep outbox request in one SQLite WAL transaction (`PendingSleep`) and reconciles it idempotently into `Armed` on restart.

## Quick start

Requires Rust 1.75+ and `python3` (used only by `demo.sh` to inspect JSON output).

```bash
cargo test
./demo.sh
./demo.sh --break   # runs naive mode; must exit non-zero with 3 invariant failures
```

## Contract DSL

Contracts are restricted declarative rules. They cannot call models, execute shell commands, or authorize side effects.

```text
when ci.status == "passed" AND review.approved >= 1 reason "pr_ready"
when changed(review.state) cooldown 10m reason "review_feedback"
when absent(review.event, 4h) reason "review_timeout"
when sustained(canary.error_rate > 0.02, 5m) reason "canary_regression"
when deadline(24h) reason "hard_deadline"
```

## Real vs stubbed status

- **Real:** Surface DSL parser and boundary validator, three-valued Kleene evaluator (`True` / `False` / `Unknown`), source-completeness watermark checks, sustained and absence windows, occurrence-preserving SQLite WAL wake log, transactional sleep outbox, and crash-safe idempotent `reconcile`.
- **Synthetic in demo:** `demo.sh` feeds synthetic PR #412 CI and review observations through the CLI rather than connecting to live GitHub webhooks or `gh event listen`. No paid APIs or LLM calls are used.

## Known limits

- Single-host SQLite WAL only; no distributed consensus or multi-node worker leasing yet.
- No built-in GitHub, Slack, or Prometheus source connectors yet (observations and watermarks are ingested via CLI or library calls).
- Contract replacement currently increments `contract_version` cleanly, while worker lease expiration and automatic process spawning on wake remain next steps.

## License

MIT
