#!/usr/bin/env bash
set -euo pipefail

BREAK_MODE=0
if [[ "${1:-}" == "--break" ]]; then
  BREAK_MODE=1
fi

echo "==> Building wakecontract..."
cargo build --quiet
BIN="./target/debug/wakecontract"

WORKDIR="$(mktemp -d)"
trap 'rm -rf "$WORKDIR"' EXIT

DB="$WORKDIR/factory.sqlite"
CONTRACT="$WORKDIR/pr412.contract"

cat > "$CONTRACT" <<'EOF'
# Declarative continuation contract for coding agent sleeping on PR #412
when ci.status == "passed" AND review.approved >= 1 reason "pr_ready"
when changed(review.state) cooldown 10m reason "review_feedback"
when absent(review.event, 4h) reason "review_timeout"
when deadline(24h) reason "hard_deadline"
EOF

HOUR=3600000
MIN=60000

PASS=0
FAIL=0
check() {
  local name="$1"
  local cond="$2"
  if eval "$cond"; then
    echo "  [PASS] $name"
    PASS=$((PASS + 1))
  else
    echo "  [FAIL] $name"
    FAIL=$((FAIL + 1))
  fi
}

NAIVE_FLAG=""
if [[ "$BREAK_MODE" -eq 1 ]]; then
  echo "==> Running in --break mode (naive wall-clock absence + set-based reasons + non-transactional sleep)"
  NAIVE_FLAG="--naive"
else
  echo "==> Running WakeContract end-to-end PR #412 lifecycle demo (synthetic fixture events, real SQLite WAL)"
fi

echo ""
echo "1) Crash/restart transactional sleep outbox"
"$BIN" --db "$DB" sleep   --objective pr-412   --contract "$CONTRACT"   --checkpoint '{"pr":412,"branch":"feat/rate-limiter","episode":1}'   --now 0   --crash-after-outbox $NAIVE_FLAG > "$WORKDIR/sleep.json"

"$BIN" --db "$DB" reconcile > "$WORKDIR/reconcile.json"
STATE_AFTER_RECONCILE="$("$BIN" --db "$DB" status --objective pr-412 | python3 -c 'import sys,json; print(json.load(sys.stdin)["state"])')"
check "Objective recovers cleanly to Armed after crash-after-outbox" "[[ '$STATE_AFTER_RECONCILE' == 'Armed' ]]"

# If in --break mode, objective is stranded in Zombie so create a fresh armed DB for steps 2-4
if [[ "$STATE_AFTER_RECONCILE" != "Armed" ]]; then
  DB2="$WORKDIR/factory_step2.sqlite"
  "$BIN" --db "$DB2" sleep     --objective pr-412     --contract "$CONTRACT"     --checkpoint '{"pr":412,"branch":"feat/rate-limiter","episode":1}'     --now 0 > /dev/null
  DB="$DB2"
fi

echo ""
echo "2) Source-outage safety: poller lags at t=1h while wall clock reaches t=5h"
"$BIN" --db "$DB" watermark --source review --activated 0 --watermark "$HOUR" > /dev/null
"$BIN" --db "$DB" eval --objective pr-412 --now "$((5 * HOUR))" $NAIVE_FLAG > "$WORKDIR/eval_outage.json"
OUTAGE_WAKES="$(python3 -c 'import json; d=json.load(open("'"$WORKDIR/eval_outage.json"'")); print(len([w for w in d["pending_wakes"] if w["reason"]=="review_timeout"]))')"
check "No false review_timeout wake during review source outage (watermark=1h, now=5h)" "[[ '$OUTAGE_WAKES' -eq 0 ]]"

echo ""
echo "3) Occurrence preservation across cooldown and process restart"
"$BIN" --db "$DB" watermark --source review --activated 0 --watermark "$((6 * HOUR))" > /dev/null
"$BIN" --db "$DB" observe --source review --event event --ts "$((5 * HOUR + 1 * MIN))" --payload '{"state":"pending"}' > /dev/null
"$BIN" --db "$DB" observe --source review --event event --ts "$((5 * HOUR + 2 * MIN))" --payload '{"state":"changes_requested"}' > /dev/null
"$BIN" --db "$DB" observe --source review --event event --ts "$((5 * HOUR + 3 * MIN))" --payload '{"state":"approved"}' > /dev/null
"$BIN" --db "$DB" observe --source review --event event --ts "$((5 * HOUR + 4 * MIN))" --payload '{"state":"changes_requested"}' > /dev/null

"$BIN" --db "$DB" eval --objective pr-412 --now "$((5 * HOUR + 5 * MIN))" $NAIVE_FLAG > "$WORKDIR/eval_cd.json"
"$BIN" --db "$DB" eval --objective pr-412 --now "$((5 * HOUR + 20 * MIN))" $NAIVE_FLAG > "$WORKDIR/eval_after_cd.json"
FEEDBACK_COUNT="$(python3 -c 'import json; d=json.load(open("'"$WORKDIR/eval_after_cd.json"'")); print(len([w for w in d["pending_wakes"] if w["reason"]=="review_feedback"]))')"
check "All 3 distinct review_feedback occurrences preserved across cooldown & restart" "[[ '$FEEDBACK_COUNT' -eq 3 ]]"

echo ""
echo "4) Composite wake: coverage != success until both CI and approval hold"
"$BIN" --db "$DB" observe --source ci --event check --ts "$((5 * HOUR + 25 * MIN))" --payload '{"status":"passed"}' > /dev/null
"$BIN" --db "$DB" eval --objective pr-412 --now "$((5 * HOUR + 26 * MIN))" $NAIVE_FLAG > "$WORKDIR/eval_partial.json"
PARTIAL_READY="$(python3 -c 'import json; d=json.load(open("'"$WORKDIR/eval_partial.json"'")); print(len([w for w in d["pending_wakes"] if w["reason"]=="pr_ready"]))')"
check "CI passed alone does not fire composite pr_ready rule" "[[ '$PARTIAL_READY' -eq 0 ]]"

"$BIN" --db "$DB" observe --source review --event approval --ts "$((5 * HOUR + 30 * MIN))" --payload '{"approved":1}' > /dev/null
"$BIN" --db "$DB" eval --objective pr-412 --now "$((5 * HOUR + 31 * MIN))" $NAIVE_FLAG > "$WORKDIR/eval_ready.json"
READY_COUNT="$(python3 -c 'import json; d=json.load(open("'"$WORKDIR/eval_ready.json"'")); print(len([w for w in d["pending_wakes"] if w["reason"]=="pr_ready"]))')"
check "Composite pr_ready rule fires once both CI and approval hold" "[[ '$READY_COUNT' -eq 1 ]]"

echo ""
echo "Summary: $PASS passed, $FAIL failed"
if [[ "$FAIL" -gt 0 ]]; then
  exit 1
fi
