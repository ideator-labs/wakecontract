use std::path::PathBuf;
use wakecontract::dsl::parse_contract;
use wakecontract::model::{EvalTri, ObjectiveState, WakeStatus};
use wakecontract::store::Store;

fn tmp_db(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!(
        "wakecontract_test_{}_{}.sqlite",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&p);
    let _ = std::fs::remove_file(format!("{}-wal", p.display()));
    let _ = std::fs::remove_file(format!("{}-shm", p.display()));
    p
}

#[test]
fn dsl_parses_valid_and_rejects_invalid() {
    let dsl = r#"
        # PR #412 continuation contract
        when ci.status == "passed" AND review.approved >= 1 reason "pr_ready"
        when changed(review.state) cooldown 10m reason "review_feedback"
        when absent(review.event, 4h) reason "review_timeout"
        when sustained(canary.error_rate > 0.02, 5m) reason "canary_regression"
        when deadline(24h) reason "hard_deadline"
    "#;
    let contract = parse_contract(dsl, 1).expect("valid contract");
    assert_eq!(contract.rules.len(), 5);
    assert_eq!(contract.rules[1].cooldown_ms, 600_000);

    // Reject duplicate reasons
    let dup = r#"
        when ci.status == "passed" reason "same"
        when deadline(1h) reason "same"
    "#;
    assert!(parse_contract(dup, 1).is_err());

    // Reject missing dotted source.field
    assert!(parse_contract(r#"when status == "ok" reason "bad""#, 1).is_err());

    // Reject empty contract
    assert!(parse_contract("# only comments", 1).is_err());
}

#[test]
fn absence_requires_source_completeness_watermark() {
    let db = tmp_db("absence");
    let mut store = Store::open(&db).unwrap();
    let dsl = r#"when absent(review.event, 4h) reason "review_timeout""#;
    store.sleep("pr-412", dsl, r#"{"pr":412}"#, 0, false, false).unwrap();

    // Source activated at t=0, but poller stalled with watermark at t=1h (3,600,000 ms).
    let hour = 3_600_000i64;
    store.set_watermark("review", 0, hour).unwrap();

    // Wall clock reaches t=5h, but watermark is still 1h -> MUST return Unknown, NOT True!
    let rep_lagged = store.eval("pr-412", 5 * hour, false).unwrap();
    assert_eq!(rep_lagged.rules[0].verdict, EvalTri::Unknown);
    assert!(rep_lagged.pending_wakes.is_empty());
    assert_eq!(rep_lagged.state_after, ObjectiveState::Armed);

    // Naive mode ignores watermark and falsely fires review_timeout!
    let rep_naive = store.eval("pr-412", 5 * hour, true).unwrap();
    assert_eq!(rep_naive.rules[0].verdict, EvalTri::True);
    assert_eq!(rep_naive.pending_wakes.len(), 1);

    // Now test honest completion on a fresh DB: watermark reaches 5h with no event -> fires True.
    let db2 = tmp_db("absence_complete");
    let mut store2 = Store::open(&db2).unwrap();
    store2.sleep("pr-412", dsl, r#"{"pr":412}"#, 0, false, false).unwrap();
    store2.set_watermark("review", 0, 5 * hour).unwrap();
    let rep_ok = store2.eval("pr-412", 5 * hour, false).unwrap();
    assert_eq!(rep_ok.rules[0].verdict, EvalTri::True);
    assert_eq!(rep_ok.pending_wakes.len(), 1);
    assert_eq!(rep_ok.pending_wakes[0].reason, "review_timeout");
}

#[test]
fn occurrences_preserved_across_cooldown_and_restart() {
    let db = tmp_db("occurrences");
    let min = 60_000i64;
    {
        let mut store = Store::open(&db).unwrap();
        let dsl = r#"when changed(review.state) cooldown 10m reason "review_feedback""#;
        store.sleep("pr-412", dsl, r#"{"pr":412}"#, 0, false, false).unwrap();

        // Initial state -> changes_requested -> approved -> changes_requested within 3 minutes
        store.observe("review", "event", 1 * min, r#"{"state":"pending"}"#).unwrap();
        store.observe("review", "event", 2 * min, r#"{"state":"changes_requested"}"#).unwrap();
        store.observe("review", "event", 3 * min, r#"{"state":"approved"}"#).unwrap();
        store.observe("review", "event", 4 * min, r#"{"state":"changes_requested"}"#).unwrap();

        // Evaluate at t=5m: 3 distinct transitions exist; first is Pending, next 2 are Suppressed (not dropped!)
        let rep = store.eval("pr-412", 5 * min, false).unwrap();
        assert_eq!(rep.pending_wakes.len(), 1);
        assert_eq!(rep.suppressed_wakes.len(), 2);
    }

    // Reopen DB from disk (simulating full process restart) and evaluate after cooldown at t=20m.
    {
        let mut store = Store::open(&db).unwrap();
        let rep = store.eval("pr-412", 20 * min, false).unwrap();
        assert_eq!(rep.pending_wakes.len(), 3);
        assert!(rep.suppressed_wakes.is_empty());

        // All 3 occurrences must have distinct wake_ids, source_cursors, and idempotency_keys.
        let ids: std::collections::HashSet<_> = rep.pending_wakes.iter().map(|w| &w.wake_id).collect();
        let keys: std::collections::HashSet<_> = rep.pending_wakes.iter().map(|w| &w.idempotency_key).collect();
        assert_eq!(ids.len(), 3);
        assert_eq!(keys.len(), 3);
    }
}

#[test]
fn transactional_outbox_recovers_after_crash_restart() {
    let db = tmp_db("crash_outbox");
    let dsl = r#"when ci.status == "passed" AND review.approved >= 1 reason "pr_ready""#;

    // Simulate hard crash right after episode commits sleep outbox, before supervisor arms it.
    {
        let mut store = Store::open(&db).unwrap();
        let obj = store
            .sleep("pr-412", dsl, r#"{"branch":"feat/x","sha":"abc123"}"#, 1000, true, false)
            .unwrap();
        assert_eq!(obj.state, ObjectiveState::PendingSleep);
    }

    // Fresh process opens SQLite WAL, runs reconcile() twice (idempotent), objective becomes Armed.
    {
        let mut store = Store::open(&db).unwrap();
        let rec1 = store.reconcile().unwrap();
        assert_eq!(rec1, vec!["pr-412".to_string()]);
        let rec2 = store.reconcile().unwrap();
        assert!(rec2.is_empty());

        let obj = store.get_objective("pr-412").unwrap();
        assert_eq!(obj.state, ObjectiveState::Armed);

        // Partial observation (only CI passed): composite AND is Unknown, must not wake.
        store.observe("ci", "check", 2000, r#"{"status":"passed"}"#).unwrap();
        let r1 = store.eval("pr-412", 2500, false).unwrap();
        assert_eq!(r1.rules[0].verdict, EvalTri::Unknown);
        assert!(r1.pending_wakes.is_empty());

        // Second condition arrives: composite AND fires once.
        store.observe("review", "approval", 3000, r#"{"approved":1}"#).unwrap();
        let r2 = store.eval("pr-412", 3500, false).unwrap();
        assert_eq!(r2.rules[0].verdict, EvalTri::True);
        assert_eq!(r2.pending_wakes.len(), 1);
        assert_eq!(r2.state_after, ObjectiveState::Queued);

        // Ack wake and verify status updates cleanly.
        store.ack_wake(&r2.pending_wakes[0].wake_id).unwrap();
        let all = store.list_wakes("pr-412", Some(WakeStatus::Acked)).unwrap();
        assert_eq!(all.len(), 1);
    }
}

#[test]
fn sustained_predicate_requires_uninterrupted_window() {
    let db = tmp_db("sustained");
    let mut store = Store::open(&db).unwrap();
    let min = 60_000i64;
    let dsl = r#"when sustained(canary.error_rate > 0.02, 5m) reason "canary_regression""#;
    store.sleep("deploy-9", dsl, r#"{"sha":"def456"}"#, 0, false, false).unwrap();
    store.set_watermark("canary", 0, 10 * min).unwrap();

    // Error rate > 0.02 from t=2m..8m, but dips to 0.01 at t=6m -> NOT sustained over [5m..10m].
    store.observe("canary", "metric", 2 * min, r#"{"error_rate":0.05}"#).unwrap();
    store.observe("canary", "metric", 6 * min, r#"{"error_rate":0.01}"#).unwrap();
    store.observe("canary", "metric", 8 * min, r#"{"error_rate":0.04}"#).unwrap();
    let r1 = store.eval("deploy-9", 10 * min, false).unwrap();
    assert_eq!(r1.rules[0].verdict, EvalTri::False);

    // Advance watermark to 15m with error_rate staying > 0.02 across [10m..15m] -> fires True!
    store.set_watermark("canary", 0, 15 * min).unwrap();
    store.observe("canary", "metric", 12 * min, r#"{"error_rate":0.03}"#).unwrap();
    let r2 = store.eval("deploy-9", 15 * min, false).unwrap();
    assert_eq!(r2.rules[0].verdict, EvalTri::True);
    assert_eq!(r2.pending_wakes.len(), 1);
}
