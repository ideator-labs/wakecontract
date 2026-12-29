use crate::dsl::parse_contract;
use crate::eval::{eval_expr, find_change_occurrences, EvalContext};
use crate::model::{
    ContinuationContract, EvalReport, EvalTri, Expr, Objective, ObjectiveState, Observation,
    RuleEvalSummary, SourceWatermark, WakeOccurrence, WakeStatus,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value as JsonValue;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::Path;

pub struct Store {
    conn: Connection,
}

fn sha256_hex(input: &str) -> String {
    let mut h = Sha256::new();
    h.update(input.as_bytes());
    let bytes = h.finalize();
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

impl Store {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, String> {
        let conn = Connection::open(path).map_err(|e| format!("sqlite open: {}", e))?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|e| format!("sqlite WAL: {}", e))?;
        conn.pragma_update(None, "synchronous", "FULL")
            .map_err(|e| format!("sqlite sync: {}", e))?;
        conn.pragma_update(None, "foreign_keys", "ON")
            .map_err(|e| format!("sqlite fk: {}", e))?;
        let store = Store { conn };
        store.init_schema()?;
        Ok(store)
    }

    fn init_schema(&self) -> Result<(), String> {
        self.conn
            .execute_batch(
                "
                CREATE TABLE IF NOT EXISTS objectives (
                    id TEXT PRIMARY KEY,
                    state TEXT NOT NULL,
                    contract_version INTEGER NOT NULL DEFAULT 0,
                    armed_at_ms INTEGER,
                    checkpoint_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS contracts (
                    objective_id TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    dsl_text TEXT NOT NULL,
                    contract_json TEXT NOT NULL,
                    PRIMARY KEY (objective_id, version)
                );
                CREATE TABLE IF NOT EXISTS outbox (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    objective_id TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    dsl_text TEXT NOT NULL,
                    requested_at_ms INTEGER NOT NULL,
                    committed INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS watermarks (
                    source TEXT PRIMARY KEY,
                    activated_at_ms INTEGER NOT NULL,
                    watermark_ms INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS observations (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    source TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    ts_ms INTEGER NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS rule_cursors (
                    objective_id TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    reason TEXT NOT NULL,
                    last_cursor INTEGER NOT NULL DEFAULT 0,
                    last_delivered_ms INTEGER NOT NULL DEFAULT -1000000000000,
                    PRIMARY KEY (objective_id, version, reason)
                );
                CREATE TABLE IF NOT EXISTS wakes (
                    wake_id TEXT PRIMARY KEY,
                    objective_id TEXT NOT NULL,
                    trigger_version INTEGER NOT NULL,
                    reason TEXT NOT NULL,
                    source_cursor INTEGER NOT NULL,
                    fired_at_ms INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    detail TEXT NOT NULL
                );
                ",
            )
            .map_err(|e| format!("init schema: {}", e))
    }

    /// Commits episode checkpoint + sleep outbox request in one atomic SQLite WAL transaction.
    /// If crash_after_outbox is true, returns before reconcile() arms the contract, simulating
    /// a hard process kill right after the episode commits its sleep intent.
    pub fn sleep(
        &mut self,
        objective_id: &str,
        dsl_text: &str,
        checkpoint_json: &str,
        now_ms: i64,
        crash_after_outbox: bool,
        naive_mode: bool,
    ) -> Result<Objective, String> {
        // Validate checkpoint JSON at the boundary.
        let _: JsonValue = serde_json::from_str(checkpoint_json)
            .map_err(|e| format!("invalid checkpoint JSON: {}", e))?;

        let tx = self
            .conn
            .transaction()
            .map_err(|e| format!("begin tx: {}", e))?;

        let current_version: i64 = tx
            .query_row(
                "SELECT contract_version FROM objectives WHERE id = ?1",
                params![objective_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| format!("read objective: {}", e))?
            .unwrap_or(0);

        let next_version = current_version + 1;
        // Validate DSL at boundary before committing sleep.
        let _parsed = parse_contract(dsl_text, next_version)?;

        if naive_mode && crash_after_outbox {
            // Deliberate bug in --break naive mode: writes objective without outbox entry,
            // so a crash strands the objective in Zombie state.
            tx.execute(
                "INSERT INTO objectives (id, state, contract_version, armed_at_ms, checkpoint_json)
                 VALUES (?1, 'Zombie', ?2, NULL, ?3)
                 ON CONFLICT(id) DO UPDATE SET state='Zombie', contract_version=?2, armed_at_ms=NULL, checkpoint_json=?3",
                params![objective_id, next_version, checkpoint_json],
            )
            .map_err(|e| format!("naive write: {}", e))?;
            tx.commit().map_err(|e| format!("commit: {}", e))?;
            return self.get_objective(objective_id);
        }

        tx.execute(
            "INSERT INTO objectives (id, state, contract_version, armed_at_ms, checkpoint_json)
             VALUES (?1, 'PendingSleep', ?2, NULL, ?3)
             ON CONFLICT(id) DO UPDATE SET state='PendingSleep', contract_version=?2, armed_at_ms=NULL, checkpoint_json=?3",
            params![objective_id, next_version, checkpoint_json],
        )
        .map_err(|e| format!("upsert objective: {}", e))?;

        tx.execute(
            "INSERT INTO outbox (objective_id, version, dsl_text, requested_at_ms, committed)
             VALUES (?1, ?2, ?3, ?4, 0)",
            params![objective_id, next_version, dsl_text, now_ms],
        )
        .map_err(|e| format!("insert outbox: {}", e))?;

        tx.commit().map_err(|e| format!("commit sleep tx: {}", e))?;

        if !crash_after_outbox {
            self.reconcile()?;
        }
        self.get_objective(objective_id)
    }

    /// Supervisor reconciliation loop: idempotently validates and arms every uncommitted
    /// outbox sleep request so no objective is ever stranded in PendingSleep after a crash.
    pub fn reconcile(&mut self) -> Result<Vec<String>, String> {
        let tx = self
            .conn
            .transaction()
            .map_err(|e| format!("begin reconcile tx: {}", e))?;

        let pending: Vec<(i64, String, i64, String, i64)> = {
            let mut stmt = tx
                .prepare(
                    "SELECT id, objective_id, version, dsl_text, requested_at_ms
                     FROM outbox WHERE committed = 0 ORDER BY id ASC",
                )
                .map_err(|e| format!("prep outbox: {}", e))?;
            let rows = stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))
                .map_err(|e| format!("query outbox: {}", e))?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.map_err(|e| format!("row outbox: {}", e))?);
            }
            out
        };

        let mut recovered = Vec::new();
        for (outbox_id, obj_id, version, dsl_text, requested_at_ms) in pending {
            let contract = parse_contract(&dsl_text, version)?;
            let contract_json =
                serde_json::to_string(&contract).map_err(|e| format!("serialize contract: {}", e))?;

            tx.execute(
                "INSERT OR IGNORE INTO contracts (objective_id, version, dsl_text, contract_json)
                 VALUES (?1, ?2, ?3, ?4)",
                params![obj_id, version, dsl_text, contract_json],
            )
            .map_err(|e| format!("insert contract: {}", e))?;

            tx.execute(
                "UPDATE objectives SET state = 'Armed', armed_at_ms = ?1
                 WHERE id = ?2 AND state = 'PendingSleep' AND contract_version = ?3",
                params![requested_at_ms, obj_id, version],
            )
            .map_err(|e| format!("arm objective: {}", e))?;

            tx.execute(
                "UPDATE outbox SET committed = 1 WHERE id = ?1",
                params![outbox_id],
            )
            .map_err(|e| format!("commit outbox: {}", e))?;

            recovered.push(obj_id);
        }

        tx.commit().map_err(|e| format!("commit reconcile: {}", e))?;
        Ok(recovered)
    }

    pub fn set_watermark(
        &mut self,
        source: &str,
        activated_at_ms: i64,
        watermark_ms: i64,
    ) -> Result<SourceWatermark, String> {
        if watermark_ms < activated_at_ms {
            return Err(format!(
                "watermark_ms ({}) cannot precede activated_at_ms ({})",
                watermark_ms, activated_at_ms
            ));
        }
        let existing: Option<(i64, i64)> = self
            .conn
            .query_row(
                "SELECT activated_at_ms, watermark_ms FROM watermarks WHERE source = ?1",
                params![source],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|e| format!("read watermark: {}", e))?;

        let (act, wm) = match existing {
            Some((prev_act, prev_wm)) => {
                if watermark_ms < prev_wm {
                    return Err(format!(
                        "non-monotonic watermark for '{}': {} < {}",
                        source, watermark_ms, prev_wm
                    ));
                }
                (prev_act.min(activated_at_ms), watermark_ms)
            }
            None => (activated_at_ms, watermark_ms),
        };

        self.conn
            .execute(
                "INSERT INTO watermarks (source, activated_at_ms, watermark_ms)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(source) DO UPDATE SET activated_at_ms=?2, watermark_ms=?3",
                params![source, act, wm],
            )
            .map_err(|e| format!("upsert watermark: {}", e))?;

        Ok(SourceWatermark {
            source: source.to_string(),
            activated_at_ms: act,
            watermark_ms: wm,
        })
    }

    pub fn observe(
        &mut self,
        source: &str,
        event_type: &str,
        ts_ms: i64,
        payload_json: &str,
    ) -> Result<Observation, String> {
        let payload: JsonValue =
            serde_json::from_str(payload_json).map_err(|e| format!("invalid payload JSON: {}", e))?;
        self.conn
            .execute(
                "INSERT INTO observations (source, event_type, ts_ms, payload_json)
                 VALUES (?1, ?2, ?3, ?4)",
                params![source, event_type, ts_ms, payload_json],
            )
            .map_err(|e| format!("insert observation: {}", e))?;
        let seq = self.conn.last_insert_rowid();
        Ok(Observation {
            seq,
            source: source.to_string(),
            event_type: event_type.to_string(),
            ts_ms,
            payload,
        })
    }

    pub fn get_objective(&self, objective_id: &str) -> Result<Objective, String> {
        self.conn
            .query_row(
                "SELECT id, state, contract_version, armed_at_ms, checkpoint_json
                 FROM objectives WHERE id = ?1",
                params![objective_id],
                |r| {
                    let s: String = r.get(1)?;
                    Ok((r.get::<_, String>(0)?, s, r.get(2)?, r.get(3)?, r.get(4)?))
                },
            )
            .map_err(|e| format!("objective '{}' not found: {}", objective_id, e))
            .and_then(|(id, s, contract_version, armed_at_ms, checkpoint_json)| {
                Ok(Objective {
                    id,
                    state: ObjectiveState::parse(&s)?,
                    contract_version,
                    armed_at_ms,
                    checkpoint_json,
                })
            })
    }

    fn load_watermarks(&self) -> Result<HashMap<String, SourceWatermark>, String> {
        let mut stmt = self
            .conn
            .prepare("SELECT source, activated_at_ms, watermark_ms FROM watermarks")
            .map_err(|e| format!("prep wm: {}", e))?;
        let rows = stmt
            .query_map([], |r| {
                Ok(SourceWatermark {
                    source: r.get(0)?,
                    activated_at_ms: r.get(1)?,
                    watermark_ms: r.get(2)?,
                })
            })
            .map_err(|e| format!("query wm: {}", e))?;
        let mut map = HashMap::new();
        for row in rows {
            let wm = row.map_err(|e| format!("row wm: {}", e))?;
            map.insert(wm.source.clone(), wm);
        }
        Ok(map)
    }

    fn load_observations(&self) -> Result<Vec<Observation>, String> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT seq, source, event_type, ts_ms, payload_json
                 FROM observations ORDER BY seq ASC",
            )
            .map_err(|e| format!("prep obs: {}", e))?;
        let rows = stmt
            .query_map([], |r| {
                let raw: String = r.get(4)?;
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, raw))
            })
            .map_err(|e| format!("query obs: {}", e))?;
        let mut out = Vec::new();
        for row in rows {
            let (seq, source, event_type, ts_ms, raw) = row.map_err(|e| format!("row obs: {}", e))?;
            let payload: JsonValue =
                serde_json::from_str(&raw).map_err(|e| format!("parse obs json: {}", e))?;
            out.push(Observation {
                seq,
                source,
                event_type,
                ts_ms,
                payload,
            });
        }
        Ok(out)
    }

    fn load_contract(&self, objective_id: &str, version: i64) -> Result<ContinuationContract, String> {
        let raw: String = self
            .conn
            .query_row(
                "SELECT contract_json FROM contracts WHERE objective_id = ?1 AND version = ?2",
                params![objective_id, version],
                |r| r.get(0),
            )
            .map_err(|e| format!("contract {} v{} not found: {}", objective_id, version, e))?;
        serde_json::from_str(&raw).map_err(|e| format!("deserialize contract: {}", e))
    }

    pub fn eval(
        &mut self,
        objective_id: &str,
        eval_ts_ms: i64,
        naive_mode: bool,
    ) -> Result<EvalReport, String> {
        let obj = self.get_objective(objective_id)?;
        if obj.state == ObjectiveState::Complete {
            return Err(format!("objective '{}' is already Complete", objective_id));
        }
        if obj.state != ObjectiveState::Armed && obj.state != ObjectiveState::Queued {
            return Err(format!(
                "objective '{}' is in state {:?}, not Armed/Queued (run reconcile first)",
                objective_id, obj.state
            ));
        }
        let armed_at_ms = obj
            .armed_at_ms
            .ok_or_else(|| format!("objective '{}' has no armed_at_ms", objective_id))?;
        let contract = self.load_contract(objective_id, obj.contract_version)?;
        let watermarks = self.load_watermarks()?;
        let observations = self.load_observations()?;

        let ctx = EvalContext {
            armed_at_ms,
            eval_ts_ms,
            watermarks: &watermarks,
            observations: &observations,
            naive_mode,
        };

        let mut summaries = Vec::new();
        let tx = self
            .conn
            .transaction()
            .map_err(|e| format!("begin eval tx: {}", e))?;

        for rule in &contract.rules {
            let (last_cursor, mut last_delivered_ms): (i64, i64) = tx
                .query_row(
                    "SELECT last_cursor, last_delivered_ms FROM rule_cursors
                     WHERE objective_id = ?1 AND version = ?2 AND reason = ?3",
                    params![objective_id, contract.version, rule.reason],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(|e| format!("read rule cursor: {}", e))?
                .unwrap_or((0, -1_000_000_000_000));

            // Promote any previously suppressed occurrences whose cooldown has now elapsed.
            if rule.cooldown_ms > 0 && eval_ts_ms >= last_delivered_ms + rule.cooldown_ms {
                let suppressed_ids: Vec<String> = {
                    let mut st = tx
                        .prepare(
                            "SELECT wake_id FROM wakes
                             WHERE objective_id = ?1 AND trigger_version = ?2 AND reason = ?3 AND status = 'Suppressed'
                             ORDER BY source_cursor ASC",
                        )
                        .map_err(|e| format!("prep sup: {}", e))?;
                    let rows = st
                        .query_map(params![objective_id, contract.version, rule.reason], |r| r.get(0))
                        .map_err(|e| format!("query sup: {}", e))?;
                    let mut v = Vec::new();
                    for r in rows {
                        v.push(r.map_err(|e| format!("row sup: {}", e))?);
                    }
                    v
                };
                for wid in suppressed_ids {
                    tx.execute(
                        "UPDATE wakes SET status = 'Pending' WHERE wake_id = ?1",
                        params![wid],
                    )
                    .map_err(|e| format!("promote sup: {}", e))?;
                }
            }

            let mut new_occurrences = 0usize;
            let mut max_cursor = last_cursor;

            if let Expr::Changed { source, field } = &rule.expr {
                let changes = find_change_occurrences(
                    &observations,
                    source,
                    field,
                    last_cursor,
                    eval_ts_ms,
                );
                let verdict = if changes.is_empty() {
                    EvalTri::False
                } else {
                    EvalTri::True
                };
                for (seq, detail) in &changes {
                    max_cursor = max_cursor.max(*seq);
                    let wake_id = if naive_mode {
                        // Deliberate bug in --break naive mode: set-based key drops distinct occurrences.
                        sha256_hex(&format!("{}:{}:{}", objective_id, contract.version, rule.reason))
                    } else {
                        sha256_hex(&format!(
                            "{}:{}:{}:{}",
                            objective_id, contract.version, rule.reason, seq
                        ))
                    };
                    let idem = sha256_hex(&format!("{}:effect", wake_id));
                    let in_cooldown = rule.cooldown_ms > 0 && eval_ts_ms < last_delivered_ms + rule.cooldown_ms;
                    let status = if in_cooldown {
                        WakeStatus::Suppressed
                    } else {
                        last_delivered_ms = eval_ts_ms;
                        WakeStatus::Pending
                    };
                    let inserted = tx
                        .execute(
                            "INSERT OR IGNORE INTO wakes
                             (wake_id, objective_id, trigger_version, reason, source_cursor, fired_at_ms, status, idempotency_key, detail)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                            params![
                                wake_id,
                                objective_id,
                                contract.version,
                                rule.reason,
                                seq,
                                eval_ts_ms,
                                status.as_str(),
                                idem,
                                detail
                            ],
                        )
                        .map_err(|e| format!("insert wake: {}", e))?;
                    if inserted > 0 {
                        new_occurrences += 1;
                    }
                }
                summaries.push(RuleEvalSummary {
                    reason: rule.reason.clone(),
                    verdict,
                    new_occurrences,
                    detail: if changes.is_empty() {
                        format!("no new changes on {}.{}", source, field)
                    } else {
                        format!("{} distinct change occurrence(s)", changes.len())
                    },
                });
            } else {
                let (verdict, cursor, detail) = eval_expr(&rule.expr, &ctx);
                if verdict == EvalTri::True && cursor > last_cursor {
                    max_cursor = cursor;
                    let wake_id = if naive_mode {
                        sha256_hex(&format!("{}:{}:{}", objective_id, contract.version, rule.reason))
                    } else {
                        sha256_hex(&format!(
                            "{}:{}:{}:{}",
                            objective_id, contract.version, rule.reason, cursor
                        ))
                    };
                    let idem = sha256_hex(&format!("{}:effect", wake_id));
                    let in_cooldown = rule.cooldown_ms > 0 && eval_ts_ms < last_delivered_ms + rule.cooldown_ms;
                    let status = if in_cooldown {
                        WakeStatus::Suppressed
                    } else {
                        last_delivered_ms = eval_ts_ms;
                        WakeStatus::Pending
                    };
                    let inserted = tx
                        .execute(
                            "INSERT OR IGNORE INTO wakes
                             (wake_id, objective_id, trigger_version, reason, source_cursor, fired_at_ms, status, idempotency_key, detail)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                            params![
                                wake_id,
                                objective_id,
                                contract.version,
                                rule.reason,
                                cursor,
                                eval_ts_ms,
                                status.as_str(),
                                idem,
                                detail
                            ],
                        )
                        .map_err(|e| format!("insert wake: {}", e))?;
                    if inserted > 0 {
                        new_occurrences += 1;
                    }
                }
                summaries.push(RuleEvalSummary {
                    reason: rule.reason.clone(),
                    verdict,
                    new_occurrences,
                    detail,
                });
            }

            tx.execute(
                "INSERT INTO rule_cursors (objective_id, version, reason, last_cursor, last_delivered_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(objective_id, version, reason) DO UPDATE SET last_cursor=?4, last_delivered_ms=?5",
                params![objective_id, contract.version, rule.reason, max_cursor, last_delivered_ms],
            )
            .map_err(|e| format!("upsert rule cursor: {}", e))?;
        }

        let pending_count: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM wakes WHERE objective_id = ?1 AND status = 'Pending'",
                params![objective_id],
                |r| r.get(0),
            )
            .map_err(|e| format!("count pending wakes: {}", e))?;

        let new_state = if pending_count > 0 {
            ObjectiveState::Queued
        } else {
            ObjectiveState::Armed
        };
        tx.execute(
            "UPDATE objectives SET state = ?1 WHERE id = ?2",
            params![new_state.as_str(), objective_id],
        )
        .map_err(|e| format!("update objective state: {}", e))?;

        tx.commit().map_err(|e| format!("commit eval: {}", e))?;

        let pending_wakes = self.list_wakes(objective_id, Some(WakeStatus::Pending))?;
        let suppressed_wakes = self.list_wakes(objective_id, Some(WakeStatus::Suppressed))?;

        Ok(EvalReport {
            objective_id: objective_id.to_string(),
            eval_ts_ms,
            state_after: new_state,
            rules: summaries,
            pending_wakes,
            suppressed_wakes,
        })
    }

    pub fn list_wakes(
        &self,
        objective_id: &str,
        status_filter: Option<WakeStatus>,
    ) -> Result<Vec<WakeOccurrence>, String> {
        let mut out = Vec::new();
        let sql = match status_filter {
            Some(_) => {
                "SELECT wake_id, objective_id, trigger_version, reason, source_cursor, fired_at_ms, status, idempotency_key, detail
                 FROM wakes WHERE objective_id = ?1 AND status = ?2 ORDER BY fired_at_ms ASC, source_cursor ASC"
            }
            None => {
                "SELECT wake_id, objective_id, trigger_version, reason, source_cursor, fired_at_ms, status, idempotency_key, detail
                 FROM wakes WHERE objective_id = ?1 ORDER BY fired_at_ms ASC, source_cursor ASC"
            }
        };
        let mut stmt = self.conn.prepare(sql).map_err(|e| format!("prep wakes: {}", e))?;
        let mut collect = |r: &rusqlite::Row| -> rusqlite::Result<(String, String, i64, String, i64, i64, String, String, String)> {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get(8)?,
            ))
        };
        let rows: Vec<_> = match status_filter {
            Some(st) => stmt
                .query_map(params![objective_id, st.as_str()], &mut collect)
                .map_err(|e| format!("query wakes: {}", e))?
                .collect(),
            None => stmt
                .query_map(params![objective_id], &mut collect)
                .map_err(|e| format!("query wakes: {}", e))?
                .collect(),
        };
        for row in rows {
            let (wake_id, oid, trigger_version, reason, source_cursor, fired_at_ms, st, idempotency_key, detail) =
                row.map_err(|e| format!("row wake: {}", e))?;
            out.push(WakeOccurrence {
                wake_id,
                objective_id: oid,
                trigger_version,
                reason,
                source_cursor,
                fired_at_ms,
                status: WakeStatus::parse(&st)?,
                idempotency_key,
                detail,
            });
        }
        Ok(out)
    }

    pub fn ack_wake(&mut self, wake_id: &str) -> Result<(), String> {
        let updated = self
            .conn
            .execute(
                "UPDATE wakes SET status = 'Acked' WHERE wake_id = ?1",
                params![wake_id],
            )
            .map_err(|e| format!("ack wake: {}", e))?;
        if updated == 0 {
            return Err(format!("wake_id '{}' not found", wake_id));
        }
        Ok(())
    }

    pub fn complete_objective(&mut self, objective_id: &str) -> Result<Objective, String> {
        let updated = self
            .conn
            .execute(
                "UPDATE objectives SET state = 'Complete' WHERE id = ?1",
                params![objective_id],
            )
            .map_err(|e| format!("complete objective: {}", e))?;
        if updated == 0 {
            return Err(format!("objective '{}' not found", objective_id));
        }
        self.get_objective(objective_id)
    }
}
