use crate::model::{CompOp, EvalTri, Expr, Observation, Scalar, SourceWatermark};
use serde_json::Value as JsonValue;
use std::collections::HashMap;

pub struct EvalContext<'a> {
    pub armed_at_ms: i64,
    pub eval_ts_ms: i64,
    pub watermarks: &'a HashMap<String, SourceWatermark>,
    pub observations: &'a [Observation],
    pub naive_mode: bool,
}

fn compare_json(actual: &JsonValue, op: &CompOp, target: &Scalar) -> EvalTri {
    match (actual, target) {
        (JsonValue::String(a), Scalar::Str(b)) => match op {
            CompOp::Eq => bool_tri(a == b),
            CompOp::Ne => bool_tri(a != b),
            _ => EvalTri::Unknown,
        },
        (JsonValue::Bool(a), Scalar::Bool(b)) => match op {
            CompOp::Eq => bool_tri(a == b),
            CompOp::Ne => bool_tri(a != b),
            _ => EvalTri::Unknown,
        },
        (JsonValue::Number(n), Scalar::Num(b)) => {
            if let Some(a) = n.as_f64() {
                let res = match op {
                    CompOp::Eq => (a - b).abs() < 1e-12,
                    CompOp::Ne => (a - b).abs() >= 1e-12,
                    CompOp::Gt => a > *b,
                    CompOp::Ge => a >= *b,
                    CompOp::Lt => a < *b,
                    CompOp::Le => a <= *b,
                };
                bool_tri(res)
            } else {
                EvalTri::Unknown
            }
        }
        _ => EvalTri::Unknown,
    }
}

fn bool_tri(b: bool) -> EvalTri {
    if b {
        EvalTri::True
    } else {
        EvalTri::False
    }
}

fn source_is_complete(ctx: &EvalContext, source: &str, window_start_ms: i64) -> bool {
    if ctx.naive_mode {
        // Deliberate bug in --break naive mode: ignores source activation and watermark lag.
        return true;
    }
    match ctx.watermarks.get(source) {
        Some(wm) => wm.activated_at_ms <= window_start_ms && wm.watermark_ms >= ctx.eval_ts_ms,
        None => false,
    }
}

pub fn eval_expr(expr: &Expr, ctx: &EvalContext) -> (EvalTri, i64, String) {
    match expr {
        Expr::Compare {
            source,
            field,
            op,
            value,
        } => {
            let latest = ctx
                .observations
                .iter()
                .rev()
                .find(|o| o.source == *source && o.ts_ms <= ctx.eval_ts_ms && o.payload.get(field).is_some());
            match latest {
                Some(obs) => {
                    let v = compare_json(&obs.payload[field], op, value);
                    (v, obs.seq, format!("{}.{}={}", source, field, obs.payload[field]))
                }
                None => (
                    EvalTri::Unknown,
                    0,
                    format!("{}.{} has no observations yet", source, field),
                ),
            }
        }
        Expr::Sustained {
            source,
            field,
            op,
            value,
            duration_ms,
        } => {
            let window_start = ctx.eval_ts_ms - duration_ms;
            if !source_is_complete(ctx, source, window_start) {
                return (
                    EvalTri::Unknown,
                    0,
                    format!("source '{}' incomplete for sustained window [{}..{}]", source, window_start, ctx.eval_ts_ms),
                );
            }
            let matching: Vec<&Observation> = ctx
                .observations
                .iter()
                .filter(|o| o.source == *source && o.ts_ms <= ctx.eval_ts_ms && o.payload.get(field).is_some())
                .collect();
            let before_or_at_start = matching.iter().rev().find(|o| o.ts_ms <= window_start);
            let Some(anchor) = before_or_at_start else {
                return (
                    EvalTri::False,
                    0,
                    format!("no anchor observation for {}.{} at or before {}", source, field, window_start),
                );
            };
            if compare_json(&anchor.payload[field], op, value) != EvalTri::True {
                return (EvalTri::False, anchor.seq, "anchor did not satisfy predicate".into());
            }
            let mut max_seq = anchor.seq;
            for obs in matching.iter().filter(|o| o.ts_ms > window_start) {
                max_seq = max_seq.max(obs.seq);
                if compare_json(&obs.payload[field], op, value) != EvalTri::True {
                    return (
                        EvalTri::False,
                        obs.seq,
                        format!("predicate broken at seq={} ts={}", obs.seq, obs.ts_ms),
                    );
                }
            }
            (
                EvalTri::True,
                max_seq,
                format!("sustained true over {}ms", duration_ms),
            )
        }
        Expr::Absent {
            source,
            event_type,
            duration_ms,
        } => {
            let window_start = ctx.eval_ts_ms - duration_ms;
            if !source_is_complete(ctx, source, window_start) {
                let wm_info = ctx
                    .watermarks
                    .get(source)
                    .map(|w| format!("activated={}, watermark={}", w.activated_at_ms, w.watermark_ms))
                    .unwrap_or_else(|| "no watermark".into());
                return (
                    EvalTri::Unknown,
                    0,
                    format!(
                        "source '{}' incomplete for absence window ({}, {}] ({})",
                        source, window_start, ctx.eval_ts_ms, wm_info
                    ),
                );
            }
            let found = ctx.observations.iter().find(|o| {
                o.source == *source
                    && o.event_type == *event_type
                    && o.ts_ms > window_start
                    && o.ts_ms <= ctx.eval_ts_ms
            });
            match found {
                Some(obs) => (
                    EvalTri::False,
                    obs.seq,
                    format!("event {}.{} seen at seq={} ts={}", source, event_type, obs.seq, obs.ts_ms),
                ),
                None => (
                    EvalTri::True,
                    ctx.eval_ts_ms,
                    format!("no {}.{} in ({}, {}] with complete source", source, event_type, window_start, ctx.eval_ts_ms),
                ),
            }
        }
        Expr::Changed { source, field } => {
            let changes = find_change_occurrences(ctx.observations, source, field, 0, ctx.eval_ts_ms);
            if let Some((seq, detail)) = changes.last() {
                (EvalTri::True, *seq, detail.clone())
            } else {
                (EvalTri::False, 0, format!("no change on {}.{}", source, field))
            }
        }
        Expr::Deadline { duration_ms } => {
            let due = ctx.armed_at_ms + duration_ms;
            if ctx.eval_ts_ms >= due {
                (EvalTri::True, due, format!("deadline reached at {}", due))
            } else {
                (EvalTri::False, 0, format!("deadline pending until {}", due))
            }
        }
        Expr::And(a, b) => {
            let (va, sa, da) = eval_expr(a, ctx);
            let (vb, sb, db) = eval_expr(b, ctx);
            (va.and(vb), sa.max(sb), format!("({} AND {})", da, db))
        }
        Expr::Or(a, b) => {
            let (va, sa, da) = eval_expr(a, ctx);
            let (vb, sb, db) = eval_expr(b, ctx);
            (va.or(vb), sa.max(sb), format!("({} OR {})", da, db))
        }
    }
}

/// Returns every distinct value transition (seq, description) with seq > after_seq.
pub fn find_change_occurrences(
    observations: &[Observation],
    source: &str,
    field: &str,
    after_seq: i64,
    eval_ts_ms: i64,
) -> Vec<(i64, String)> {
    let mut prev: Option<&JsonValue> = None;
    let mut out = Vec::new();
    for obs in observations {
        if obs.source != source || obs.ts_ms > eval_ts_ms {
            continue;
        }
        let Some(val) = obs.payload.get(field) else {
            continue;
        };
        if let Some(p) = prev {
            if p != val && obs.seq > after_seq {
                out.push((
                    obs.seq,
                    format!("{}.{} changed {} -> {}", source, field, p, val),
                ));
            }
        } else if obs.seq > after_seq {
            // First observed value counts as initial state establishment, not a change;
            // subsequent distinct values emit change occurrences.
        }
        prev = Some(val);
    }
    out
}
