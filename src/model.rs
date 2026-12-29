use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EvalTri {
    True,
    False,
    Unknown,
}

impl EvalTri {
    pub fn and(self, other: EvalTri) -> EvalTri {
        match (self, other) {
            (EvalTri::False, _) | (_, EvalTri::False) => EvalTri::False,
            (EvalTri::True, EvalTri::True) => EvalTri::True,
            _ => EvalTri::Unknown,
        }
    }

    pub fn or(self, other: EvalTri) -> EvalTri {
        match (self, other) {
            (EvalTri::True, _) | (_, EvalTri::True) => EvalTri::True,
            (EvalTri::False, EvalTri::False) => EvalTri::False,
            _ => EvalTri::Unknown,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CompOp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Scalar {
    Str(String),
    Num(f64),
    Bool(bool),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Expr {
    Compare {
        source: String,
        field: String,
        op: CompOp,
        value: Scalar,
    },
    Sustained {
        source: String,
        field: String,
        op: CompOp,
        value: Scalar,
        duration_ms: i64,
    },
    Changed {
        source: String,
        field: String,
    },
    Absent {
        source: String,
        event_type: String,
        duration_ms: i64,
    },
    Deadline {
        duration_ms: i64,
    },
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Rule {
    pub reason: String,
    pub expr: Expr,
    pub cooldown_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContinuationContract {
    pub version: i64,
    pub rules: Vec<Rule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceWatermark {
    pub source: String,
    pub activated_at_ms: i64,
    pub watermark_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Observation {
    pub seq: i64,
    pub source: String,
    pub event_type: String,
    pub ts_ms: i64,
    pub payload: JsonValue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ObjectiveState {
    Active,
    PendingSleep,
    Armed,
    Queued,
    Complete,
    Zombie, // only reachable in --naive break mode
}

impl ObjectiveState {
    pub fn as_str(&self) -> &'static str {
        match self {
            ObjectiveState::Active => "Active",
            ObjectiveState::PendingSleep => "PendingSleep",
            ObjectiveState::Armed => "Armed",
            ObjectiveState::Queued => "Queued",
            ObjectiveState::Complete => "Complete",
            ObjectiveState::Zombie => "Zombie",
        }
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "Active" => Ok(ObjectiveState::Active),
            "PendingSleep" => Ok(ObjectiveState::PendingSleep),
            "Armed" => Ok(ObjectiveState::Armed),
            "Queued" => Ok(ObjectiveState::Queued),
            "Complete" => Ok(ObjectiveState::Complete),
            "Zombie" => Ok(ObjectiveState::Zombie),
            other => Err(format!("unknown objective state: {}", other)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Objective {
    pub id: String,
    pub state: ObjectiveState,
    pub contract_version: i64,
    pub armed_at_ms: Option<i64>,
    pub checkpoint_json: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WakeStatus {
    Pending,
    Suppressed,
    Delivered,
    Acked,
}

impl WakeStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            WakeStatus::Pending => "Pending",
            WakeStatus::Suppressed => "Suppressed",
            WakeStatus::Delivered => "Delivered",
            WakeStatus::Acked => "Acked",
        }
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "Pending" => Ok(WakeStatus::Pending),
            "Suppressed" => Ok(WakeStatus::Suppressed),
            "Delivered" => Ok(WakeStatus::Delivered),
            "Acked" => Ok(WakeStatus::Acked),
            other => Err(format!("unknown wake status: {}", other)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WakeOccurrence {
    pub wake_id: String,
    pub objective_id: String,
    pub trigger_version: i64,
    pub reason: String,
    pub source_cursor: i64,
    pub fired_at_ms: i64,
    pub status: WakeStatus,
    pub idempotency_key: String,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuleEvalSummary {
    pub reason: String,
    pub verdict: EvalTri,
    pub new_occurrences: usize,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalReport {
    pub objective_id: String,
    pub eval_ts_ms: i64,
    pub state_after: ObjectiveState,
    pub rules: Vec<RuleEvalSummary>,
    pub pending_wakes: Vec<WakeOccurrence>,
    pub suppressed_wakes: Vec<WakeOccurrence>,
}
