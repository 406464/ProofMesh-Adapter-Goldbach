//! Offline Goldbach adapter: legacy pure rules, event eligibility, durable
//! idempotent intents, and synthetic receipt reconciliation.

pub mod adapter;
pub mod goldbach_outbox;
pub mod goldbach_receipt;
pub mod goldbach_retry;
pub mod scenario;
pub mod submission_identity;

pub use adapter::*;
pub use goldbach_outbox::{gateway_transition, outbox_transition};
pub use scenario::{run_scenario, ReplayReport, Scenario, ScenarioStep, StepOutput};

/// Validate Goldbach gap task ID (`L-<slug>`).
pub fn is_goldbach_gap_id(task_id: &str) -> bool {
    let Some(rest) = task_id.strip_prefix("L-") else {
        return false;
    };
    !rest.is_empty()
        && rest.split('-').all(|seg| {
            !seg.is_empty()
                && seg
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Event {
    schema_version: u8,
    event_id: String,
    project_id: String,
    delivery_id: String,
    kind: String,
    root: bool,
    evidence_level: String,
    merge_version: u64,
}

/// Filter synthetic notifications only. Eligibility requires authoritative
/// re-reading and gateway approval, neither of which this CLI can perform.
pub fn preview(bytes: &[u8]) -> Option<serde_json::Value> {
    let event: Event = serde_json::from_slice(bytes).ok()?;
    if event.schema_version != 1
        || [&event.event_id, &event.project_id, &event.delivery_id]
            .iter()
            .any(|id| id.trim().is_empty())
    {
        return None;
    }
    let action = if event.root
        && event.kind == "delivery.accepted"
        && event.evidence_level == "l2_merged"
        && event.merge_version > 0
    {
        "needs_recheck"
    } else {
        "ignore"
    };
    Some(
        serde_json::json!({"event_id":event.event_id,"action":action,"mode":"offline","submitted":false}),
    )
}
