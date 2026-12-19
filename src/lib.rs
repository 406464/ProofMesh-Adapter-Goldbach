//! Ordinary v1 transitions. Explicit manual retry and late receipt recovery
//! require separate evidence checks and are outside this graph.

pub fn outbox_transition<'a>(from: &str, to: &'a str) -> Option<&'a str> {
    let allowed = match from {
        "PENDING" => matches!(to, "DISPATCHING" | "FAILED_RETRYABLE" | "FAILED_TERMINAL"),
        "DISPATCHING" => matches!(
            to,
            "REMOTE_ACCEPTED" | "FAILED_RETRYABLE" | "FAILED_TERMINAL"
        ),
        "REMOTE_ACCEPTED" => matches!(to, "RECONCILED" | "FAILED_TERMINAL"),
        "FAILED_RETRYABLE" => matches!(to, "DISPATCHING" | "REMOTE_ACCEPTED" | "FAILED_TERMINAL"),
        _ => false,
    };
    allowed.then_some(to)
}

pub fn gateway_transition<'a>(from: Option<&str>, to: &'a str) -> Option<&'a str> {
    let allowed = match from {
        None => to == "claiming",
        Some("claiming") => matches!(to, "claiming" | "claimed" | "blocked" | "error"),
        Some("claimed" | "rejected") => {
            from == Some(to)
                || matches!(
                    to,
                    "submitting" | "expired" | "released" | "blocked" | "error"
                )
        }
        Some("submitting" | "submitted" | "checking" | "kernel_verified") => {
            let stages = ["submitting", "submitted", "checking", "kernel_verified"];
            let start = stages.iter().position(|s| Some(*s) == from)?;
            stages[start..].contains(&to)
                || matches!(
                    to,
                    "accepted" | "rejected" | "expired" | "released" | "blocked" | "error"
                )
        }
        Some("expired") => matches!(to, "expired" | "claiming"),
        Some("blocked") => matches!(
            to,
            "blocked"
                | "claiming"
                | "claimed"
                | "submitting"
                | "submitted"
                | "checking"
                | "kernel_verified"
                | "rejected"
        ),
        Some("accepted" | "released" | "error") => from == Some(to),
        _ => false,
    };
    allowed.then_some(to)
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
