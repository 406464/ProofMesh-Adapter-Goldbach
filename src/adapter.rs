//! Offline, durable Goldbach submission intent state machine.
//!
//! This module never performs network I/O. It records eligibility, emits
//! intents for a separately controlled gateway, and reconciles synthetic facts.

use crate::goldbach_retry::{classify_http_error, Backoff, ErrorClass};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::io;
use std::path::Path;

const STATE_SCHEMA: u32 = 1;
const MAX_STATE_BYTES: u64 = 16 * 1024 * 1024;

fn valid_id(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':' | b'.'))
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && value.bytes().any(|b| b != b'0')
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Stable business key for one project/delivery/final-merge identity.
pub fn submission_key(project_id: &str, delivery_id: &str, merge_version: u64) -> String {
    let binding = serde_json::to_vec(&(project_id, delivery_id, merge_version))
        .expect("string tuple serialization cannot fail");
    format!("submit:{delivery_id}:{}", &sha256_hex(&binding)[..32])
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Writer {
    pub id: String,
    pub epoch: u64,
}

impl Writer {
    pub fn new(id: impl Into<String>, epoch: u64) -> Result<Self, AdapterError> {
        let id = id.into();
        if !valid_id(&id) || epoch == 0 {
            return Err(AdapterError::InvalidInput(
                "invalid writer identity or epoch",
            ));
        }
        Ok(Self { id, epoch })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectGrant {
    pub project_id: String,
    pub authorization_version: u64,
    pub authorized: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewayEvent {
    pub schema_version: u8,
    pub event_id: String,
    pub project_id: String,
    pub delivery_id: String,
    pub kind: String,
    pub root: bool,
    pub evidence_level: String,
    pub merge_version: u64,
    pub source_sha256: String,
    pub authorization_version: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventEnvelope {
    pub position: u64,
    pub event: GatewayEvent,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IgnoreReason {
    NotAcceptedDelivery,
    RetractionWithoutTrackedIntent,
    NotRootDelivery,
    NotFinalEvidence,
    ZeroMergeVersion,
    ProjectNotAuthorized,
    AuthorizationVersionMismatch,
    StaleMergeVersion,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Disposition {
    Ignored { reason: IgnoreReason },
    NeedsRecheck { key: String },
    AlreadyTracked { key: String },
    RetractionRecorded { key: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventReceipt {
    pub event_id: String,
    pub position: u64,
    pub disposition: Disposition,
    pub deduplicated: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SubmissionStatus {
    AwaitingRecheck,
    Pending,
    Dispatching,
    RetryScheduled,
    UncertainAwaitingQuery,
    Reconciled,
    FailedTerminal,
    Superseded,
    Withdrawn,
}

impl SubmissionStatus {
    fn terminal(self) -> bool {
        matches!(
            self,
            Self::Reconciled | Self::FailedTerminal | Self::Superseded | Self::Withdrawn
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfficialReceipt {
    pub receipt_id: String,
    pub source_sha256: String,
    pub observed_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Submission {
    pub key: String,
    pub project_id: String,
    pub delivery_id: String,
    pub merge_version: u64,
    pub source_sha256: String,
    pub authorization_version: u64,
    pub origin_event_id: String,
    pub status: SubmissionStatus,
    pub attempts: u32,
    pub next_retry_at_ms: Option<u64>,
    pub last_error: Option<String>,
    pub official_receipt: Option<OfficialReceipt>,
    pub withdrawn: bool,
    pub superseded_by_version: Option<u64>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinalVersion {
    pub merge_version: u64,
    pub delivery_id: String,
    pub source_sha256: String,
    pub event_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct SeenEvent {
    fingerprint: String,
    receipt: EventReceipt,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdapterConfig {
    pub max_attempts: u32,
    pub backoff_base_ms: u64,
    pub backoff_max_ms: u64,
    pub circuit_failure_threshold: u32,
    pub circuit_cooldown_ms: u64,
}

impl Default for AdapterConfig {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            backoff_base_ms: 2_000,
            backoff_max_ms: 300_000,
            circuit_failure_threshold: 3,
            circuit_cooldown_ms: 30_000,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryReason {
    OutcomeUnknown,
    WithdrawnWhileInFlight,
    SupersededWhileInFlight,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Effect {
    None,
    GatewaySendReady {
        key: String,
    },
    DispatchRecorded {
        key: String,
        attempt: u32,
    },
    QueryGateway {
        key: String,
        reason: QueryReason,
    },
    RetryScheduled {
        key: String,
        at_ms: u64,
        attempt: u32,
    },
    Deferred {
        key: String,
        until_ms: u64,
    },
    BlockedByAuthorization {
        key: String,
    },
    Reconciled {
        key: String,
        receipt_id: String,
    },
    DeadLettered {
        key: String,
        reason: String,
    },
    Superseded {
        key: String,
        by_version: u64,
    },
    Withdrawn {
        key: String,
    },
    GatewayOffline {
        until_ms: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "fact", rename_all = "snake_case")]
pub enum GatewayFact {
    RecheckConfirmed {
        key: String,
        delivery_id: String,
        merge_version: u64,
        source_sha256: String,
    },
    DispatchStarted {
        key: String,
    },
    OutcomeUnknown {
        key: String,
    },
    ConfirmedAbsent {
        key: String,
        http_status: u16,
        retry_after_ms: Option<u64>,
    },
    StatusNotFound {
        key: String,
    },
    Receipt {
        key: String,
        receipt_id: String,
        source_sha256: String,
    },
    GatewayOffline {
        until_ms: u64,
    },
    GatewayOnline,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdapterError {
    Fenced,
    InvalidInput(&'static str),
    InvalidEvent(String),
    ClockRegression,
    UnknownSubmission(String),
    InvalidTransition {
        key: String,
        status: SubmissionStatus,
    },
    SourceMismatch(String),
    ReceiptConflict(String),
    EventIdConflict(String),
    PositionCollision(u64),
    Persistence(String),
}

impl fmt::Display for AdapterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fenced => write!(f, "writer epoch is fenced"),
            Self::InvalidInput(reason) => write!(f, "invalid input: {reason}"),
            Self::InvalidEvent(reason) => write!(f, "invalid event: {reason}"),
            Self::ClockRegression => write!(f, "timestamp precedes persisted state"),
            Self::UnknownSubmission(key) => write!(f, "unknown submission key: {key}"),
            Self::InvalidTransition { key, status } => {
                write!(f, "invalid transition for {key} from {status:?}")
            }
            Self::SourceMismatch(key) => write!(f, "source digest does not match {key}"),
            Self::ReceiptConflict(key) => write!(f, "different receipt already recorded for {key}"),
            Self::EventIdConflict(id) => write!(f, "event id reused with different payload: {id}"),
            Self::PositionCollision(position) => {
                write!(
                    f,
                    "stream position {position} already belongs to another event"
                )
            }
            Self::Persistence(reason) => write!(f, "persistence error: {reason}"),
        }
    }
}

impl std::error::Error for AdapterError {}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Adapter {
    schema_version: u32,
    pub writer: Writer,
    pub config: AdapterConfig,
    pub projects: BTreeMap<String, ProjectGrant>,
    pub final_versions: BTreeMap<String, FinalVersion>,
    pub submissions: BTreeMap<String, Submission>,
    event_receipts: BTreeMap<String, SeenEvent>,
    positions: BTreeMap<u64, String>,
    pub contiguous_position: u64,
    pub consecutive_retryable_failures: u32,
    pub circuit_open_until_ms: Option<u64>,
    pub gateway_offline_until_ms: Option<u64>,
    pub updated_at_ms: u64,
}

impl Adapter {
    pub fn new(writer_id: impl Into<String>, epoch: u64) -> Result<Self, AdapterError> {
        let writer = Writer::new(writer_id, epoch)?;
        Ok(Self {
            schema_version: STATE_SCHEMA,
            writer,
            config: AdapterConfig::default(),
            projects: BTreeMap::new(),
            final_versions: BTreeMap::new(),
            submissions: BTreeMap::new(),
            event_receipts: BTreeMap::new(),
            positions: BTreeMap::new(),
            contiguous_position: 0,
            consecutive_retryable_failures: 0,
            circuit_open_until_ms: None,
            gateway_offline_until_ms: None,
            updated_at_ms: 0,
        })
    }

    pub fn with_config(mut self, config: AdapterConfig) -> Self {
        self.config = config;
        self
    }

    fn ensure_writer(&self, actor: &Writer) -> Result<(), AdapterError> {
        if self.schema_version != STATE_SCHEMA || self.writer != *actor {
            return Err(AdapterError::Fenced);
        }
        Ok(())
    }

    fn check_clock(&self, now_ms: u64) -> Result<(), AdapterError> {
        if now_ms < self.updated_at_ms {
            Err(AdapterError::ClockRegression)
        } else {
            Ok(())
        }
    }

    pub fn authorize_project(
        &mut self,
        actor: &Writer,
        grant: ProjectGrant,
        now_ms: u64,
    ) -> Result<(), AdapterError> {
        self.ensure_writer(actor)?;
        self.check_clock(now_ms)?;
        if !valid_id(&grant.project_id) || grant.authorization_version == 0 {
            return Err(AdapterError::InvalidInput("invalid project grant"));
        }
        self.projects.insert(grant.project_id.clone(), grant);
        self.updated_at_ms = now_ms;
        Ok(())
    }

    /// Transfer the single-writer role. Epochs only move forward; a rolled-back
    /// binary may take over again only with a fresh, higher epoch.
    pub fn takeover(
        &mut self,
        actor: &Writer,
        next: Writer,
        now_ms: u64,
    ) -> Result<(), AdapterError> {
        self.ensure_writer(actor)?;
        self.check_clock(now_ms)?;
        if next.epoch <= self.writer.epoch {
            return Err(AdapterError::InvalidInput("writer epoch must increase"));
        }
        self.writer = next;
        self.updated_at_ms = now_ms;
        Ok(())
    }

    pub fn persist(&self, actor: &Writer, path: &Path) -> Result<(), AdapterError> {
        self.ensure_writer(actor)?;
        if path.exists() {
            let on_disk = Self::load(path)?;
            if on_disk.writer != self.writer && self.writer.epoch <= on_disk.writer.epoch {
                return Err(AdapterError::Fenced);
            }
        }
        let bytes = serde_json::to_vec_pretty(self)
            .map_err(|e| AdapterError::Persistence(e.to_string()))?;
        if bytes.len() as u64 > MAX_STATE_BYTES {
            return Err(AdapterError::Persistence("state exceeds size limit".into()));
        }
        let tmp = path.with_extension("tmp");
        fs::write(&tmp, &bytes).map_err(|e| AdapterError::Persistence(e.to_string()))?;
        match fs::rename(&tmp, path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                fs::remove_file(path).map_err(|e| AdapterError::Persistence(e.to_string()))?;
                fs::rename(&tmp, path).map_err(|e| AdapterError::Persistence(e.to_string()))
            }
            Err(e) => {
                let _ = fs::remove_file(&tmp);
                Err(AdapterError::Persistence(e.to_string()))
            }
        }
    }

    pub fn load(path: &Path) -> Result<Self, AdapterError> {
        let metadata = fs::metadata(path).map_err(|e| AdapterError::Persistence(e.to_string()))?;
        if metadata.len() > MAX_STATE_BYTES {
            return Err(AdapterError::Persistence("state exceeds size limit".into()));
        }
        let bytes = fs::read(path).map_err(|e| AdapterError::Persistence(e.to_string()))?;
        let adapter: Self = serde_json::from_slice(&bytes)
            .map_err(|e| AdapterError::Persistence(format!("invalid state: {e}")))?;
        if adapter.schema_version != STATE_SCHEMA {
            return Err(AdapterError::Persistence("unsupported state schema".into()));
        }
        Ok(adapter)
    }

    fn authorized_for(&self, sub: &Submission) -> bool {
        self.projects.get(&sub.project_id).is_some_and(|grant| {
            grant.authorized && grant.authorization_version == sub.authorization_version
        })
    }

    fn validate_event_shape(&self, envelope: &EventEnvelope) -> Result<(), AdapterError> {
        if envelope.position == 0 {
            return Err(AdapterError::InvalidEvent(
                "position must be positive".into(),
            ));
        }
        let event = &envelope.event;
        if event.schema_version != 1
            || !valid_id(&event.event_id)
            || !valid_id(&event.project_id)
            || !valid_id(&event.delivery_id)
            || event.authorization_version == 0
            || event.kind.len() > 128
        {
            return Err(AdapterError::InvalidEvent("invalid envelope fields".into()));
        }
        if event.kind == "delivery.accepted" && !valid_digest(&event.source_sha256) {
            return Err(AdapterError::InvalidEvent(
                "source_sha256 must be 64 lowercase non-zero hex characters".into(),
            ));
        }
        Ok(())
    }

    pub fn ingest(
        &mut self,
        actor: &Writer,
        envelope: EventEnvelope,
        now_ms: u64,
    ) -> Result<EventReceipt, AdapterError> {
        self.ensure_writer(actor)?;
        self.check_clock(now_ms)?;
        self.validate_event_shape(&envelope)?;
        let fingerprint = sha256_hex(
            &serde_json::to_vec(&envelope)
                .map_err(|e| AdapterError::InvalidEvent(e.to_string()))?,
        );
        let event = &envelope.event;
        if let Some(previous) = self.event_receipts.get(&event.event_id) {
            if previous.fingerprint != fingerprint {
                return Err(AdapterError::EventIdConflict(event.event_id.clone()));
            }
            let mut receipt = previous.receipt.clone();
            receipt.deduplicated = true;
            return Ok(receipt);
        }
        if self.positions.contains_key(&envelope.position) {
            return Err(AdapterError::PositionCollision(envelope.position));
        }
        let disposition = self.classify_event(event, now_ms)?;
        let receipt = EventReceipt {
            event_id: event.event_id.clone(),
            position: envelope.position,
            disposition,
            deduplicated: false,
        };
        self.event_receipts.insert(
            event.event_id.clone(),
            SeenEvent {
                fingerprint,
                receipt: receipt.clone(),
            },
        );
        self.positions
            .insert(envelope.position, event.event_id.clone());
        while self.positions.contains_key(&(self.contiguous_position + 1)) {
            self.contiguous_position += 1;
        }
        self.updated_at_ms = now_ms;
        Ok(receipt)
    }

    fn classify_event(
        &mut self,
        event: &GatewayEvent,
        now_ms: u64,
    ) -> Result<Disposition, AdapterError> {
        let grant = self.projects.get(&event.project_id);
        if !grant.is_some_and(|g| g.authorized) {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::ProjectNotAuthorized,
            });
        }
        if grant.map(|g| g.authorization_version) != Some(event.authorization_version) {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::AuthorizationVersionMismatch,
            });
        }
        if event.kind == "delivery.retracted" {
            return Ok(self.withdraw_delivery(event, now_ms));
        }
        if event.kind != "delivery.accepted" {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::NotAcceptedDelivery,
            });
        }
        if !event.root {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::NotRootDelivery,
            });
        }
        if event.evidence_level != "l2_merged" {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::NotFinalEvidence,
            });
        }
        if event.merge_version == 0 {
            return Ok(Disposition::Ignored {
                reason: IgnoreReason::ZeroMergeVersion,
            });
        }
        if let Some(final_version) = self.final_versions.get(&event.project_id) {
            if event.merge_version < final_version.merge_version {
                return Ok(Disposition::Ignored {
                    reason: IgnoreReason::StaleMergeVersion,
                });
            }
            if event.merge_version == final_version.merge_version {
                let key =
                    submission_key(&event.project_id, &event.delivery_id, event.merge_version);
                if event.source_sha256 != final_version.source_sha256
                    || event.delivery_id != final_version.delivery_id
                {
                    return Err(AdapterError::SourceMismatch(key));
                }
                return Ok(Disposition::AlreadyTracked { key });
            }
        }
        let key = submission_key(&event.project_id, &event.delivery_id, event.merge_version);
        if let Some(existing) = self.submissions.get(&key) {
            return if existing.source_sha256 == event.source_sha256 {
                Ok(Disposition::AlreadyTracked { key })
            } else {
                Err(AdapterError::SourceMismatch(key))
            };
        }

        for other in self.submissions.values_mut() {
            if other.project_id == event.project_id
                && other.key != key
                && other.superseded_by_version.is_none()
                && !other.status.terminal()
            {
                other.superseded_by_version = Some(event.merge_version);
                match other.status {
                    SubmissionStatus::AwaitingRecheck
                    | SubmissionStatus::Pending
                    | SubmissionStatus::RetryScheduled => {
                        other.status = SubmissionStatus::Superseded;
                        other.next_retry_at_ms = None;
                        other.last_error = Some("superseded_by_newer_final_merge".into());
                        other.updated_at_ms = now_ms;
                    }
                    _ => {}
                }
            }
        }
        let submission = Submission {
            key: key.clone(),
            project_id: event.project_id.clone(),
            delivery_id: event.delivery_id.clone(),
            merge_version: event.merge_version,
            source_sha256: event.source_sha256.clone(),
            authorization_version: event.authorization_version,
            origin_event_id: event.event_id.clone(),
            status: SubmissionStatus::AwaitingRecheck,
            attempts: 0,
            next_retry_at_ms: None,
            last_error: None,
            official_receipt: None,
            withdrawn: false,
            superseded_by_version: None,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        };
        self.submissions.insert(key.clone(), submission);
        self.final_versions.insert(
            event.project_id.clone(),
            FinalVersion {
                merge_version: event.merge_version,
                delivery_id: event.delivery_id.clone(),
                source_sha256: event.source_sha256.clone(),
                event_id: event.event_id.clone(),
            },
        );
        Ok(Disposition::NeedsRecheck { key })
    }

    fn withdraw_delivery(&mut self, event: &GatewayEvent, now_ms: u64) -> Disposition {
        let mut selected: Option<String> = None;
        for submission in self.submissions.values_mut() {
            if submission.project_id != event.project_id
                || submission.delivery_id != event.delivery_id
                || submission.status == SubmissionStatus::Reconciled
                || submission.withdrawn
                || submission.superseded_by_version.is_some()
                || (event.merge_version > 0 && submission.merge_version > event.merge_version)
            {
                continue;
            }
            submission.withdrawn = true;
            submission.updated_at_ms = now_ms;
            match submission.status {
                SubmissionStatus::AwaitingRecheck
                | SubmissionStatus::Pending
                | SubmissionStatus::RetryScheduled => {
                    submission.status = SubmissionStatus::Withdrawn;
                    submission.next_retry_at_ms = None;
                    submission.last_error = Some("delivery_retracted".into());
                }
                SubmissionStatus::Dispatching | SubmissionStatus::UncertainAwaitingQuery => {
                    submission.last_error = Some("delivery_retracted_while_in_flight".into());
                }
                _ => {}
            }
            selected = Some(submission.key.clone());
        }
        match selected {
            Some(key) => Disposition::RetractionRecorded { key },
            None => Disposition::Ignored {
                reason: IgnoreReason::RetractionWithoutTrackedIntent,
            },
        }
    }

    fn submission_mut(&mut self, key: &str) -> Result<&mut Submission, AdapterError> {
        self.submissions
            .get_mut(key)
            .ok_or_else(|| AdapterError::UnknownSubmission(key.to_string()))
    }

    fn invalid_transition(&self, key: &str) -> AdapterError {
        AdapterError::InvalidTransition {
            key: key.to_string(),
            status: self
                .submissions
                .get(key)
                .map(|s| s.status)
                .unwrap_or(SubmissionStatus::FailedTerminal),
        }
    }

    fn retry_delay_ms(&self, attempt: u32) -> Option<u64> {
        let policy = Backoff {
            base_seconds: self.config.backoff_base_ms as f64 / 1000.,
            max_seconds: self.config.backoff_max_ms as f64 / 1000.,
            jitter_ratio: 0.25,
        };
        // Offline replay fixes the jitter sample; production jitter is owned by the transport.
        let seconds = policy.delay(u64::from(attempt), 0.5)?;
        Some((seconds * 1000.).round() as u64)
    }

    fn schedule_retry(
        &mut self,
        key: &str,
        now_ms: u64,
        retry_after_ms: Option<u64>,
    ) -> Result<Effect, AdapterError> {
        let attempts = self
            .submissions
            .get(key)
            .ok_or_else(|| AdapterError::UnknownSubmission(key.to_string()))?
            .attempts;
        let delay = self
            .retry_delay_ms(attempts)
            .ok_or(AdapterError::InvalidInput("invalid retry policy"))?;
        let retry_floor = now_ms.saturating_add(retry_after_ms.unwrap_or(0));
        let until_ms = now_ms.saturating_add(delay).max(retry_floor);
        let sub = self.submission_mut(key)?;
        sub.status = SubmissionStatus::RetryScheduled;
        sub.next_retry_at_ms = Some(until_ms);
        sub.updated_at_ms = now_ms;
        self.consecutive_retryable_failures = self.consecutive_retryable_failures.saturating_add(1);
        if self.consecutive_retryable_failures >= self.config.circuit_failure_threshold {
            self.circuit_open_until_ms =
                Some(now_ms.saturating_add(self.config.circuit_cooldown_ms));
        }
        Ok(Effect::RetryScheduled {
            key: key.to_string(),
            at_ms: until_ms,
            attempt: attempts,
        })
    }

    pub fn record_fact(
        &mut self,
        actor: &Writer,
        fact: GatewayFact,
        now_ms: u64,
    ) -> Result<Effect, AdapterError> {
        self.ensure_writer(actor)?;
        self.check_clock(now_ms)?;
        let effect = match fact {
            GatewayFact::GatewayOffline { until_ms } => {
                if until_ms < now_ms {
                    return Err(AdapterError::InvalidInput("offline deadline precedes now"));
                }
                self.gateway_offline_until_ms =
                    Some(self.gateway_offline_until_ms.unwrap_or(0).max(until_ms));
                Effect::GatewayOffline { until_ms }
            }
            GatewayFact::GatewayOnline => {
                self.gateway_offline_until_ms = None;
                Effect::None
            }
            GatewayFact::RecheckConfirmed {
                key,
                delivery_id,
                merge_version,
                source_sha256,
            } => {
                let current = self
                    .submissions
                    .get(&key)
                    .ok_or_else(|| AdapterError::UnknownSubmission(key.clone()))?;
                if current.delivery_id != delivery_id
                    || current.merge_version != merge_version
                    || current.source_sha256 != source_sha256
                {
                    return Err(AdapterError::SourceMismatch(key));
                }
                if current.status != SubmissionStatus::AwaitingRecheck
                    && current.status != SubmissionStatus::Pending
                {
                    return Err(self.invalid_transition(&key));
                }
                let authorized = self.projects.get(&current.project_id).is_some_and(|grant| {
                    grant.authorized && grant.authorization_version == current.authorization_version
                });
                if !authorized {
                    return Ok(Effect::BlockedByAuthorization { key });
                }
                let sub = self.submission_mut(&key)?;
                sub.status = SubmissionStatus::Pending;
                sub.updated_at_ms = now_ms;
                Effect::GatewaySendReady { key }
            }
            GatewayFact::DispatchStarted { key } => {
                let current = self
                    .submissions
                    .get(&key)
                    .ok_or_else(|| AdapterError::UnknownSubmission(key.clone()))?;
                if current.withdrawn {
                    return Ok(Effect::Withdrawn { key });
                }
                if let Some(by_version) = current.superseded_by_version {
                    return Ok(Effect::Superseded { key, by_version });
                }
                if !matches!(
                    current.status,
                    SubmissionStatus::Pending | SubmissionStatus::RetryScheduled
                ) {
                    return Err(self.invalid_transition(&key));
                }
                if !self.authorized_for(current) {
                    return Ok(Effect::BlockedByAuthorization { key });
                }
                if self
                    .gateway_offline_until_ms
                    .is_some_and(|until| now_ms >= until)
                {
                    self.gateway_offline_until_ms = None;
                }
                if let Some(until_ms) = self.gateway_offline_until_ms {
                    return Ok(Effect::Deferred { key, until_ms });
                }
                if self
                    .circuit_open_until_ms
                    .is_some_and(|until| now_ms >= until)
                {
                    self.circuit_open_until_ms = None;
                    self.consecutive_retryable_failures = 0;
                }
                if let Some(until_ms) = self.circuit_open_until_ms {
                    return Ok(Effect::Deferred { key, until_ms });
                }
                if let Some(at_ms) = current.next_retry_at_ms.filter(|at| now_ms < *at) {
                    return Ok(Effect::Deferred {
                        key,
                        until_ms: at_ms,
                    });
                }
                if current.attempts >= self.config.max_attempts {
                    self.submission_mut(&key)?.status = SubmissionStatus::FailedTerminal;
                    self.submission_mut(&key)?.last_error = Some("retry_budget_exhausted".into());
                    return Ok(Effect::DeadLettered {
                        key,
                        reason: "retry_budget_exhausted".into(),
                    });
                }
                let sub = self.submission_mut(&key)?;
                sub.status = SubmissionStatus::Dispatching;
                sub.attempts += 1;
                sub.next_retry_at_ms = None;
                sub.last_error = None;
                sub.updated_at_ms = now_ms;
                Effect::DispatchRecorded {
                    key,
                    attempt: sub.attempts,
                }
            }
            GatewayFact::OutcomeUnknown { key } => {
                let sub = self.submission_mut(&key)?;
                if sub.status != SubmissionStatus::Dispatching {
                    return Err(self.invalid_transition(&key));
                }
                sub.status = SubmissionStatus::UncertainAwaitingQuery;
                sub.last_error = Some("outcome_unknown_query_before_retry".into());
                sub.updated_at_ms = now_ms;
                Effect::QueryGateway {
                    key,
                    reason: QueryReason::OutcomeUnknown,
                }
            }
            GatewayFact::ConfirmedAbsent {
                key,
                http_status,
                retry_after_ms,
            } => {
                let status = self
                    .submissions
                    .get(&key)
                    .ok_or_else(|| AdapterError::UnknownSubmission(key.clone()))?
                    .status;
                if status != SubmissionStatus::Dispatching {
                    return Err(self.invalid_transition(&key));
                }
                let Some(class) = classify_http_error(http_status) else {
                    return Err(AdapterError::InvalidInput("unclassified HTTP status"));
                };
                let current = self.submissions.get(&key).expect("submission exists");
                if current.withdrawn {
                    self.submission_mut(&key)?.status = SubmissionStatus::Withdrawn;
                    self.submission_mut(&key)?.last_error =
                        Some("confirmed_absent_after_retraction".into());
                    return Ok(Effect::Withdrawn { key });
                }
                if let Some(by_version) = current.superseded_by_version {
                    self.submission_mut(&key)?.status = SubmissionStatus::Superseded;
                    self.submission_mut(&key)?.last_error =
                        Some("confirmed_absent_after_supersede".into());
                    return Ok(Effect::Superseded { key, by_version });
                }
                if !self.authorized_for(current) {
                    return Ok(Effect::BlockedByAuthorization { key });
                }
                if class == ErrorClass::Terminal || current.attempts >= self.config.max_attempts {
                    let reason = if class == ErrorClass::Terminal {
                        format!("terminal_http_{http_status}")
                    } else {
                        "retry_budget_exhausted".into()
                    };
                    let sub = self.submission_mut(&key)?;
                    sub.status = SubmissionStatus::FailedTerminal;
                    sub.last_error = Some(reason.clone());
                    sub.next_retry_at_ms = None;
                    sub.updated_at_ms = now_ms;
                    Effect::DeadLettered { key, reason }
                } else {
                    let sub = self.submission_mut(&key)?;
                    sub.last_error = Some(format!("confirmed_absent_http_{http_status}"));
                    sub.updated_at_ms = now_ms;
                    self.schedule_retry(&key, now_ms, retry_after_ms)?
                }
            }
            GatewayFact::StatusNotFound { key } => {
                let status = self
                    .submissions
                    .get(&key)
                    .ok_or_else(|| AdapterError::UnknownSubmission(key.clone()))?
                    .status;
                if !matches!(
                    status,
                    SubmissionStatus::UncertainAwaitingQuery | SubmissionStatus::Dispatching
                ) {
                    return Err(self.invalid_transition(&key));
                }
                let current = self.submissions.get(&key).expect("submission exists");
                if current.withdrawn {
                    let sub = self.submission_mut(&key)?;
                    sub.status = SubmissionStatus::Withdrawn;
                    sub.last_error = Some("confirmed_absent_after_retraction".into());
                    sub.updated_at_ms = now_ms;
                    return Ok(Effect::Withdrawn { key });
                }
                if let Some(by_version) = current.superseded_by_version {
                    let sub = self.submission_mut(&key)?;
                    sub.status = SubmissionStatus::Superseded;
                    sub.last_error = Some("confirmed_absent_after_supersede".into());
                    sub.updated_at_ms = now_ms;
                    return Ok(Effect::Superseded { key, by_version });
                }
                if current.attempts >= self.config.max_attempts {
                    let sub = self.submission_mut(&key)?;
                    sub.status = SubmissionStatus::FailedTerminal;
                    sub.last_error = Some("retry_budget_exhausted".into());
                    sub.updated_at_ms = now_ms;
                    return Ok(Effect::DeadLettered {
                        key,
                        reason: "retry_budget_exhausted".into(),
                    });
                }
                let sub = self.submission_mut(&key)?;
                sub.last_error = Some("confirmed_absent_after_query".into());
                sub.updated_at_ms = now_ms;
                self.schedule_retry(&key, now_ms, None)?
            }
            GatewayFact::Receipt {
                key,
                receipt_id,
                source_sha256,
            } => {
                if receipt_id.is_empty()
                    || receipt_id.len() > 200
                    || receipt_id
                        .chars()
                        .any(|c| c.is_control() || c.is_whitespace())
                {
                    return Err(AdapterError::InvalidInput("invalid official receipt id"));
                }
                let current = self
                    .submissions
                    .get(&key)
                    .ok_or_else(|| AdapterError::UnknownSubmission(key.clone()))?;
                if current.source_sha256 != source_sha256 {
                    return Err(AdapterError::SourceMismatch(key));
                }
                if let Some(receipt) = &current.official_receipt {
                    return if receipt.receipt_id == receipt_id
                        && current.status == SubmissionStatus::Reconciled
                    {
                        Ok(Effect::Reconciled {
                            key,
                            receipt_id: receipt.receipt_id.clone(),
                        })
                    } else {
                        Err(AdapterError::ReceiptConflict(key))
                    };
                }
                if current.attempts == 0
                    || !matches!(
                        current.status,
                        SubmissionStatus::Dispatching
                            | SubmissionStatus::UncertainAwaitingQuery
                            | SubmissionStatus::RetryScheduled
                            | SubmissionStatus::FailedTerminal
                    )
                {
                    return Err(self.invalid_transition(&key));
                }
                let sub = self.submission_mut(&key)?;
                sub.status = SubmissionStatus::Reconciled;
                sub.last_error = None;
                sub.next_retry_at_ms = None;
                sub.updated_at_ms = now_ms;
                sub.official_receipt = Some(OfficialReceipt {
                    receipt_id: receipt_id.clone(),
                    source_sha256,
                    observed_at_ms: now_ms,
                });
                self.consecutive_retryable_failures = 0;
                self.circuit_open_until_ms = None;
                Effect::Reconciled { key, receipt_id }
            }
        };
        self.updated_at_ms = now_ms;
        Ok(effect)
    }
}
