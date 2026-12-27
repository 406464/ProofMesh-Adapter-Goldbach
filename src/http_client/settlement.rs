//! Host project settlement acknowledgement and credential scope.
use super::{Method, ProofMeshHostClient, StatusCode, TransportError, Url};
use crate::config::{is_v4_project_path, RuntimeConfig};
use crate::cutover_store::ScoreLedgerEvent;
use crate::goldbach_report::Roster;
use serde_json::{json, Value};

impl ProofMeshHostClient {
    // Keep this client private. The optional Host admin credential is restricted
    // to roster reads and settlement writes for a single configured project.
    fn settlement_client(&self, config: &RuntimeConfig) -> Result<Self, TransportError> {
        config
            .validate_settlement_target()
            .map_err(|_| TransportError::InvalidUrl)?;
        if self.base_url != config.proofmesh_base_url {
            return Err(TransportError::InvalidUrl);
        }
        Ok(Self {
            base_url: self.base_url.clone(),
            token: config
                .settlement_token
                .as_ref()
                .or(self.token.as_ref())
                .cloned(),
            client: self.client.clone(),
        })
    }

    pub(crate) async fn configured_roster(
        &self,
        config: &RuntimeConfig,
    ) -> Result<Roster, TransportError> {
        self.settlement_client(config)?
            .get_project_roster(&config.project_id)
            .await
    }

    pub(crate) async fn push_configured_settlement(
        &self,
        config: &RuntimeConfig,
        event: &ScoreLedgerEvent,
    ) -> Result<Value, TransportError> {
        let url = config
            .settlement_sink_url
            .as_ref()
            .ok_or(TransportError::InvalidUrl)?;
        self.settlement_client(config)?
            .push_settlement_event(url, event)
            .await
    }

    /// Push one idempotent settled/reversed ledger event to an explicitly configured
    /// ProofMesh Host settlement sink endpoint (`PROOFMESH_SETTLEMENT_SINK_URL`).
    ///
    /// The canonical v4 endpoint must confirm this exact event, including replays.
    pub async fn push_settlement_event(
        &self,
        sink_url: &Url,
        event: &ScoreLedgerEvent,
    ) -> Result<Value, TransportError> {
        if sink_url.origin() != self.base_url.origin() {
            return Err(TransportError::InvalidUrl);
        }
        let payload = json!({
            "event_id": event.event_id,
            "source": event.source,
            "member_id": event.member_id,
            "subject": event.subject,
            "points": event.points,
            "reversal_of": event.reversal_of,
            "idempotency_key": event.idempotency_key,
            "created_at": event.created_at,
        });
        let (status, ack) = self
            .send_json_with_status(Method::POST, sink_url.clone(), Some(&payload))
            .await?;
        if is_v4_project_path(sink_url)
            && (status != StatusCode::OK
                || ack["event_id"].as_str() != Some(&event.event_id)
                || ack["idempotency_key"].as_str() != Some(&event.idempotency_key)
                || !ack["deduplicated"].is_boolean())
        {
            return Err(TransportError::SettlementAck);
        }
        Ok(ack)
    }
}
