use std::fmt;

use etcd_client::{Client, Compare, CompareOp, Txn, TxnOp};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RotationPhase {
    Prepared,
    Signed,
    Distributed,
    TrustPublished,
    Issuing,
    Draining,
    Idle,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct RotationState {
    pub schema_version: u8,
    pub generation: u32,
    pub previous_generation: u32,
    pub phase: RotationPhase,
    pub updated_at_unix_s: i64,
    pub updated_by: String,
    pub note: String,
}

#[derive(Debug)]
pub enum RotationError {
    Etcd(etcd_client::Error),
    Json(serde_json::Error),
    Invalid(String),
}

impl fmt::Display for RotationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Etcd(error) => write!(formatter, "etcd rotation state failed: {error}"),
            Self::Json(error) => write!(formatter, "rotation state JSON failed: {error}"),
            Self::Invalid(message) => write!(formatter, "invalid rotation state: {message}"),
        }
    }
}

impl std::error::Error for RotationError {}

impl From<etcd_client::Error> for RotationError {
    fn from(error: etcd_client::Error) -> Self {
        Self::Etcd(error)
    }
}

impl From<serde_json::Error> for RotationError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

pub async fn load_rotation_state(
    client: &mut Client,
    cluster_id: &str,
) -> Result<Option<RotationState>, RotationError> {
    let response = client.get(rotation_key(cluster_id), None).await?;
    response
        .kvs()
        .first()
        .map(|value| serde_json::from_slice(value.value()).map_err(Into::into))
        .transpose()
}

pub async fn begin_rotation(
    client: &mut Client,
    cluster_id: &str,
    generation: u32,
    previous_generation: u32,
    operator: &str,
    now_unix_s: i64,
) -> Result<RotationState, RotationError> {
    if generation <= previous_generation || operator.is_empty() {
        return Err(RotationError::Invalid(
            "new generation must be greater than previous generation".to_owned(),
        ));
    }
    if let Some(existing) = load_rotation_state(client, cluster_id).await?
        && existing.phase != RotationPhase::Idle
    {
        return Err(RotationError::Invalid(
            "another rotation is already in progress".to_owned(),
        ));
    }
    let state = RotationState {
        schema_version: 1,
        generation,
        previous_generation,
        phase: RotationPhase::Prepared,
        updated_at_unix_s: now_unix_s,
        updated_by: operator.to_owned(),
        note: "run offline root signing, then distribute the new Issuing CA key".to_owned(),
    };
    store_state(client, cluster_id, &state, None).await?;
    Ok(state)
}

pub async fn transition_rotation(
    client: &mut Client,
    cluster_id: &str,
    next: RotationPhase,
    operator: &str,
    note: &str,
    now_unix_s: i64,
) -> Result<RotationState, RotationError> {
    let response = client.get(rotation_key(cluster_id), None).await?;
    let value = response
        .kvs()
        .first()
        .ok_or_else(|| RotationError::Invalid("no rotation is in progress".to_owned()))?;
    let stored: RotationState = serde_json::from_slice(value.value())?;
    let revision = value.mod_revision();
    if !allowed_transition(stored.phase, next) {
        return Err(RotationError::Invalid(format!(
            "cannot move from {:?} to {next:?}",
            stored.phase
        )));
    }
    let mut state = stored.clone();
    state.phase = next;
    state.updated_at_unix_s = now_unix_s;
    state.updated_by = operator.to_owned();
    state.note = note.to_owned();
    store_state(client, cluster_id, &state, Some(revision)).await?;
    Ok(state)
}

fn allowed_transition(from: RotationPhase, to: RotationPhase) -> bool {
    matches!(
        (from, to),
        (RotationPhase::Prepared, RotationPhase::Signed)
            | (RotationPhase::Signed, RotationPhase::Distributed)
            | (RotationPhase::Distributed, RotationPhase::TrustPublished)
            | (RotationPhase::TrustPublished, RotationPhase::Issuing)
            | (RotationPhase::Issuing, RotationPhase::Draining)
            | (RotationPhase::Draining, RotationPhase::Idle)
            | (RotationPhase::Prepared, RotationPhase::Idle)
            | (RotationPhase::Signed, RotationPhase::Idle)
            | (RotationPhase::Distributed, RotationPhase::Idle)
            | (RotationPhase::TrustPublished, RotationPhase::Idle)
    )
}

async fn store_state(
    client: &mut Client,
    cluster_id: &str,
    state: &RotationState,
    revision: Option<i64>,
) -> Result<(), RotationError> {
    let key = rotation_key(cluster_id);
    let value = serde_json::to_vec(state)?;
    let comparison = revision.map_or_else(
        || Compare::version(key.as_str(), CompareOp::Equal, 0),
        |revision| Compare::mod_revision(key.as_str(), CompareOp::Equal, revision),
    );
    let response = client
        .txn(
            Txn::new()
                .when([comparison])
                .and_then([TxnOp::put(key, value, None)]),
        )
        .await?;
    if !response.succeeded() {
        return Err(RotationError::Invalid(
            "rotation state changed concurrently".to_owned(),
        ));
    }
    Ok(())
}

pub fn rotation_key(cluster_id: &str) -> String {
    format!("/rcaster/{cluster_id}/pki/rotation/state")
}
