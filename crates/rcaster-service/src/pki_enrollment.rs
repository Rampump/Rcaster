use std::{fmt, net::IpAddr, time::Duration};

use etcd_client::{Client, Compare, CompareOp, GetOptions, Txn, TxnOp};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::pki::{NodeRole, PkiError, csr_public_key_fingerprint};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EnrollmentState {
    Pending,
    Approved,
    Issued,
    Active,
    Rejected,
    Expired,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct JoinRequestInput {
    pub cluster_id: String,
    pub caster_id: String,
    pub role: NodeRole,
    pub hostnames: Vec<String>,
    pub ips: Vec<IpAddr>,
    pub csr_pem: String,
    pub version: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct JoinRequestRecord {
    pub schema_version: u8,
    pub request_id: String,
    pub cluster_id: String,
    pub caster_id: String,
    pub role: NodeRole,
    pub hostnames: Vec<String>,
    pub ips: Vec<IpAddr>,
    pub version: String,
    pub csr_pem: String,
    pub public_key_fingerprint: String,
    pub activation_hash: String,
    pub source_ip: Option<String>,
    pub state: EnrollmentState,
    pub created_at_unix_s: i64,
    pub expires_at_unix_s: i64,
    pub approved_by: Option<String>,
    pub approved_at_unix_s: Option<i64>,
    pub certificate_pem: Option<String>,
    pub chain_pem: Option<String>,
    pub certificate_fingerprint: Option<String>,
    pub serial_number: Option<String>,
    pub rejection_reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredJoinRequest {
    pub record: JoinRequestRecord,
    pub revision: i64,
}

#[derive(Debug)]
pub enum EnrollmentError {
    InvalidInput(String),
    InvalidTransition {
        from: EnrollmentState,
        action: &'static str,
    },
    Expired,
    ActivationMismatch,
    Store(String),
    Pki(PkiError),
}

impl fmt::Display for EnrollmentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput(message) => {
                write!(formatter, "invalid enrollment request: {message}")
            }
            Self::InvalidTransition { from, action } => {
                write!(formatter, "cannot {action} a request in state {from:?}")
            }
            Self::Expired => formatter.write_str("enrollment request has expired"),
            Self::ActivationMismatch => formatter.write_str("activation secret does not match"),
            Self::Store(message) => write!(formatter, "enrollment storage failed: {message}"),
            Self::Pki(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for EnrollmentError {}

impl From<PkiError> for EnrollmentError {
    fn from(error: PkiError) -> Self {
        Self::Pki(error)
    }
}

impl JoinRequestRecord {
    pub fn pending(
        input: JoinRequestInput,
        activation_secret: &str,
        source_ip: Option<String>,
        ttl: Duration,
        now_unix_s: i64,
    ) -> Result<(Self, String), EnrollmentError> {
        if input.cluster_id.is_empty()
            || input.caster_id.is_empty()
            || input.hostnames.is_empty() && input.ips.is_empty()
            || input.hostnames.iter().any(|host| host.trim().is_empty())
            || input.version.is_empty()
        {
            return Err(EnrollmentError::InvalidInput(
                "identity, endpoint or version fields are missing".to_owned(),
            ));
        }
        let ttl_s = i64::try_from(ttl.as_secs())
            .map_err(|_| EnrollmentError::InvalidInput("TTL is too large".to_owned()))?;
        if ttl_s <= 0 {
            return Err(EnrollmentError::InvalidInput(
                "TTL must be positive".to_owned(),
            ));
        }
        if activation_secret.len() < 32 {
            return Err(EnrollmentError::InvalidInput(
                "activation secret must contain at least 32 characters".to_owned(),
            ));
        }
        let public_key_fingerprint = csr_public_key_fingerprint(&input.csr_pem)?;
        let request_id = random_hex(16);
        Ok((
            Self {
                schema_version: 1,
                request_id: request_id.clone(),
                cluster_id: input.cluster_id,
                caster_id: input.caster_id,
                role: input.role,
                hostnames: input.hostnames,
                ips: input.ips,
                version: input.version,
                csr_pem: input.csr_pem,
                public_key_fingerprint,
                activation_hash: secret_hash(activation_secret),
                source_ip,
                state: EnrollmentState::Pending,
                created_at_unix_s: now_unix_s,
                expires_at_unix_s: now_unix_s.saturating_add(ttl_s),
                approved_by: None,
                approved_at_unix_s: None,
                certificate_pem: None,
                chain_pem: None,
                certificate_fingerprint: None,
                serial_number: None,
                rejection_reason: None,
            },
            request_id,
        ))
    }

    pub fn verify_activation(&self, secret: &str) -> Result<(), EnrollmentError> {
        if self
            .activation_hash
            .as_bytes()
            .ct_eq(secret_hash(secret).as_bytes())
            .into()
        {
            Ok(())
        } else {
            Err(EnrollmentError::ActivationMismatch)
        }
    }

    pub fn approve(&mut self, approved_by: &str, now_unix_s: i64) -> Result<(), EnrollmentError> {
        self.ensure_not_expired(now_unix_s)?;
        self.require_state(EnrollmentState::Pending, "approve")?;
        if approved_by.is_empty() {
            return Err(EnrollmentError::InvalidInput(
                "approver identity is required".to_owned(),
            ));
        }
        self.state = EnrollmentState::Approved;
        self.approved_by = Some(approved_by.to_owned());
        self.approved_at_unix_s = Some(now_unix_s);
        Ok(())
    }

    pub fn reject(&mut self, reason: &str, now_unix_s: i64) -> Result<(), EnrollmentError> {
        self.ensure_not_expired(now_unix_s)?;
        self.require_state(EnrollmentState::Pending, "reject")?;
        if reason.trim().is_empty() {
            return Err(EnrollmentError::InvalidInput(
                "rejection reason is required".to_owned(),
            ));
        }
        self.state = EnrollmentState::Rejected;
        self.rejection_reason = Some(reason.trim().to_owned());
        Ok(())
    }

    pub fn mark_issued(
        &mut self,
        certificate_pem: String,
        chain_pem: String,
        certificate_fingerprint: String,
        serial_number: String,
    ) -> Result<(), EnrollmentError> {
        self.require_state(EnrollmentState::Approved, "issue")?;
        self.state = EnrollmentState::Issued;
        self.certificate_pem = Some(certificate_pem);
        self.chain_pem = Some(chain_pem);
        self.certificate_fingerprint = Some(certificate_fingerprint);
        self.serial_number = Some(serial_number);
        Ok(())
    }

    pub fn activate(&mut self, now_unix_s: i64) -> Result<(), EnrollmentError> {
        self.ensure_not_expired(now_unix_s)?;
        self.require_state(EnrollmentState::Issued, "activate")?;
        if self.certificate_pem.is_none() || self.chain_pem.is_none() {
            return Err(EnrollmentError::InvalidInput(
                "issued certificate material is missing".to_owned(),
            ));
        }
        self.state = EnrollmentState::Active;
        Ok(())
    }

    pub fn expire_if_needed(&mut self, now_unix_s: i64) -> bool {
        if matches!(
            self.state,
            EnrollmentState::Pending | EnrollmentState::Issued
        ) && now_unix_s >= self.expires_at_unix_s
        {
            self.state = EnrollmentState::Expired;
            true
        } else {
            false
        }
    }

    fn ensure_not_expired(&self, now_unix_s: i64) -> Result<(), EnrollmentError> {
        if now_unix_s >= self.expires_at_unix_s {
            Err(EnrollmentError::Expired)
        } else {
            Ok(())
        }
    }

    fn require_state(
        &self,
        expected: EnrollmentState,
        action: &'static str,
    ) -> Result<(), EnrollmentError> {
        if self.state == expected {
            Ok(())
        } else {
            Err(EnrollmentError::InvalidTransition {
                from: self.state,
                action,
            })
        }
    }
}

pub fn new_activation_secret() -> String {
    let mut bytes = [0_u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    hex(&bytes)
}

pub fn secret_hash(secret: &str) -> String {
    hex(&Sha256::digest(secret.as_bytes()))
}

pub async fn store_pending_request(
    client: &mut Client,
    record: &JoinRequestRecord,
) -> Result<(), EnrollmentError> {
    let key = request_key(&record.cluster_id, &record.request_id);
    let value = serde_json::to_vec(record)
        .map_err(|error| EnrollmentError::InvalidInput(error.to_string()))?;
    let txn = Txn::new()
        .when([Compare::version(key.as_str(), CompareOp::Equal, 0)])
        .and_then([TxnOp::put(key, value, None)]);
    if !client.txn(txn).await.map_err(etcd_error)?.succeeded() {
        return Err(EnrollmentError::InvalidInput(
            "enrollment request already exists".to_owned(),
        ));
    }
    Ok(())
}

pub async fn load_request(
    client: &mut Client,
    cluster_id: &str,
    request_id: &str,
) -> Result<Option<StoredJoinRequest>, EnrollmentError> {
    let response = client
        .get(request_key(cluster_id, request_id), None)
        .await
        .map_err(etcd_error)?;
    response
        .kvs()
        .first()
        .map(|value| {
            let record = serde_json::from_slice(value.value())
                .map_err(|error| EnrollmentError::InvalidInput(error.to_string()))?;
            Ok(StoredJoinRequest {
                record,
                revision: value.mod_revision(),
            })
        })
        .transpose()
}

pub async fn list_requests(
    client: &mut Client,
    cluster_id: &str,
) -> Result<Vec<StoredJoinRequest>, EnrollmentError> {
    let prefix = format!("/rcaster/{cluster_id}/pki/join-requests/");
    let response = client
        .get(prefix, Some(GetOptions::new().with_prefix()))
        .await
        .map_err(etcd_error)?;
    response
        .kvs()
        .iter()
        .map(|value| {
            let record = serde_json::from_slice(value.value())
                .map_err(|error| EnrollmentError::InvalidInput(error.to_string()))?;
            Ok(StoredJoinRequest {
                record,
                revision: value.mod_revision(),
            })
        })
        .collect()
}

pub async fn replace_request(
    client: &mut Client,
    stored: &StoredJoinRequest,
) -> Result<StoredJoinRequest, EnrollmentError> {
    let key = request_key(&stored.record.cluster_id, &stored.record.request_id);
    let value = serde_json::to_vec(&stored.record)
        .map_err(|error| EnrollmentError::InvalidInput(error.to_string()))?;
    let txn = Txn::new()
        .when([Compare::mod_revision(
            key.as_str(),
            CompareOp::Equal,
            stored.revision,
        )])
        .and_then([TxnOp::put(key, value, None)]);
    let response = client.txn(txn).await.map_err(etcd_error)?;
    if !response.succeeded() {
        return Err(EnrollmentError::InvalidInput(
            "enrollment request changed concurrently".to_owned(),
        ));
    }
    let revision = response
        .header()
        .ok_or_else(|| EnrollmentError::InvalidInput("missing etcd header".to_owned()))?
        .revision();
    Ok(StoredJoinRequest {
        record: stored.record.clone(),
        revision,
    })
}

pub fn request_key(cluster_id: &str, request_id: &str) -> String {
    format!("/rcaster/{cluster_id}/pki/join-requests/{request_id}")
}

fn etcd_error(error: etcd_client::Error) -> EnrollmentError {
    EnrollmentError::Store(format!("etcd error: {error}"))
}

fn random_hex(bytes: usize) -> String {
    let mut value = vec![0_u8; bytes];
    rand::rng().fill_bytes(&mut value);
    hex(&value)
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(DIGITS[(byte >> 4) as usize] as char);
        output.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    output
}
