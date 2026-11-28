use std::fmt;

use etcd_client::{Client, Compare, CompareOp, DeleteOptions, GetOptions, PutOptions, Txn, TxnOp};
use rand::Rng;
use serde::{Deserialize, Serialize};

use crate::account_directory::{mountpoint_key, user_key};
use crate::config::{ConfigError, ConfigSnapshot, load_config_snapshot};
use crate::source_claim::{
    ClaimError, ClaimedSource, SourceClaimRequest, claim_source_with_guards,
};

#[derive(Debug)]
pub enum AdmissionError {
    UserLockBusy,
    IpLockBusy,
    UserQuotaExceeded,
    IpQuotaExceeded,
    ConfigStale,
    AdmissionConflict,
    CoordinatorUnavailable,
    Unauthenticated,
    PermissionDenied,
    RateLimited,
    StaleLock,
    InvalidIdentifier(&'static str),
    CorruptState,
    SessionIdentityMismatch,
    MissingClientIp,
    Source(ClaimError),
    Config(ConfigError),
    Etcd(etcd_client::Error),
    Json(serde_json::Error),
}

impl fmt::Display for AdmissionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UserLockBusy => formatter.write_str("user admission lock is busy"),
            Self::IpLockBusy => formatter.write_str("IP admission lock is busy"),
            Self::UserQuotaExceeded => formatter.write_str("user session quota exceeded"),
            Self::IpQuotaExceeded => formatter.write_str("IP session quota exceeded"),
            Self::ConfigStale => formatter.write_str("caster config snapshot is stale"),
            Self::AdmissionConflict => formatter.write_str("admission record changed concurrently"),
            Self::CoordinatorUnavailable => {
                formatter.write_str("admission coordinator is unavailable")
            }
            Self::Unauthenticated => formatter.write_str("service authentication failed"),
            Self::PermissionDenied => formatter.write_str("service permission denied"),
            Self::RateLimited => formatter.write_str("admission service rate limit exceeded"),
            Self::StaleLock => formatter.write_str("admission lock is stale"),
            Self::InvalidIdentifier(name) => write!(formatter, "invalid {name}"),
            Self::CorruptState => formatter.write_str("corrupt admission state"),
            Self::SessionIdentityMismatch => formatter.write_str("session identity mismatch"),
            Self::MissingClientIp => formatter.write_str("client session has no IP"),
            Self::Source(error) => write!(formatter, "source admission failed: {error}"),
            Self::Config(error) => write!(formatter, "config error: {error}"),
            Self::Etcd(error) => write!(formatter, "etcd error: {error}"),
            Self::Json(error) => write!(formatter, "json error: {error}"),
        }
    }
}

impl std::error::Error for AdmissionError {}

impl From<etcd_client::Error> for AdmissionError {
    fn from(error: etcd_client::Error) -> Self {
        Self::Etcd(error)
    }
}

impl From<ConfigError> for AdmissionError {
    fn from(error: ConfigError) -> Self {
        Self::Config(error)
    }
}

impl From<serde_json::Error> for AdmissionError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

#[derive(Debug)]
struct ResourceLock {
    key: String,
    token: String,
    lease_id: i64,
    revision: i64,
}

impl ResourceLock {
    fn compares(&self) -> [Compare; 3] {
        [
            Compare::mod_revision(self.key.clone(), CompareOp::Equal, self.revision),
            Compare::value(self.key.clone(), CompareOp::Equal, self.token.clone()),
            Compare::lease(self.key.clone(), CompareOp::Equal, self.lease_id),
        ]
    }
}

#[derive(Debug)]
pub struct UserLock {
    lock: ResourceLock,
    user_id: String,
}

#[derive(Debug)]
struct IpLock {
    lock: ResourceLock,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionType {
    Client,
    Source,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct SessionRecord {
    pub schema_version: u8,
    pub session_id: String,
    pub session_type: SessionType,
    pub user_id: String,
    pub mountpoint: String,
    pub caster_id: String,
    pub runtime_epoch: String,
    pub client_ip: Option<String>,
    #[serde(default)]
    pub ntrip_version: Option<String>,
    #[serde(default)]
    pub software: Option<String>,
    pub started_at: String,
    #[serde(default)]
    pub user_auth_version: u64,
    #[serde(default)]
    pub user_mod_revision: u64,
    #[serde(default)]
    pub mountpoint_mod_revision: u64,
}

impl SessionRecord {
    #[allow(clippy::too_many_arguments)]
    pub fn client(
        session_id: impl Into<String>,
        user_id: impl Into<String>,
        mountpoint: impl Into<String>,
        caster_id: impl Into<String>,
        runtime_epoch: impl Into<String>,
        client_ip: impl Into<String>,
        started_at: impl Into<String>,
    ) -> Self {
        Self {
            schema_version: 1,
            session_id: session_id.into(),
            session_type: SessionType::Client,
            user_id: user_id.into(),
            mountpoint: mountpoint.into(),
            caster_id: caster_id.into(),
            runtime_epoch: runtime_epoch.into(),
            client_ip: Some(client_ip.into()),
            ntrip_version: None,
            software: None,
            started_at: started_at.into(),
            user_auth_version: 0,
            user_mod_revision: 0,
            mountpoint_mod_revision: 0,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn source(
        session_id: impl Into<String>,
        user_id: impl Into<String>,
        mountpoint: impl Into<String>,
        caster_id: impl Into<String>,
        runtime_epoch: impl Into<String>,
        started_at: impl Into<String>,
    ) -> Self {
        Self {
            schema_version: 1,
            session_id: session_id.into(),
            session_type: SessionType::Source,
            user_id: user_id.into(),
            mountpoint: mountpoint.into(),
            caster_id: caster_id.into(),
            runtime_epoch: runtime_epoch.into(),
            client_ip: None,
            ntrip_version: None,
            software: None,
            started_at: started_at.into(),
            user_auth_version: 0,
            user_mod_revision: 0,
            mountpoint_mod_revision: 0,
        }
    }

    pub fn with_protocol(mut self, ntrip_version: String, software: Option<String>) -> Self {
        self.ntrip_version = Some(ntrip_version);
        self.software = software;
        self
    }

    pub fn with_account_revisions(
        mut self,
        auth_version: u64,
        user_mod_revision: u64,
        mountpoint_mod_revision: u64,
    ) -> Self {
        self.user_auth_version = auth_version;
        self.user_mod_revision = user_mod_revision;
        self.mountpoint_mod_revision = mountpoint_mod_revision;
        self
    }
}

#[derive(Debug)]
pub struct ClientAdmissionRequest {
    pub(crate) session: SessionRecord,
    pub(crate) max_sessions: usize,
    pub(crate) ip_max_sessions: Option<usize>,
    pub(crate) config: ConfigSnapshot,
}

impl ClientAdmissionRequest {
    pub fn new(
        session: SessionRecord,
        max_sessions: usize,
        ip_max_sessions: Option<usize>,
        config: ConfigSnapshot,
    ) -> Self {
        Self {
            session,
            max_sessions,
            ip_max_sessions,
            config,
        }
    }
}

#[derive(Debug)]
pub struct SourceAdmissionRequest {
    pub(crate) session: SessionRecord,
    pub(crate) max_sessions: usize,
    pub(crate) source_claim: SourceClaimRequest,
    pub(crate) config: ConfigSnapshot,
}

impl SourceAdmissionRequest {
    pub fn new(
        session: SessionRecord,
        max_sessions: usize,
        source_claim: SourceClaimRequest,
        config: ConfigSnapshot,
    ) -> Self {
        Self {
            session,
            max_sessions,
            source_claim,
            config,
        }
    }
}

#[derive(Debug)]
pub struct ClientPermit {
    pub session: SessionRecord,
}

#[derive(Debug)]
pub struct SourcePermit {
    pub session: SessionRecord,
    pub claimed_source: ClaimedSource,
}

pub async fn try_acquire_user_lock(
    client: &mut Client,
    lease_id: i64,
    cluster_id: &str,
    user_id: &str,
) -> Result<UserLock, AdmissionError> {
    validate_key_segment(cluster_id, "cluster ID")?;
    validate_key_segment(user_id, "user ID")?;
    let key = format!("/rcaster/{cluster_id}/locks/users/{user_id}");
    let lock = try_acquire_lock(client, lease_id, key).await?;
    Ok(UserLock {
        lock,
        user_id: user_id.to_owned(),
    })
}

async fn try_acquire_ip_lock(
    client: &mut Client,
    lease_id: i64,
    cluster_id: &str,
    client_ip: &str,
) -> Result<IpLock, AdmissionError> {
    validate_key_segment(cluster_id, "cluster ID")?;
    validate_key_segment(client_ip, "client IP")?;
    let key = format!("/rcaster/{cluster_id}/locks/ips/{client_ip}");
    let lock = try_acquire_lock(client, lease_id, key).await?;
    Ok(IpLock { lock })
}

async fn try_acquire_lock(
    client: &mut Client,
    lease_id: i64,
    key: String,
) -> Result<ResourceLock, AdmissionError> {
    let token = owner_token();
    let transaction = Txn::new()
        .when([Compare::create_revision(key.clone(), CompareOp::Equal, 0)])
        .and_then([TxnOp::put(
            key.clone(),
            token.clone(),
            Some(PutOptions::new().with_lease(lease_id)),
        )]);
    let response = client.txn(transaction).await?;

    if !response.succeeded() {
        return Err(if key.contains("/locks/ips/") {
            AdmissionError::IpLockBusy
        } else {
            AdmissionError::UserLockBusy
        });
    }

    Ok(ResourceLock {
        key,
        token,
        lease_id,
        revision: response
            .header()
            .ok_or(AdmissionError::CorruptState)?
            .revision(),
    })
}

pub async fn release_user_lock(client: &mut Client, lock: &UserLock) -> Result<(), AdmissionError> {
    release_lock(client, &lock.lock).await
}

async fn release_lock(client: &mut Client, lock: &ResourceLock) -> Result<(), AdmissionError> {
    let transaction = Txn::new()
        .when(lock.compares())
        .and_then([TxnOp::delete(lock.key.clone(), Some(DeleteOptions::new()))]);

    if client.txn(transaction).await?.succeeded() {
        Ok(())
    } else {
        Err(AdmissionError::StaleLock)
    }
}

pub async fn read_user_session_count(
    client: &mut Client,
    cluster_id: &str,
    user_id: &str,
) -> Result<usize, AdmissionError> {
    validate_key_segment(cluster_id, "cluster ID")?;
    validate_key_segment(user_id, "user ID")?;
    let prefix = format!("/rcaster/{cluster_id}/online/users/{user_id}/sessions/");
    Ok(client
        .get(
            prefix,
            Some(GetOptions::new().with_prefix().with_count_only()),
        )
        .await?
        .count() as usize)
}

pub async fn read_ip_session_count(
    client: &mut Client,
    cluster_id: &str,
    client_ip: &str,
) -> Result<usize, AdmissionError> {
    validate_key_segment(cluster_id, "cluster ID")?;
    validate_key_segment(client_ip, "client IP")?;
    let prefix = format!("/rcaster/{cluster_id}/online/ips/{client_ip}/client-sessions/");
    Ok(client
        .get(
            prefix,
            Some(GetOptions::new().with_prefix().with_count_only()),
        )
        .await?
        .count() as usize)
}

pub async fn admit_client(
    client: &mut Client,
    lease_id: i64,
    cluster_id: &str,
    user_lock: UserLock,
    request: ClientAdmissionRequest,
) -> Result<ClientPermit, AdmissionError> {
    if let Err(error) = validate_key_segment(cluster_id, "cluster ID") {
        let _ = release_user_lock(client, &user_lock).await;
        return Err(error);
    }
    if let Err(error) = validate_session(&request.session) {
        let _ = release_user_lock(client, &user_lock).await;
        return Err(error);
    }
    if request.session.user_id != user_lock.user_id {
        let _ = release_user_lock(client, &user_lock).await;
        return Err(AdmissionError::SessionIdentityMismatch);
    }
    if request.ip_max_sessions.is_some() && request.session.client_ip.is_none() {
        let _ = release_user_lock(client, &user_lock).await;
        return Err(AdmissionError::MissingClientIp);
    }

    let current_sessions =
        match read_user_session_count(client, cluster_id, &user_lock.user_id).await {
            Ok(count) => count,
            Err(error) => {
                let _ = release_user_lock(client, &user_lock).await;
                return Err(error);
            }
        };
    if current_sessions >= request.max_sessions {
        let _ = release_user_lock(client, &user_lock).await;
        return Err(AdmissionError::UserQuotaExceeded);
    }

    let session_key = user_session_key(cluster_id, &request.session);
    let session_value = match serde_json::to_vec(&request.session) {
        Ok(value) => value,
        Err(error) => {
            let _ = release_user_lock(client, &user_lock).await;
            return Err(error.into());
        }
    };
    let mut compares = user_lock.lock.compares().to_vec();
    compares.push(config_compare(cluster_id, &request.config));
    match account_compares(cluster_id, &request.session) {
        Ok(compares_to_add) => compares.extend(compares_to_add),
        Err(error) => {
            let _ = release_user_lock(client, &user_lock).await;
            return Err(error);
        }
    }
    let mut operations = Vec::new();
    if let Some(client_ip) = request.session.client_ip.as_deref() {
        operations.push(TxnOp::put(
            ip_session_key(cluster_id, client_ip, &request.session.session_id),
            session_value.clone(),
            Some(PutOptions::new().with_lease(lease_id)),
        ));
    }
    operations.push(TxnOp::put(
        mountpoint_session_key(cluster_id, &request.session),
        session_value.clone(),
        Some(PutOptions::new().with_lease(lease_id)),
    ));

    if let Some(ip_max_sessions) = request.ip_max_sessions {
        let client_ip = request
            .session
            .client_ip
            .as_deref()
            .expect("validated above");
        let ip_lock =
            match try_acquire_ip_lock(client, user_lock.lock.lease_id, cluster_id, client_ip).await
            {
                Ok(lock) => lock,
                Err(error) => {
                    let _ = release_user_lock(client, &user_lock).await;
                    return Err(error);
                }
            };
        let current_ips = match read_ip_session_count(client, cluster_id, client_ip).await {
            Ok(count) => count,
            Err(error) => {
                let _ = release_lock(client, &ip_lock.lock).await;
                let _ = release_user_lock(client, &user_lock).await;
                return Err(error);
            }
        };
        if current_ips >= ip_max_sessions {
            let _ = release_lock(client, &ip_lock.lock).await;
            let _ = release_user_lock(client, &user_lock).await;
            return Err(AdmissionError::IpQuotaExceeded);
        }

        compares.extend(ip_lock.lock.compares());
        let write = write_client_sessions(
            client,
            cluster_id,
            lease_id,
            session_key,
            session_value,
            compares,
            operations,
            &request.config,
        )
        .await;
        let _ = release_lock(client, &ip_lock.lock).await;
        let _ = release_user_lock(client, &user_lock).await;
        write?;
    } else {
        let write = write_client_sessions(
            client,
            cluster_id,
            lease_id,
            session_key,
            session_value,
            compares,
            operations,
            &request.config,
        )
        .await;
        let _ = release_user_lock(client, &user_lock).await;
        write?;
    }

    Ok(ClientPermit {
        session: request.session,
    })
}

#[allow(clippy::too_many_arguments)]
async fn write_client_sessions(
    client: &mut Client,
    cluster_id: &str,
    lease_id: i64,
    session_key: String,
    session_value: Vec<u8>,
    compares: Vec<Compare>,
    mut operations: Vec<TxnOp>,
    config: &ConfigSnapshot,
) -> Result<(), AdmissionError> {
    operations.insert(
        0,
        TxnOp::put(
            session_key,
            session_value,
            Some(PutOptions::new().with_lease(lease_id)),
        ),
    );
    let transaction = Txn::new().when(compares).and_then(operations);

    if client.txn(transaction).await?.succeeded() {
        Ok(())
    } else if load_config_snapshot(client, cluster_id).await?.revision != config.revision {
        Err(AdmissionError::ConfigStale)
    } else {
        Err(AdmissionError::StaleLock)
    }
}

pub async fn admit_source(
    client: &mut Client,
    lease_id: i64,
    cluster_id: &str,
    user_lock: UserLock,
    request: SourceAdmissionRequest,
) -> Result<SourcePermit, AdmissionError> {
    if let Err(error) = validate_key_segment(cluster_id, "cluster ID") {
        let _ = release_user_lock(client, &user_lock).await;
        return Err(error);
    }
    if let Err(error) = validate_session(&request.session) {
        let _ = release_user_lock(client, &user_lock).await;
        return Err(error);
    }
    if request.session.user_id != user_lock.user_id
        || request.session.mountpoint != request.source_claim.mountpoint()
        || request.session.user_id != request.source_claim.effective_user_id()
    {
        let _ = release_user_lock(client, &user_lock).await;
        return Err(AdmissionError::SessionIdentityMismatch);
    }

    let current_sessions =
        match read_user_session_count(client, cluster_id, &user_lock.user_id).await {
            Ok(count) => count,
            Err(error) => {
                let _ = release_user_lock(client, &user_lock).await;
                return Err(error);
            }
        };
    if current_sessions >= request.max_sessions {
        let _ = release_user_lock(client, &user_lock).await;
        return Err(AdmissionError::UserQuotaExceeded);
    }

    let session_key = user_session_key(cluster_id, &request.session);
    let session_value = match serde_json::to_vec(&request.session) {
        Ok(value) => value,
        Err(error) => {
            let _ = release_user_lock(client, &user_lock).await;
            return Err(error.into());
        }
    };
    let mut session_operations = vec![TxnOp::put(
        session_key,
        session_value.clone(),
        Some(PutOptions::new().with_lease(lease_id)),
    )];
    if let Some(client_ip) = request.session.client_ip.as_deref() {
        session_operations.push(TxnOp::put(
            source_ip_session_key(cluster_id, client_ip, &request.session.session_id),
            session_value.clone(),
            Some(PutOptions::new().with_lease(lease_id)),
        ));
    }
    session_operations.push(TxnOp::put(
        mountpoint_session_key(cluster_id, &request.session),
        session_value,
        Some(PutOptions::new().with_lease(lease_id)),
    ));
    let mut compares = user_lock.lock.compares().to_vec();
    compares.push(config_compare(cluster_id, &request.config));
    match account_compares(cluster_id, &request.session) {
        Ok(compares_to_add) => compares.extend(compares_to_add),
        Err(error) => {
            let _ = release_user_lock(client, &user_lock).await;
            return Err(error);
        }
    }
    let claim = claim_source_with_guards(
        client,
        lease_id,
        cluster_id,
        request.source_claim,
        compares,
        session_operations,
    )
    .await;
    let _ = release_user_lock(client, &user_lock).await;

    match claim {
        Ok(claimed_source) => Ok(SourcePermit {
            session: request.session,
            claimed_source,
        }),
        Err(ClaimError::GuardFailed) => {
            if load_config_snapshot(client, cluster_id).await?.revision != request.config.revision {
                Err(AdmissionError::ConfigStale)
            } else {
                Err(AdmissionError::StaleLock)
            }
        }
        Err(error) => Err(AdmissionError::Source(error)),
    }
}

pub async fn release_session(
    client: &mut Client,
    cluster_id: &str,
    session: &SessionRecord,
) -> Result<(), AdmissionError> {
    validate_key_segment(cluster_id, "cluster ID")?;
    validate_session(session)?;
    let mut operations = vec![TxnOp::delete(
        user_session_key(cluster_id, session),
        Some(DeleteOptions::new()),
    )];
    if let Some(client_ip) = &session.client_ip {
        operations.push(TxnOp::delete(
            match session.session_type {
                SessionType::Client => ip_session_key(cluster_id, client_ip, &session.session_id),
                SessionType::Source => {
                    source_ip_session_key(cluster_id, client_ip, &session.session_id)
                }
            },
            Some(DeleteOptions::new()),
        ));
    }
    operations.push(TxnOp::delete(
        mountpoint_session_key(cluster_id, session),
        Some(DeleteOptions::new()),
    ));
    client
        .txn(Txn::new().and_then(operations))
        .await
        .map_err(AdmissionError::Etcd)?;
    Ok(())
}

pub(crate) fn account_compares(
    cluster_id: &str,
    session: &SessionRecord,
) -> Result<Vec<Compare>, AdmissionError> {
    let mut compares = Vec::with_capacity(2);
    if session.user_mod_revision > 0 {
        compares.push(Compare::mod_revision(
            user_key(cluster_id, &session.user_id)
                .map_err(|_| AdmissionError::InvalidIdentifier("user ID"))?,
            CompareOp::Equal,
            session.user_mod_revision as i64,
        ));
    }
    if session.mountpoint_mod_revision > 0 {
        compares.push(Compare::mod_revision(
            mountpoint_key(cluster_id, &session.mountpoint)
                .map_err(|_| AdmissionError::InvalidIdentifier("mountpoint"))?,
            CompareOp::Equal,
            session.mountpoint_mod_revision as i64,
        ));
    }
    Ok(compares)
}

pub(crate) fn validate_session(session: &SessionRecord) -> Result<(), AdmissionError> {
    validate_key_segment(&session.session_id, "session ID")?;
    validate_key_segment(&session.user_id, "user ID")?;
    validate_key_segment(&session.mountpoint, "mountpoint")?;
    validate_key_segment(&session.caster_id, "caster ID")?;
    validate_key_segment(&session.runtime_epoch, "runtime epoch")?;
    if let Some(client_ip) = &session.client_ip {
        validate_key_segment(client_ip, "client IP")?;
    }
    Ok(())
}

pub(crate) fn user_session_key(cluster_id: &str, session: &SessionRecord) -> String {
    format!(
        "/rcaster/{cluster_id}/online/users/{}/sessions/{}",
        session.user_id, session.session_id
    )
}

pub(crate) fn ip_session_key(cluster_id: &str, client_ip: &str, session_id: &str) -> String {
    format!("/rcaster/{cluster_id}/online/ips/{client_ip}/client-sessions/{session_id}")
}

pub(crate) fn source_ip_session_key(cluster_id: &str, client_ip: &str, session_id: &str) -> String {
    format!("/rcaster/{cluster_id}/online/ips/{client_ip}/source-sessions/{session_id}")
}

pub(crate) fn mountpoint_session_key(cluster_id: &str, session: &SessionRecord) -> String {
    format!(
        "/rcaster/{cluster_id}/online/mountpoints/{}/sessions/{}",
        session.mountpoint, session.session_id
    )
}

pub(crate) fn config_compare(cluster_id: &str, config: &ConfigSnapshot) -> Compare {
    Compare::mod_revision(
        format!("/rcaster/{cluster_id}/config/caster"),
        CompareOp::Equal,
        config.revision,
    )
}

pub(crate) fn validate_key_segment(value: &str, name: &'static str) -> Result<(), AdmissionError> {
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
    {
        return Err(AdmissionError::InvalidIdentifier(name));
    }
    Ok(())
}

fn owner_token() -> String {
    let mut bytes = [0_u8; 32];
    rand::rng().fill(&mut bytes);
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::{
        SessionRecord, ip_session_key, mountpoint_session_key, owner_token, source_ip_session_key,
        validate_key_segment,
    };

    #[test]
    fn rejects_identifiers_that_escape_an_etcd_key_segment() {
        assert!(validate_key_segment("u_01j", "user ID").is_ok());
        assert!(validate_key_segment("u/01j", "user ID").is_err());
        assert!(validate_key_segment("", "user ID").is_err());
    }

    #[test]
    fn lock_owner_tokens_are_256_bits_of_hex() {
        let first = owner_token();
        let second = owner_token();

        assert_eq!(first.len(), 64);
        assert!(first.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert_ne!(first, second);
    }

    #[test]
    fn sessions_have_user_ip_and_mountpoint_indexes() {
        let mut source = SessionRecord::source(
            "s_source",
            "ntrip1:C63",
            "C63",
            "caster-a",
            "epoch",
            "1760000000",
        );
        source.client_ip = Some("203.0.113.9".to_owned());
        source.ntrip_version = Some("1".to_owned());
        source.software = Some("2RTK Ntrip Server".to_owned());

        assert_eq!(
            source_ip_session_key("cluster", "203.0.113.9", &source.session_id),
            "/rcaster/cluster/online/ips/203.0.113.9/source-sessions/s_source"
        );
        assert_eq!(
            mountpoint_session_key("cluster", &source),
            "/rcaster/cluster/online/mountpoints/C63/sessions/s_source"
        );
        assert_eq!(
            ip_session_key("cluster", "203.0.113.10", "s_client"),
            "/rcaster/cluster/online/ips/203.0.113.10/client-sessions/s_client"
        );
    }
}
