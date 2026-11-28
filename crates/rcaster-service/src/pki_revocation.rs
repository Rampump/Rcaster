use std::{
    fmt, fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

use etcd_client::{Client, GetOptions};
use serde::{Deserialize, Serialize};

use crate::pki::{CaMaterial, RevokedCertificate, generate_crl};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct RevocationRecord {
    pub schema_version: u8,
    pub caster_id: String,
    pub serial_number: String,
    pub reason: String,
    pub revoked_at_unix: i64,
}

#[derive(Debug)]
pub enum RevocationError {
    Etcd(etcd_client::Error),
    Json(serde_json::Error),
    Io(io::Error),
    Invalid(String),
}

impl fmt::Display for RevocationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Etcd(error) => write!(formatter, "etcd revocation store failed: {error}"),
            Self::Json(error) => write!(formatter, "revocation JSON failed: {error}"),
            Self::Io(error) => write!(formatter, "revocation I/O failed: {error}"),
            Self::Invalid(message) => write!(formatter, "invalid revocation: {message}"),
        }
    }
}

impl std::error::Error for RevocationError {}

impl From<etcd_client::Error> for RevocationError {
    fn from(error: etcd_client::Error) -> Self {
        Self::Etcd(error)
    }
}

impl From<serde_json::Error> for RevocationError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

impl From<io::Error> for RevocationError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

pub async fn revoke_node(
    client: &mut Client,
    cluster_id: &str,
    caster_id: &str,
    serial_number: &str,
    reason: &str,
    revoked_at_unix: i64,
) -> Result<RevocationRecord, RevocationError> {
    if cluster_id.is_empty() || caster_id.is_empty() || serial_number.is_empty() {
        return Err(RevocationError::Invalid(
            "cluster, caster and serial number are required".to_owned(),
        ));
    }
    let record = RevocationRecord {
        schema_version: 1,
        caster_id: caster_id.to_owned(),
        serial_number: serial_number.to_ascii_lowercase().replace(':', ""),
        reason: if reason.trim().is_empty() {
            "unspecified".to_owned()
        } else {
            reason.trim().to_owned()
        },
        revoked_at_unix,
    };
    client
        .put(
            revocation_key(cluster_id, caster_id, &record.serial_number),
            serde_json::to_vec(&record)?,
            None,
        )
        .await?;
    Ok(record)
}

pub async fn list_revocations(
    client: &mut Client,
    cluster_id: &str,
) -> Result<Vec<RevocationRecord>, RevocationError> {
    let response = client
        .get(
            format!("/rcaster/{cluster_id}/pki/revocations/"),
            Some(GetOptions::new().with_prefix()),
        )
        .await?;
    response
        .kvs()
        .iter()
        .map(|value| serde_json::from_slice(value.value()).map_err(Into::into))
        .collect()
}

pub async fn publish_crl(
    client: &mut Client,
    cluster_id: &str,
    issuing: &CaMaterial,
    this_update_unix: i64,
    next_update_unix: i64,
) -> Result<String, RevocationError> {
    publish_crl_bundle(
        client,
        cluster_id,
        std::slice::from_ref(issuing),
        this_update_unix,
        next_update_unix,
    )
    .await
}

pub async fn publish_crl_bundle(
    client: &mut Client,
    cluster_id: &str,
    issuing: &[CaMaterial],
    this_update_unix: i64,
    next_update_unix: i64,
) -> Result<String, RevocationError> {
    if issuing.is_empty() {
        return Err(RevocationError::Invalid(
            "at least one issuing CA is required".to_owned(),
        ));
    }
    let revoked = list_revocations(client, cluster_id)
        .await?
        .into_iter()
        .map(|record| {
            Ok(RevokedCertificate {
                serial_number: parse_serial(&record.serial_number)?,
                revoked_at_unix: record.revoked_at_unix,
                reason: record.reason,
            })
        })
        .collect::<Result<Vec<_>, RevocationError>>()?;
    let mut pem = String::new();
    for issuing in issuing {
        let crl = generate_crl(issuing, &revoked, this_update_unix, next_update_unix)
            .map_err(|error| RevocationError::Invalid(error.to_string()))?;
        pem.push_str(crl.trim_end());
        pem.push('\n');
    }
    client
        .put(crl_key(cluster_id), pem.as_bytes(), None)
        .await?;
    Ok(pem)
}

pub async fn load_crl(
    client: &mut Client,
    cluster_id: &str,
) -> Result<Option<String>, RevocationError> {
    let response = client.get(crl_key(cluster_id), None).await?;
    response
        .kvs()
        .first()
        .map(|value| {
            String::from_utf8(value.value().to_vec())
                .map_err(|error| RevocationError::Invalid(error.to_string()))
        })
        .transpose()
}

pub fn sync_crl_files(pem: &str, paths: &[PathBuf]) -> io::Result<()> {
    for path in paths {
        write_atomic(path, pem.as_bytes())?;
    }
    Ok(())
}

/// 节点当前在用的证书材料登记。
///
/// 续期会把节点证书换成新 serial，因此吊销不能只依赖首次入群时留下的 join-request 记录，
/// 必须有一个「当前 material」登记表：审批签发与续期签发都写入这里，吊销从这里取当前 serial。
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct NodeCertificateRecord {
    pub schema_version: u8,
    pub caster_id: String,
    pub serial_number: String,
    pub certificate_fingerprint: String,
    pub updated_at_unix: i64,
}

pub fn node_record_key(cluster_id: &str, caster_id: &str) -> String {
    format!("/rcaster/{cluster_id}/pki/nodes/{caster_id}")
}

pub async fn record_node_certificate(
    client: &mut Client,
    cluster_id: &str,
    caster_id: &str,
    serial_number: &str,
    certificate_fingerprint: &str,
    updated_at_unix: i64,
) -> Result<NodeCertificateRecord, RevocationError> {
    if cluster_id.is_empty() || caster_id.is_empty() || serial_number.is_empty() {
        return Err(RevocationError::Invalid(
            "cluster, caster and serial number are required".to_owned(),
        ));
    }
    let record = NodeCertificateRecord {
        schema_version: 1,
        caster_id: caster_id.to_owned(),
        serial_number: serial_number.to_ascii_lowercase().replace(':', ""),
        certificate_fingerprint: certificate_fingerprint.to_owned(),
        updated_at_unix,
    };
    client
        .put(
            node_record_key(cluster_id, caster_id),
            serde_json::to_vec(&record)?,
            None,
        )
        .await?;
    Ok(record)
}

pub async fn load_node_certificate(
    client: &mut Client,
    cluster_id: &str,
    caster_id: &str,
) -> Result<Option<NodeCertificateRecord>, RevocationError> {
    let response = client
        .get(node_record_key(cluster_id, caster_id), None)
        .await?;
    response
        .kvs()
        .first()
        .map(|value| serde_json::from_slice(value.value()).map_err(Into::into))
        .transpose()
}

pub fn revocation_key(cluster_id: &str, caster_id: &str, serial_number: &str) -> String {
    // 以 serial 为末级键：同一节点多次吊销（续期后再次吊销）不会互相覆盖，
    // CRL 因此能包含该节点历史上所有被吊销的 serial。
    format!(
        "/rcaster/{cluster_id}/pki/revocations/{caster_id}/{}",
        serial_number.trim().to_ascii_lowercase().replace(':', "")
    )
}

pub fn crl_key(cluster_id: &str) -> String {
    format!("/rcaster/{cluster_id}/pki/crl")
}

fn parse_serial(value: &str) -> Result<Vec<u8>, RevocationError> {
    let compact = value.trim().replace(':', "");
    if compact.is_empty() || !compact.len().is_multiple_of(2) {
        return Err(RevocationError::Invalid(
            "serial number must contain complete hexadecimal bytes".to_owned(),
        ));
    }
    (0..compact.len())
        .step_by(2)
        .map(|index| {
            u8::from_str_radix(&compact[index..index + 2], 16).map_err(|error| {
                RevocationError::Invalid(format!("invalid serial number: {error}"))
            })
        })
        .collect()
}

fn write_atomic(path: &Path, contents: &[u8]) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension(format!(
        "tmp-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    file.write_all(contents)?;
    file.sync_all()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&temporary, fs::Permissions::from_mode(0o644))?;
    }
    fs::rename(&temporary, path)?;
    Ok(())
}
