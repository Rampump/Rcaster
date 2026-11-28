use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use etcd_client::{Client, Compare, CompareOp, PutOptions, Txn, TxnOp};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::oneshot,
    task::JoinHandle,
    time::{sleep, timeout},
};

use crate::{
    pki::{CaMaterial, NodeRequestSpec, issue_node_certificate},
    pki_enrollment::{EnrollmentState, list_requests, replace_request},
};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ActiveIssuer {
    pub caster_id: String,
    pub node_certificate_fingerprint: String,
    pub ca_generation: u32,
    pub lease_id: i64,
    pub elected_at_unix_ms: i64,
}

#[derive(Debug)]
pub enum IssuerElectionError {
    Etcd(etcd_client::Error),
    InvalidInput(String),
    Json(serde_json::Error),
}

impl fmt::Display for IssuerElectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Etcd(error) => write!(formatter, "etcd issuer election failed: {error}"),
            Self::InvalidInput(message) => write!(formatter, "invalid issuer election: {message}"),
            Self::Json(error) => write!(formatter, "issuer election JSON failed: {error}"),
        }
    }
}

impl std::error::Error for IssuerElectionError {}

impl From<etcd_client::Error> for IssuerElectionError {
    fn from(error: etcd_client::Error) -> Self {
        Self::Etcd(error)
    }
}

impl From<serde_json::Error> for IssuerElectionError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

pub struct IssuerLease {
    client: Client,
    key: String,
    lease_id: Arc<AtomicI64>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl IssuerLease {
    pub async fn try_acquire(
        mut client: Client,
        cluster_id: &str,
        caster_id: &str,
        certificate_fingerprint: &str,
        ca_generation: u32,
        ttl_s: i64,
    ) -> Result<Option<Self>, IssuerElectionError> {
        if cluster_id.is_empty()
            || caster_id.is_empty()
            || certificate_fingerprint.is_empty()
            || ca_generation == 0
            || ttl_s <= 0
        {
            return Err(IssuerElectionError::InvalidInput(
                "cluster, caster, certificate, generation and TTL are required".to_owned(),
            ));
        }
        let key = issuer_key(cluster_id);
        let lease = client.lease_grant(ttl_s, None).await?;
        let lease_id = lease.id();
        let record = ActiveIssuer {
            caster_id: caster_id.to_owned(),
            node_certificate_fingerprint: certificate_fingerprint.to_owned(),
            ca_generation,
            lease_id,
            elected_at_unix_ms: unix_timestamp_ms(),
        };
        let value = serde_json::to_vec(&record)?;
        let txn = Txn::new()
            .when([Compare::version(key.as_str(), CompareOp::Equal, 0)])
            .and_then([TxnOp::put(
                key.as_str(),
                value,
                Some(PutOptions::new().with_lease(lease_id)),
            )]);
        let response = client.txn(txn).await?;
        if !response.succeeded() {
            let _ = client.lease_revoke(lease_id).await;
            return Ok(None);
        }
        let lease_id = Arc::new(AtomicI64::new(lease_id));
        let (stop, mut stopped) = oneshot::channel();
        let keepalive_client = client.clone();
        let keepalive_lease = Arc::clone(&lease_id);
        let interval = Duration::from_secs((ttl_s / 3).max(1) as u64);
        let request_timeout = Duration::from_secs((ttl_s / 6).max(1) as u64);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stopped => return,
                    _ = sleep(interval) => {}
                }
                let current = keepalive_lease.load(Ordering::Acquire);
                let check = async {
                    let (mut keeper, mut stream) = keepalive_client
                        .clone()
                        .lease_keep_alive(current)
                        .await
                        .ok()?;
                    keeper.keep_alive().await.ok()?;
                    stream.message().await.ok()?
                };
                let alive = timeout(request_timeout, check)
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|response| response.ttl() > 0);
                if !alive {
                    keepalive_lease.store(0, Ordering::Release);
                    return;
                }
            }
        });
        Ok(Some(Self {
            client,
            key,
            lease_id,
            stop: Some(stop),
            task: Some(task),
        }))
    }

    pub fn lease_id(&self) -> i64 {
        self.lease_id.load(Ordering::Acquire)
    }

    pub async fn is_active(&self) -> Result<bool, IssuerElectionError> {
        let lease_id = self.lease_id();
        if lease_id <= 0 {
            return Ok(false);
        }
        let mut client = self.client.clone();
        let response = client.get(self.key.clone(), None).await?;
        let Some(value) = response.kvs().first() else {
            return Ok(false);
        };
        let record: ActiveIssuer = serde_json::from_slice(value.value())?;
        Ok(record.lease_id == lease_id)
    }

    pub async fn read_active(
        client: &mut Client,
        cluster_id: &str,
    ) -> Result<Option<ActiveIssuer>, IssuerElectionError> {
        let response = client.get(issuer_key(cluster_id), None).await?;
        response
            .kvs()
            .first()
            .map(|value| serde_json::from_slice(value.value()).map_err(Into::into))
            .transpose()
    }

    pub async fn release(mut self) -> Result<(), IssuerElectionError> {
        self.stop_keepalive();
        let lease_id = self.lease_id.swap(0, Ordering::AcqRel);
        if lease_id > 0 {
            let _ = self.client.lease_revoke(lease_id).await;
        }
        Ok(())
    }

    fn stop_keepalive(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl Drop for IssuerLease {
    fn drop(&mut self) {
        self.stop_keepalive();
    }
}

pub fn issuer_key(cluster_id: &str) -> String {
    format!("/rcaster/{cluster_id}/pki/issuer/active")
}

pub async fn issue_approved_requests(
    client: &mut Client,
    cluster_id: &str,
    issuing: &CaMaterial,
) -> Result<usize, IssuerElectionError> {
    let mut issued = 0;
    for mut stored in list_requests(client, cluster_id)
        .await
        .map_err(|error| IssuerElectionError::InvalidInput(error.to_string()))?
    {
        if stored.record.state != EnrollmentState::Approved {
            continue;
        }
        let spec = NodeRequestSpec {
            cluster_id: stored.record.cluster_id.clone(),
            caster_id: stored.record.caster_id.clone(),
            role: stored.record.role,
            hostnames: stored.record.hostnames.clone(),
            ips: stored.record.ips.clone(),
        };
        let certificate = issue_node_certificate(&stored.record.csr_pem, issuing, &spec)
            .map_err(|error| IssuerElectionError::InvalidInput(error.to_string()))?;
        let serial_number = certificate.serial_number.clone();
        let certificate_fingerprint = certificate.certificate_fingerprint.clone();
        stored
            .record
            .mark_issued(
                certificate.certificate_pem,
                certificate.chain_pem,
                certificate.certificate_fingerprint,
                certificate.serial_number,
            )
            .map_err(|error| IssuerElectionError::InvalidInput(error.to_string()))?;
        if replace_request(client, &stored).await.is_ok() {
            // 登记节点当前在用的 serial：吊销按此取号，否则续期后吊销会打到旧 serial。
            if let Err(error) = crate::pki_revocation::record_node_certificate(
                client,
                cluster_id,
                &stored.record.caster_id,
                &serial_number,
                &certificate_fingerprint,
                unix_timestamp_ms() / 1000,
            )
            .await
            {
                eprintln!(
                    "rcaster: failed to record current certificate for {}: {error}",
                    stored.record.caster_id
                );
            }
            issued += 1;
        }
    }
    Ok(issued)
}

fn unix_timestamp_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}
