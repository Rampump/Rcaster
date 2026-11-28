use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use etcd_client::{Client, Compare, CompareOp, DeleteOptions, PutOptions, Txn, TxnOp};
use rand::Rng;
use tokio::{
    sync::{Notify, mpsc, oneshot},
    task::JoinSet,
    time::{Instant, sleep, sleep_until},
};

use crate::{
    admission::{
        AdmissionError, ClientAdmissionRequest, ClientPermit, SourceAdmissionRequest, SourcePermit,
        account_compares, config_compare, ip_session_key, read_ip_session_count,
        read_user_session_count, user_session_key, validate_key_segment, validate_session,
    },
    config::{ConfigSnapshot, load_config_snapshot},
    source_claim::{ClaimError, PreparedSourceClaim, prepare_source_claim},
};

#[derive(Clone, Debug)]
pub struct CoordinatorOptions {
    pub batch_size: usize,
    pub batch_window: Duration,
    pub owner_lease_ttl_s: i64,
    pub keep_alive: bool,
    /// When true, [`AdmissionCoordinator::start`] fails if the owner lease is
    /// already held instead of waiting on standby.
    ///
    /// Defaults to `true`: a node that is told to be *the* coordinator should
    /// fail loudly when another one already serves, rather than silently idling
    /// in standby where every admission call fails. Replicas that intentionally
    /// share the role (several `rcaster coordinator` processes behind
    /// `coordinator_endpoints`) set this to `false`.
    pub require_owner: bool,
}

impl Default for CoordinatorOptions {
    fn default() -> Self {
        Self {
            batch_size: 16,
            batch_window: Duration::from_millis(5),
            owner_lease_ttl_s: 15,
            keep_alive: true,
            require_owner: true,
        }
    }
}

/// How long a standby waits before retrying the etcd owner campaign.
const COORDINATOR_RETRY_MIN: Duration = Duration::from_secs(1);
/// Upper bound for the standby campaign backoff.
const COORDINATOR_RETRY_MAX: Duration = Duration::from_secs(5);
/// Random spread added to the campaign backoff so replicas do not sync up.
const COORDINATOR_RETRY_JITTER_MS: u64 = 250;
/// How often a serving owner re-checks whether it still holds the lease.
const OWNER_LIVENESS_POLL: Duration = Duration::from_millis(200);

#[derive(Debug)]
pub struct AdmissionCoordinator {
    sender: mpsc::Sender<PendingAdmission>,
    alive: Arc<AtomicBool>,
    done: oneshot::Receiver<()>,
    stopping: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
}

enum PendingAdmission {
    Client {
        lease_id: i64,
        request: ClientAdmissionRequest,
        response: oneshot::Sender<Result<ClientPermit, AdmissionError>>,
    },
    Source {
        lease_id: i64,
        request: SourceAdmissionRequest,
        response: oneshot::Sender<Result<SourcePermit, AdmissionError>>,
    },
}

#[derive(Clone, Debug)]
struct OwnerIdentity {
    key: String,
    token: String,
    lease_id: i64,
    revision: i64,
}

impl OwnerIdentity {
    fn compares(&self) -> [Compare; 3] {
        [
            Compare::mod_revision(self.key.clone(), CompareOp::Equal, self.revision),
            Compare::value(self.key.clone(), CompareOp::Equal, self.token.clone()),
            Compare::lease(self.key.clone(), CompareOp::Equal, self.lease_id),
        ]
    }
}

impl AdmissionCoordinator {
    pub async fn start(
        client: Client,
        cluster_id: impl Into<String>,
        options: CoordinatorOptions,
    ) -> Result<Self, AdmissionError> {
        if options.batch_size == 0
            || options.batch_window.is_zero()
            || options.owner_lease_ttl_s <= 0
        {
            return Err(AdmissionError::InvalidIdentifier("coordinator options"));
        }

        let cluster_id = cluster_id.into();
        validate_key_segment(&cluster_id, "cluster ID")?;
        let initial_owner = if options.require_owner {
            Some(acquire_owner(&client, &cluster_id, options.owner_lease_ttl_s).await?)
        } else {
            None
        };
        let alive = Arc::new(AtomicBool::new(initial_owner.is_some()));
        let stopping = Arc::new(AtomicBool::new(false));
        let stop_notify = Arc::new(Notify::new());
        let (sender, receiver) = mpsc::channel(4096);
        let (done_tx, done_rx) = oneshot::channel();

        tokio::spawn(supervise_coordinator(
            client,
            cluster_id,
            options,
            receiver,
            alive.clone(),
            stopping.clone(),
            stop_notify.clone(),
            initial_owner,
            done_tx,
        ));

        Ok(Self {
            sender,
            alive,
            done: done_rx,
            stopping,
            stop_notify,
        })
    }

    /// Whether this replica currently holds the etcd owner lease.
    ///
    /// A standby replica returns `false`, and its admission calls fail fast with
    /// [`AdmissionError::CoordinatorUnavailable`]. The gRPC layer turns that into
    /// `UNAVAILABLE` so clients rotate to the replica that does hold the lease.
    pub fn is_owner(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    pub async fn admit_client(
        &self,
        lease_id: i64,
        request: ClientAdmissionRequest,
    ) -> Result<ClientPermit, AdmissionError> {
        if !self.alive.load(Ordering::Acquire) {
            return Err(AdmissionError::CoordinatorUnavailable);
        }
        let (response_tx, response_rx) = oneshot::channel();
        self.sender
            .send(PendingAdmission::Client {
                lease_id,
                request,
                response: response_tx,
            })
            .await
            .map_err(|_| AdmissionError::CoordinatorUnavailable)?;
        response_rx
            .await
            .map_err(|_| AdmissionError::CoordinatorUnavailable)?
    }

    pub async fn admit_source(
        &self,
        lease_id: i64,
        request: SourceAdmissionRequest,
    ) -> Result<SourcePermit, AdmissionError> {
        if !self.alive.load(Ordering::Acquire) {
            return Err(AdmissionError::CoordinatorUnavailable);
        }
        let (response_tx, response_rx) = oneshot::channel();
        self.sender
            .send(PendingAdmission::Source {
                lease_id,
                request,
                response: response_tx,
            })
            .await
            .map_err(|_| AdmissionError::CoordinatorUnavailable)?;
        response_rx
            .await
            .map_err(|_| AdmissionError::CoordinatorUnavailable)?
    }

    pub async fn shutdown(mut self) {
        self.stopping.store(true, Ordering::Release);
        self.stop_notify.notify_one();
        drop(self.sender);
        let _ = (&mut self.done).await;
    }
}

async fn acquire_owner(
    client: &Client,
    cluster_id: &str,
    lease_ttl_s: i64,
) -> Result<OwnerIdentity, AdmissionError> {
    let mut client = client.clone();
    let lease_id = client.lease_grant(lease_ttl_s, None).await?.id();
    let key = format!("/rcaster/{cluster_id}/runtime/admission-coordinator/owner");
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
        let _ = client.lease_revoke(lease_id).await;
        return Err(AdmissionError::CoordinatorUnavailable);
    }
    let revision = response
        .header()
        .ok_or(AdmissionError::CorruptState)?
        .revision();

    Ok(OwnerIdentity {
        key,
        token,
        lease_id,
        revision,
    })
}

async fn keep_owner_alive(
    client: Client,
    lease_id: i64,
    lease_ttl_s: i64,
    alive: Arc<AtomicBool>,
    mut stop: oneshot::Receiver<()>,
) {
    let interval = Duration::from_secs((lease_ttl_s / 3).max(1) as u64);
    // The lease only counts as lost after a full TTL of failed renewals. A
    // single dropped connection must not hand the cluster to another replica,
    // and the owner transaction compares still fence out a stale owner.
    let max_failures = (lease_ttl_s as u64 / interval.as_secs().max(1)).max(2) as u32;
    let mut failures = 0_u32;
    loop {
        let mut client = client.clone();
        let renewed = match client.lease_keep_alive(lease_id).await {
            Ok((mut keeper, mut stream)) => match keeper.keep_alive().await {
                Ok(()) => {
                    matches!(stream.message().await, Ok(Some(response)) if response.ttl() > 0)
                }
                Err(_) => false,
            },
            Err(_) => false,
        };
        if renewed {
            failures = 0;
        } else {
            failures += 1;
            if failures >= max_failures {
                alive.store(false, Ordering::Release);
            }
        }
        tokio::select! {
            _ = &mut stop => return,
            _ = sleep(interval) => {}
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn supervise_coordinator(
    mut client: Client,
    cluster_id: String,
    options: CoordinatorOptions,
    mut receiver: mpsc::Receiver<PendingAdmission>,
    alive: Arc<AtomicBool>,
    stopping: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
    mut initial_owner: Option<OwnerIdentity>,
    done: oneshot::Sender<()>,
) {
    loop {
        let owner = match initial_owner.take() {
            Some(owner) => owner,
            None => {
                let Some(owner) = campaign_owner(
                    &client,
                    &cluster_id,
                    options.owner_lease_ttl_s,
                    &stopping,
                    &stop_notify,
                )
                .await
                else {
                    break;
                };
                owner
            }
        };

        alive.store(true, Ordering::Release);
        eprintln!("coordinator {cluster_id}: acquired owner lease, serving admission");
        let (keepalive_stop_tx, keepalive_stop_rx) = oneshot::channel();
        if options.keep_alive {
            tokio::spawn(keep_owner_alive(
                client.clone(),
                owner.lease_id,
                options.owner_lease_ttl_s,
                alive.clone(),
                keepalive_stop_rx,
            ));
        }

        let outcome = serve_owner(
            &mut client,
            &cluster_id,
            &owner,
            &options,
            &mut receiver,
            &alive,
            &stop_notify,
        )
        .await;

        alive.store(false, Ordering::Release);
        let _ = keepalive_stop_tx.send(());
        release_owner(&mut client, &owner).await;

        match outcome {
            OwnerOutcome::Stopped => break,
            // Yield briefly so a replica that just lost the lease does not win
            // the very next campaign and thrash the cluster with hand-offs.
            OwnerOutcome::LostOwnership => {
                eprintln!("coordinator {cluster_id}: owner lease lost, returning to standby");
                if wait_or_stop(COORDINATOR_RETRY_MIN, &stop_notify).await {
                    break;
                }
            }
        }
    }

    alive.store(false, Ordering::Release);
    let _ = done.send(());
}

/// Try to become the owner until the etcd lease is won or shutdown is requested.
///
/// A replica that cannot win keeps retrying with capped exponential backoff
/// instead of exiting. This is what lets every core node run a coordinator and
/// have the lease holder win.
async fn campaign_owner(
    client: &Client,
    cluster_id: &str,
    lease_ttl_s: i64,
    stopping: &AtomicBool,
    stop_notify: &Notify,
) -> Option<OwnerIdentity> {
    let mut backoff = COORDINATOR_RETRY_MIN;
    loop {
        if stopping.load(Ordering::Acquire) {
            return None;
        }
        match acquire_owner(client, cluster_id, lease_ttl_s).await {
            Ok(owner) => return Some(owner),
            Err(_) => {
                let jitter = Duration::from_millis(
                    rand::rng().random_range(0..=COORDINATOR_RETRY_JITTER_MS),
                );
                if wait_or_stop(backoff + jitter, stop_notify).await {
                    return None;
                }
                backoff = (backoff * 2).min(COORDINATOR_RETRY_MAX);
            }
        }
    }
}

enum OwnerOutcome {
    /// The admission channel closed or the coordinator was asked to shut down.
    Stopped,
    /// The owner lease is gone; this replica must campaign again.
    LostOwnership,
}

#[allow(clippy::too_many_arguments)]
async fn serve_owner(
    client: &mut Client,
    cluster_id: &str,
    owner: &OwnerIdentity,
    options: &CoordinatorOptions,
    receiver: &mut mpsc::Receiver<PendingAdmission>,
    alive: &AtomicBool,
    stop_notify: &Notify,
) -> OwnerOutcome {
    loop {
        let first = tokio::select! {
            request = receiver.recv() => match request {
                Some(request) => request,
                None => return OwnerOutcome::Stopped,
            },
            _ = stop_notify.notified() => return OwnerOutcome::Stopped,
            _ = wait_until_lost(alive) => return OwnerOutcome::LostOwnership,
        };

        let mut batch = vec![first];
        let deadline = Instant::now() + options.batch_window;
        let mut channel_closed = false;

        while batch.len() < options.batch_size {
            tokio::select! {
                request = receiver.recv() => {
                    match request {
                        Some(request) => batch.push(request),
                        None => {
                            channel_closed = true;
                            break;
                        }
                    }
                }
                _ = sleep_until(deadline) => break,
            }
        }

        process_batch(client, cluster_id, owner, batch, alive).await;
        if channel_closed {
            return OwnerOutcome::Stopped;
        }
        if !alive.load(Ordering::Acquire) {
            return OwnerOutcome::LostOwnership;
        }
    }
}

/// Resolves once the keep-alive loop reports that the lease is gone.
async fn wait_until_lost(alive: &AtomicBool) {
    while alive.load(Ordering::Acquire) {
        sleep(OWNER_LIVENESS_POLL).await;
    }
}

/// Sleeps for `duration`, returning `true` early when shutdown is requested.
async fn wait_or_stop(duration: Duration, stop_notify: &Notify) -> bool {
    tokio::select! {
        _ = sleep(duration) => false,
        _ = stop_notify.notified() => true,
    }
}

async fn process_batch(
    client: &mut Client,
    cluster_id: &str,
    owner: &OwnerIdentity,
    batch: Vec<PendingAdmission>,
    alive: &AtomicBool,
) {
    let mut groups = BTreeMap::<i64, (ConfigSnapshot, Vec<PendingAdmission>)>::new();
    for pending in batch {
        if let Err(error) = validate_pending(&pending) {
            reject_pending(pending, error);
            continue;
        }
        let config = pending_config(&pending).clone();
        groups
            .entry(config.revision)
            .or_insert_with(|| (config, Vec::new()))
            .1
            .push(pending);
    }

    for (_, (config, group)) in groups {
        if let Err(error) = process_group(client, cluster_id, owner, &config, group, alive).await {
            alive.store(false, Ordering::Release);
            let _ = error;
            return;
        }
    }
}

enum AcceptedAdmission {
    Client {
        lease_id: i64,
        request: ClientAdmissionRequest,
        response: oneshot::Sender<Result<ClientPermit, AdmissionError>>,
    },
    Source {
        lease_id: i64,
        request: SourceAdmissionRequest,
        prepared: Box<PreparedSourceClaim>,
        response: oneshot::Sender<Result<SourcePermit, AdmissionError>>,
    },
}

async fn process_group(
    client: &mut Client,
    cluster_id: &str,
    owner: &OwnerIdentity,
    config: &ConfigSnapshot,
    group: Vec<PendingAdmission>,
    alive: &AtomicBool,
) -> Result<(), AdmissionError> {
    let users = group
        .iter()
        .map(|pending| pending_session(pending).user_id.clone())
        .collect::<HashSet<_>>();
    let ips = group
        .iter()
        .filter_map(|pending| match pending {
            PendingAdmission::Client { request, .. } if request.ip_max_sessions.is_some() => {
                request.session.client_ip.clone()
            }
            _ => None,
        })
        .collect::<HashSet<_>>();
    let user_counts = count_users(client, cluster_id, users).await?;
    let ip_counts = count_ips(client, cluster_id, ips).await?;
    let mut accepted = Vec::new();
    let mut used_users = user_counts;
    let mut used_ips = ip_counts;
    let mut seen_mountpoints = HashSet::new();

    for pending in group {
        let user_id = pending_session(&pending).user_id.clone();
        let user_count = used_users.get(&user_id).copied().unwrap_or(0);
        if user_count >= pending_max_sessions(&pending) {
            reject_pending(pending, AdmissionError::UserQuotaExceeded);
            continue;
        }

        if let PendingAdmission::Client {
            request: client_request,
            ..
        } = &pending
            && let Some(ip_max_sessions) = client_request.ip_max_sessions
        {
            let client_ip = client_request
                .session
                .client_ip
                .as_deref()
                .expect("validated request");
            let ip_count = used_ips.get(client_ip).copied().unwrap_or(0);
            if ip_count >= ip_max_sessions {
                reject_pending(pending, AdmissionError::IpQuotaExceeded);
                continue;
            }
            *used_ips.entry(client_ip.to_owned()).or_default() += 1;
        }

        match pending {
            PendingAdmission::Client {
                lease_id,
                request,
                response,
            } => {
                *used_users.entry(user_id).or_default() += 1;
                accepted.push(AcceptedAdmission::Client {
                    lease_id,
                    request,
                    response,
                });
            }
            PendingAdmission::Source {
                lease_id,
                request,
                response,
            } => {
                if !seen_mountpoints.insert(request.source_claim.mountpoint().to_owned()) {
                    let _ = response.send(Err(AdmissionError::Source(ClaimError::AlreadyClaimed)));
                    continue;
                }
                let prepared = match prepare_source_claim(
                    client,
                    lease_id,
                    cluster_id,
                    request.source_claim.clone(),
                )
                .await
                {
                    Ok(prepared) => prepared,
                    Err(error) => {
                        let _ = response.send(Err(AdmissionError::Source(error)));
                        continue;
                    }
                };
                *used_users.entry(user_id).or_default() += 1;
                accepted.push(AcceptedAdmission::Source {
                    lease_id,
                    request,
                    prepared: Box::new(prepared),
                    response,
                });
            }
        }
    }

    if accepted.is_empty() {
        return Ok(());
    }

    let mut compares = vec![config_compare(cluster_id, config)];
    compares.extend(owner.compares());
    let mut prepared = Vec::with_capacity(accepted.len());
    let mut operations = Vec::with_capacity(accepted.len() * 2);
    for pending in accepted {
        match pending {
            AcceptedAdmission::Client {
                lease_id,
                request,
                response,
            } => {
                compares.extend(account_compares(cluster_id, &request.session)?);
                let session_value = serde_json::to_vec(&request.session)?;
                operations.push(TxnOp::put(
                    user_session_key(cluster_id, &request.session),
                    session_value.clone(),
                    Some(PutOptions::new().with_lease(lease_id)),
                ));
                if request.ip_max_sessions.is_some() {
                    let client_ip = request
                        .session
                        .client_ip
                        .as_deref()
                        .expect("validated request");
                    operations.push(TxnOp::put(
                        ip_session_key(cluster_id, client_ip, &request.session.session_id),
                        session_value,
                        Some(PutOptions::new().with_lease(lease_id)),
                    ));
                }
                prepared.push(AcceptedAdmission::Client {
                    lease_id,
                    request,
                    response,
                });
            }
            AcceptedAdmission::Source {
                lease_id,
                request,
                prepared: mut source_prepared,
                response,
            } => {
                compares.extend(account_compares(cluster_id, &request.session)?);
                let session_value = serde_json::to_vec(&request.session)?;
                operations.push(TxnOp::put(
                    user_session_key(cluster_id, &request.session),
                    session_value,
                    Some(PutOptions::new().with_lease(lease_id)),
                ));
                compares.append(&mut source_prepared.compares);
                operations.append(&mut source_prepared.operations);
                prepared.push(AcceptedAdmission::Source {
                    lease_id,
                    request,
                    prepared: source_prepared,
                    response,
                });
            }
        }
    }
    if operations.is_empty() {
        return Ok(());
    }

    let transaction = Txn::new().when(compares).and_then(operations);
    let response = client.txn(transaction).await?;
    if response.succeeded() {
        let revision = response
            .header()
            .ok_or(AdmissionError::CorruptState)?
            .revision();
        for pending in prepared {
            match pending {
                AcceptedAdmission::Client {
                    request, response, ..
                } => {
                    let _ = response.send(Ok(ClientPermit {
                        session: request.session,
                    }));
                }
                AcceptedAdmission::Source {
                    request,
                    prepared,
                    response,
                    ..
                } => {
                    let _ = response.send(Ok(SourcePermit {
                        session: request.session,
                        claimed_source: prepared.finalize(revision),
                    }));
                }
            }
        }
        return Ok(());
    }

    let config_stale = load_config_snapshot(client, cluster_id).await?.revision != config.revision;
    for pending in prepared {
        let error = if config_stale {
            AdmissionError::ConfigStale
        } else {
            AdmissionError::CoordinatorUnavailable
        };
        reject_accepted(pending, error);
    }
    if !config_stale {
        alive.store(false, Ordering::Release);
    }
    Ok(())
}

fn pending_config(pending: &PendingAdmission) -> &ConfigSnapshot {
    match pending {
        PendingAdmission::Client { request, .. } => &request.config,
        PendingAdmission::Source { request, .. } => &request.config,
    }
}

fn pending_session(pending: &PendingAdmission) -> &crate::admission::SessionRecord {
    match pending {
        PendingAdmission::Client { request, .. } => &request.session,
        PendingAdmission::Source { request, .. } => &request.session,
    }
}

fn pending_max_sessions(pending: &PendingAdmission) -> usize {
    match pending {
        PendingAdmission::Client { request, .. } => request.max_sessions,
        PendingAdmission::Source { request, .. } => request.max_sessions,
    }
}

fn validate_pending(pending: &PendingAdmission) -> Result<(), AdmissionError> {
    match pending {
        PendingAdmission::Client { request, .. } => {
            validate_request(request)?;
        }
        PendingAdmission::Source { request, .. } => {
            validate_session(&request.session)?;
            if request.session.user_id != request.source_claim.effective_user_id()
                || request.session.mountpoint != request.source_claim.mountpoint()
            {
                return Err(AdmissionError::SessionIdentityMismatch);
            }
        }
    }
    Ok(())
}

fn reject_pending(pending: PendingAdmission, error: AdmissionError) {
    match pending {
        PendingAdmission::Client { response, .. } => {
            let _ = response.send(Err(error));
        }
        PendingAdmission::Source { response, .. } => {
            let _ = response.send(Err(error));
        }
    }
}

fn reject_accepted(pending: AcceptedAdmission, error: AdmissionError) {
    match pending {
        AcceptedAdmission::Client { response, .. } => {
            let _ = response.send(Err(error));
        }
        AcceptedAdmission::Source { response, .. } => {
            let _ = response.send(Err(error));
        }
    }
}

async fn count_users(
    client: &Client,
    cluster_id: &str,
    users: HashSet<String>,
) -> Result<HashMap<String, usize>, AdmissionError> {
    let mut tasks = JoinSet::new();
    for user_id in users {
        let mut client = client.clone();
        let cluster_id = cluster_id.to_owned();
        tasks.spawn(async move {
            let count = read_user_session_count(&mut client, &cluster_id, &user_id).await;
            (user_id, count)
        });
    }
    collect_counts(tasks).await
}

async fn count_ips(
    client: &Client,
    cluster_id: &str,
    ips: HashSet<String>,
) -> Result<HashMap<String, usize>, AdmissionError> {
    let mut tasks = JoinSet::new();
    for client_ip in ips {
        let mut client = client.clone();
        let cluster_id = cluster_id.to_owned();
        tasks.spawn(async move {
            let count = read_ip_session_count(&mut client, &cluster_id, &client_ip).await;
            (client_ip, count)
        });
    }
    collect_counts(tasks).await
}

async fn collect_counts(
    mut tasks: JoinSet<(String, Result<usize, AdmissionError>)>,
) -> Result<HashMap<String, usize>, AdmissionError> {
    let mut counts = HashMap::new();
    while let Some(joined) = tasks.join_next().await {
        let (key, result) = joined.map_err(|_| AdmissionError::CoordinatorUnavailable)?;
        counts.insert(key, result?);
    }
    Ok(counts)
}

fn validate_request(request: &ClientAdmissionRequest) -> Result<(), AdmissionError> {
    validate_session(&request.session)?;
    if request.ip_max_sessions.is_some() && request.session.client_ip.is_none() {
        return Err(AdmissionError::MissingClientIp);
    }
    Ok(())
}

async fn release_owner(client: &mut Client, owner: &OwnerIdentity) {
    let transaction = Txn::new()
        .when(owner.compares())
        .and_then([TxnOp::delete(owner.key.clone(), Some(DeleteOptions::new()))]);
    let _ = client.txn(transaction).await;
    let _ = client.lease_revoke(owner.lease_id).await;
}

fn owner_token() -> String {
    let mut bytes = [0_u8; 32];
    rand::rng().fill(&mut bytes);
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
