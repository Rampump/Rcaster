use std::{
    future::Future,
    sync::{Arc, Mutex, RwLock},
    time::{Duration, Instant},
};

use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request, Response, Status,
    metadata::MetadataValue,
    service::{Interceptor, interceptor::InterceptedService},
    transport::{Certificate, Channel, ClientTlsConfig, Identity, ServerTlsConfig},
};

use crate::{
    admission::{
        AdmissionError, ClientAdmissionRequest, ClientPermit, SessionRecord, SourceAdmissionRequest,
    },
    config::{CasterConfig, ConfigSnapshot},
    coordinator_admission::AdmissionCoordinator,
    source_claim::{ClaimError, SourceClaimRequest},
};

pub mod proto {
    tonic::include_proto!("rcaster.admission.v1");
}

/// 建连上限：coordinator 半开（SYN 无响应）时不允许无限挂起启动流程。
const GRPC_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// 单次 RPC 上限：准入路径必须快速失败，否则连接任务会永久卡在等协调器。
const GRPC_RPC_TIMEOUT: Duration = Duration::from_secs(10);

use proto::{
    AdmissionError as ProtoAdmissionError, AdmitClientRequest, AdmitClientResponse,
    AdmitClientSuccess, AdmitSourceRequest, AdmitSourceResponse, AdmitSourceSuccess,
    admission_service_client::AdmissionServiceClient,
    admission_service_server::{AdmissionService, AdmissionServiceServer},
    admit_client_response, admit_source_response,
};

/// Admission client that can rotate across several coordinator replicas.
///
/// Only one replica holds the etcd owner lease at a time; standbys answer
/// `UNAVAILABLE`. Calls therefore walk the endpoint list until one of them
/// answers, and remember the working endpoint for subsequent calls.
#[derive(Clone)]
pub struct GrpcAdmissionClient {
    endpoints: Vec<String>,
    auth: EndpointAuth,
    channels: Vec<Option<Channel>>,
    active: usize,
}

#[derive(Clone)]
enum EndpointAuth {
    Plain,
    Mtls(GrpcClientTls),
}

#[derive(Clone)]
pub struct GrpcClientTls {
    pub ca_certificate_pem: String,
    pub certificate_pem: String,
    pub private_key_pem: String,
    pub server_name: String,
    pub service_token: String,
}

#[derive(Debug)]
pub struct GrpcSourcePermit {
    pub session: SessionRecord,
    pub source_generation: u64,
}

#[derive(Clone)]
pub struct GrpcServerTls {
    pub certificate_pem: String,
    pub private_key_pem: String,
    pub client_ca_pem: String,
    pub client_crl_pem: Option<String>,
    pub server_ocsp_der: Option<Vec<u8>>,
}

#[derive(Clone)]
pub struct ServiceToken {
    secret: String,
    cluster_id: String,
    scopes: Vec<String>,
    rate_limit: Option<Arc<Mutex<TokenBucket>>>,
}

struct TokenBucket {
    tokens: f64,
    capacity: f64,
    refill_per_second: f64,
    last_refill: Instant,
}

impl ServiceToken {
    pub fn new(
        secret: impl Into<String>,
        cluster_id: impl Into<String>,
        scopes: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        Self {
            secret: secret.into(),
            cluster_id: cluster_id.into(),
            scopes: scopes.into_iter().map(Into::into).collect(),
            rate_limit: None,
        }
    }

    pub fn with_rate_limit(mut self, requests_per_second: u32, burst: u32) -> Self {
        if requests_per_second > 0 && burst > 0 {
            self.rate_limit = Some(Arc::new(Mutex::new(TokenBucket {
                tokens: f64::from(burst),
                capacity: f64::from(burst),
                refill_per_second: f64::from(requests_per_second),
                last_refill: Instant::now(),
            })));
        }
        self
    }

    fn allow_request(&self) -> bool {
        let Some(rate_limit) = &self.rate_limit else {
            return true;
        };
        let Ok(mut bucket) = rate_limit.lock() else {
            return false;
        };
        let now = Instant::now();
        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * bucket.refill_per_second).min(bucket.capacity);
        bucket.last_refill = now;
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

#[derive(Clone)]
pub struct AdmissionAccessPolicy {
    state: Arc<RwLock<PolicyState>>,
}

struct PolicyState {
    cluster_id: String,
    tokens: Vec<ServiceToken>,
}

impl AdmissionAccessPolicy {
    pub fn new(
        cluster_id: impl Into<String>,
        tokens: impl IntoIterator<Item = ServiceToken>,
    ) -> Self {
        Self {
            state: Arc::new(RwLock::new(PolicyState {
                cluster_id: cluster_id.into(),
                tokens: tokens.into_iter().collect(),
            })),
        }
    }

    pub fn replace_tokens(&self, tokens: impl IntoIterator<Item = ServiceToken>) {
        if let Ok(mut state) = self.state.write() {
            state.tokens = tokens.into_iter().collect();
        }
    }

    pub(crate) fn authorize(&self, presented: &str, required_scope: &str) -> Result<(), Status> {
        let token = {
            let state = self
                .state
                .read()
                .map_err(|_| Status::internal("service policy lock failed"))?;
            state
                .tokens
                .iter()
                .find(|token| {
                    token.secret.len() == presented.len()
                        && bool::from(token.secret.as_bytes().ct_eq(presented.as_bytes()))
                })
                .cloned()
                .ok_or_else(|| Status::unauthenticated("invalid service token"))?
        };
        let cluster_id = self
            .state
            .read()
            .map_err(|_| Status::internal("service policy lock failed"))?
            .cluster_id
            .clone();
        if token.cluster_id != cluster_id
            || !token.scopes.iter().any(|scope| scope == required_scope)
        {
            return Err(Status::permission_denied("service token scope denied"));
        }
        if !token.allow_request() {
            return Err(Status::resource_exhausted("service token rate limited"));
        }
        Ok(())
    }
}

#[derive(Clone)]
struct ClientTokenInterceptor {
    token: Option<String>,
}

impl Interceptor for ClientTokenInterceptor {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if let Some(token) = &self.token {
            let value = MetadataValue::try_from(format!("Bearer {token}"))
                .map_err(|_| Status::internal("invalid authorization metadata"))?;
            request.metadata_mut().insert("authorization", value);
        }
        Ok(request)
    }
}

#[derive(Clone)]
pub(crate) struct ServerTokenInterceptor {
    pub(crate) policy: Arc<AdmissionAccessPolicy>,
}

impl Interceptor for ServerTokenInterceptor {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        let authorization = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| Status::unauthenticated("missing service token"))?;
        let token = authorization
            .strip_prefix("Bearer ")
            .ok_or_else(|| Status::unauthenticated("invalid authorization scheme"))?;
        self.policy.authorize(token, "admission:write")?;
        Ok(request)
    }
}

type AdmissionChannelClient =
    AdmissionServiceClient<InterceptedService<Channel, ClientTokenInterceptor>>;

impl GrpcAdmissionClient {
    pub async fn connect(endpoint: impl Into<String>) -> Result<Self, AdmissionError> {
        Self::connect_many([endpoint.into()]).await
    }

    pub async fn connect_mtls(
        endpoint: impl Into<String>,
        tls: GrpcClientTls,
    ) -> Result<Self, AdmissionError> {
        Self::connect_many_mtls([endpoint.into()], tls).await
    }

    /// Connect to the first reachable coordinator in `endpoints`.
    ///
    /// The remaining endpoints are kept as failover targets: a call that hits a
    /// standby (or a dead replica) rotates to the next one instead of failing.
    pub async fn connect_many<I, S>(endpoints: I) -> Result<Self, AdmissionError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::from_endpoints(
            endpoints.into_iter().map(Into::into).collect(),
            EndpointAuth::Plain,
        )
        .await
    }

    /// mTLS variant of [`Self::connect_many`].
    ///
    /// Every endpoint must be covered by the same certificate `server_name`,
    /// because the TLS domain is shared across the endpoint list.
    pub async fn connect_many_mtls<I, S>(
        endpoints: I,
        tls: GrpcClientTls,
    ) -> Result<Self, AdmissionError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::from_endpoints(
            endpoints.into_iter().map(Into::into).collect(),
            EndpointAuth::Mtls(tls),
        )
        .await
    }

    async fn from_endpoints(
        endpoints: Vec<String>,
        auth: EndpointAuth,
    ) -> Result<Self, AdmissionError> {
        if endpoints.is_empty() || endpoints.iter().any(|endpoint| endpoint.trim().is_empty()) {
            return Err(AdmissionError::CoordinatorUnavailable);
        }
        let mut client = Self {
            channels: vec![None; endpoints.len()],
            endpoints,
            auth,
            active: 0,
        };
        let mut last = AdmissionError::CoordinatorUnavailable;
        for index in 0..client.endpoints.len() {
            match client.connect_at(index).await {
                Ok(()) => {
                    client.active = index;
                    return Ok(client);
                }
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    async fn connect_at(&mut self, index: usize) -> Result<(), AdmissionError> {
        let endpoint = self.endpoints[index].clone();
        // With several replicas each endpoint must be validated against its own
        // name; a single endpoint keeps using the configured `server_name`.
        let per_endpoint_domain = self.endpoints.len() > 1;
        let builder = Channel::from_shared(endpoint.clone())
            .map_err(|_| AdmissionError::CoordinatorUnavailable)?;
        let channel = match self.auth.clone() {
            EndpointAuth::Plain => builder
                .connect_timeout(GRPC_CONNECT_TIMEOUT)
                .timeout(GRPC_RPC_TIMEOUT)
                .connect()
                .await
                .map_err(|_| AdmissionError::CoordinatorUnavailable)?,
            EndpointAuth::Mtls(tls) => {
                install_crypto_provider();
                let domain = if per_endpoint_domain {
                    endpoint_host(&endpoint).unwrap_or_else(|| tls.server_name.clone())
                } else {
                    tls.server_name.clone()
                };
                let tls_config = ClientTlsConfig::new()
                    .ca_certificate(Certificate::from_pem(tls.ca_certificate_pem))
                    .identity(Identity::from_pem(tls.certificate_pem, tls.private_key_pem))
                    .domain_name(domain);
                builder
                    .tls_config(tls_config)
                    .map_err(|_| AdmissionError::CoordinatorUnavailable)?
                    .connect_timeout(GRPC_CONNECT_TIMEOUT)
                    .timeout(GRPC_RPC_TIMEOUT)
                    .connect()
                    .await
                    .map_err(|_| AdmissionError::Unauthenticated)?
            }
        };
        self.channels[index] = Some(channel);
        Ok(())
    }

    async fn client_at(&mut self, index: usize) -> Result<AdmissionChannelClient, AdmissionError> {
        if self.channels[index].is_none() {
            self.connect_at(index).await?;
        }
        let channel = self.channels[index]
            .clone()
            .ok_or(AdmissionError::CoordinatorUnavailable)?;
        let token = match &self.auth {
            EndpointAuth::Plain => None,
            EndpointAuth::Mtls(tls) => Some(tls.service_token.clone()),
        };
        Ok(AdmissionServiceClient::with_interceptor(
            channel,
            ClientTokenInterceptor { token },
        ))
    }

    /// Marks `index` dead so the next attempt reconnects instead of reusing a
    /// channel that is already known to point at a standby or a lost replica.
    fn retire(&mut self, index: usize) {
        self.channels[index] = None;
    }

    /// True when this call failed in a way that another replica may answer.
    fn should_failover(error: &AdmissionError) -> bool {
        matches!(error, AdmissionError::CoordinatorUnavailable)
    }

    pub async fn admit_client(
        &mut self,
        lease_id: i64,
        request: ClientAdmissionRequest,
    ) -> Result<ClientPermit, AdmissionError> {
        let proto = request_to_proto(lease_id, &request);
        let mut last = AdmissionError::CoordinatorUnavailable;
        for attempt in 0..self.endpoints.len() {
            let index = (self.active + attempt) % self.endpoints.len();
            let mut client = match self.client_at(index).await {
                Ok(client) => client,
                Err(error) => {
                    self.retire(index);
                    last = error;
                    continue;
                }
            };
            match tokio::time::timeout(GRPC_RPC_TIMEOUT, client.admit_client(proto.clone())).await {
                Ok(Ok(response)) => {
                    self.active = index;
                    let response = response.into_inner();
                    return match response.result {
                        Some(admit_client_response::Result::Success(_)) => Ok(ClientPermit {
                            session: request.session,
                        }),
                        Some(admit_client_response::Result::Error(error)) => {
                            Err(error_from_proto(error.code))
                        }
                        None => Err(AdmissionError::CoordinatorUnavailable),
                    };
                }
                Ok(Err(status)) => {
                    let error = status_to_admission_error(status);
                    if Self::should_failover(&error) {
                        self.retire(index);
                        last = error;
                        continue;
                    }
                    return Err(error);
                }
                Err(_) => {
                    self.retire(index);
                    last = AdmissionError::CoordinatorUnavailable;
                }
            }
        }
        Err(last)
    }

    pub async fn admit_source(
        &mut self,
        lease_id: i64,
        request: SourceAdmissionRequest,
    ) -> Result<GrpcSourcePermit, AdmissionError> {
        let proto = source_request_to_proto(lease_id, &request);
        let mut last = AdmissionError::CoordinatorUnavailable;
        for attempt in 0..self.endpoints.len() {
            let index = (self.active + attempt) % self.endpoints.len();
            let mut client = match self.client_at(index).await {
                Ok(client) => client,
                Err(error) => {
                    self.retire(index);
                    last = error;
                    continue;
                }
            };
            match tokio::time::timeout(GRPC_RPC_TIMEOUT, client.admit_source(proto.clone())).await {
                Ok(Ok(response)) => {
                    self.active = index;
                    let response = response.into_inner();
                    return match response.result {
                        Some(admit_source_response::Result::Success(success)) => {
                            Ok(GrpcSourcePermit {
                                session: request.session,
                                source_generation: success.source_generation,
                            })
                        }
                        Some(admit_source_response::Result::Error(error)) => {
                            Err(error_from_proto(error.code))
                        }
                        None => Err(AdmissionError::CoordinatorUnavailable),
                    };
                }
                Ok(Err(status)) => {
                    let error = status_to_admission_error(status);
                    if Self::should_failover(&error) {
                        self.retire(index);
                        last = error;
                        continue;
                    }
                    return Err(error);
                }
                Err(_) => {
                    self.retire(index);
                    last = AdmissionError::CoordinatorUnavailable;
                }
            }
        }
        Err(last)
    }
}

pub(crate) struct AdmissionGrpcService {
    coordinator: Arc<AdmissionCoordinator>,
}

impl AdmissionGrpcService {
    pub fn new(coordinator: Arc<AdmissionCoordinator>) -> Self {
        Self { coordinator }
    }
}

#[tonic::async_trait]
impl AdmissionService for AdmissionGrpcService {
    async fn admit_client(
        &self,
        request: Request<AdmitClientRequest>,
    ) -> Result<Response<AdmitClientResponse>, Status> {
        // A standby replica answers UNAVAILABLE so the client rotates to the
        // replica that actually holds the owner lease.
        if !self.coordinator.is_owner() {
            return Err(Status::unavailable("coordinator is standby"));
        }
        let request = request.into_inner();
        let lease_id = request.caster_lease_id;
        let request = request_from_proto(request);
        let response = match self.coordinator.admit_client(lease_id, request).await {
            Ok(_) => AdmitClientResponse {
                result: Some(admit_client_response::Result::Success(
                    AdmitClientSuccess {},
                )),
            },
            Err(error) => AdmitClientResponse {
                result: Some(admit_client_response::Result::Error(error_to_proto(&error))),
            },
        };
        Ok(Response::new(response))
    }

    async fn admit_source(
        &self,
        request: Request<AdmitSourceRequest>,
    ) -> Result<Response<AdmitSourceResponse>, Status> {
        if !self.coordinator.is_owner() {
            return Err(Status::unavailable("coordinator is standby"));
        }
        let request = request.into_inner();
        let lease_id = request.caster_lease_id;
        let request = source_request_from_proto(request);
        let response = match self.coordinator.admit_source(lease_id, request).await {
            Ok(permit) => AdmitSourceResponse {
                result: Some(admit_source_response::Result::Success(AdmitSourceSuccess {
                    source_generation: permit.claimed_source.claim.source_generation,
                })),
            },
            Err(error) => AdmitSourceResponse {
                result: Some(admit_source_response::Result::Error(error_to_proto(&error))),
            },
        };
        Ok(Response::new(response))
    }
}

pub async fn serve_admission_grpc<F>(
    listener: TcpListener,
    coordinator: Arc<AdmissionCoordinator>,
    shutdown: F,
) -> Result<(), tonic::transport::Error>
where
    F: Future<Output = ()> + Send + 'static,
{
    tonic::transport::Server::builder()
        .add_service(AdmissionServiceServer::new(AdmissionGrpcService::new(
            coordinator,
        )))
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
        .await
}

pub async fn serve_admission_grpc_mtls<F>(
    listener: TcpListener,
    coordinator: Arc<AdmissionCoordinator>,
    tls: GrpcServerTls,
    policy: AdmissionAccessPolicy,
    shutdown: F,
) -> Result<(), tonic::transport::Error>
where
    F: Future<Output = ()> + Send + 'static,
{
    install_crypto_provider();
    let tls_config = ServerTlsConfig::new()
        .identity(Identity::from_pem(tls.certificate_pem, tls.private_key_pem))
        .client_ca_root(Certificate::from_pem(tls.client_ca_pem))
        .client_auth_optional(false);
    tonic::transport::Server::builder()
        .tls_config(tls_config)?
        .add_service(AdmissionServiceServer::with_interceptor(
            AdmissionGrpcService::new(coordinator),
            ServerTokenInterceptor {
                policy: Arc::new(policy),
            },
        ))
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
        .await
}

fn request_to_proto(lease_id: i64, request: &ClientAdmissionRequest) -> AdmitClientRequest {
    AdmitClientRequest {
        caster_lease_id: lease_id,
        session_id: request.session.session_id.clone(),
        user_id: request.session.user_id.clone(),
        mountpoint: request.session.mountpoint.clone(),
        caster_id: request.session.caster_id.clone(),
        runtime_epoch: request.session.runtime_epoch.clone(),
        client_ip: request.session.client_ip.clone().unwrap_or_default(),
        max_sessions: request.max_sessions as u64,
        ip_max_sessions: request.ip_max_sessions.map(|value| value as u64),
        started_at: request.session.started_at.clone(),
        config_generation: request.config.config.generation,
        config_revision: request.config.revision,
        ntrip_version: request.session.ntrip_version.clone().unwrap_or_default(),
        software: request.session.software.clone(),
        user_mod_revision: request.session.user_mod_revision,
        mountpoint_mod_revision: request.session.mountpoint_mod_revision,
    }
}

fn request_from_proto(request: AdmitClientRequest) -> ClientAdmissionRequest {
    let client_ip = (!request.client_ip.is_empty()).then_some(request.client_ip);
    let mut session = SessionRecord::client(
        request.session_id,
        request.user_id,
        request.mountpoint,
        request.caster_id,
        request.runtime_epoch,
        client_ip.clone().unwrap_or_default(),
        request.started_at,
    );
    session.client_ip = client_ip;
    session.ntrip_version = (!request.ntrip_version.is_empty()).then_some(request.ntrip_version);
    session.software = request.software;
    session = session.with_account_revisions(
        0,
        request.user_mod_revision,
        request.mountpoint_mod_revision,
    );
    ClientAdmissionRequest::new(
        session,
        request.max_sessions as usize,
        request.ip_max_sessions.map(|value| value as usize),
        ConfigSnapshot {
            config: CasterConfig::new(request.config_generation),
            revision: request.config_revision,
        },
    )
}

fn source_request_to_proto(lease_id: i64, request: &SourceAdmissionRequest) -> AdmitSourceRequest {
    AdmitSourceRequest {
        caster_lease_id: lease_id,
        session_id: request.session.session_id.clone(),
        user_id: request.session.user_id.clone(),
        mountpoint: request.session.mountpoint.clone(),
        caster_id: request.session.caster_id.clone(),
        runtime_epoch: request.session.runtime_epoch.clone(),
        max_sessions: request.max_sessions as u64,
        started_at: request.session.started_at.clone(),
        connection_id: request.source_claim.connection_id.clone(),
        relay_endpoint: request.source_claim.relay_endpoint.clone(),
        config_generation: request.config.config.generation,
        config_revision: request.config.revision,
        ntrip_version: request.session.ntrip_version.clone().unwrap_or_default(),
        software: request.session.software.clone(),
        user_mod_revision: request.session.user_mod_revision,
        mountpoint_mod_revision: request.session.mountpoint_mod_revision,
    }
}

fn source_request_from_proto(request: AdmitSourceRequest) -> SourceAdmissionRequest {
    let created_at = request.started_at.clone();
    let mut session = SessionRecord::source(
        request.session_id,
        request.user_id.clone(),
        request.mountpoint.clone(),
        request.caster_id.clone(),
        request.runtime_epoch.clone(),
        request.started_at,
    );
    session.ntrip_version = (!request.ntrip_version.is_empty()).then_some(request.ntrip_version);
    session.software = request.software;
    session = session.with_account_revisions(
        0,
        request.user_mod_revision,
        request.mountpoint_mod_revision,
    );
    SourceAdmissionRequest::new(
        session,
        request.max_sessions as usize,
        SourceClaimRequest::new(
            request.mountpoint,
            request.caster_id,
            request.connection_id,
            request.runtime_epoch,
            request.relay_endpoint,
            request.user_id,
            created_at,
        ),
        ConfigSnapshot {
            config: CasterConfig::new(request.config_generation),
            revision: request.config_revision,
        },
    )
}

fn error_to_proto(error: &AdmissionError) -> ProtoAdmissionError {
    ProtoAdmissionError {
        code: error_code(error).to_owned(),
        message: error.to_string(),
    }
}

fn error_from_proto(code: String) -> AdmissionError {
    match code.as_str() {
        "USER_QUOTA_EXCEEDED" => AdmissionError::UserQuotaExceeded,
        "IP_QUOTA_EXCEEDED" => AdmissionError::IpQuotaExceeded,
        "CONFIG_STALE" => AdmissionError::ConfigStale,
        "ADMISSION_CONFLICT" => AdmissionError::AdmissionConflict,
        "UNAUTHENTICATED" => AdmissionError::Unauthenticated,
        "PERMISSION_DENIED" => AdmissionError::PermissionDenied,
        "RATE_LIMITED" => AdmissionError::RateLimited,
        "SOURCE_ALREADY_CLAIMED" => AdmissionError::Source(ClaimError::AlreadyClaimed),
        _ => AdmissionError::CoordinatorUnavailable,
    }
}

fn error_code(error: &AdmissionError) -> &'static str {
    match error {
        AdmissionError::UserQuotaExceeded => "USER_QUOTA_EXCEEDED",
        AdmissionError::IpQuotaExceeded => "IP_QUOTA_EXCEEDED",
        AdmissionError::ConfigStale => "CONFIG_STALE",
        AdmissionError::AdmissionConflict => "ADMISSION_CONFLICT",
        AdmissionError::CoordinatorUnavailable => "COORDINATOR_UNAVAILABLE",
        AdmissionError::Unauthenticated => "UNAUTHENTICATED",
        AdmissionError::PermissionDenied => "PERMISSION_DENIED",
        AdmissionError::RateLimited => "RATE_LIMITED",
        AdmissionError::Source(ClaimError::AlreadyClaimed) => "SOURCE_ALREADY_CLAIMED",
        _ => "ADMISSION_FAILED",
    }
}

fn status_to_admission_error(status: Status) -> AdmissionError {
    match status.code() {
        tonic::Code::Unauthenticated => AdmissionError::Unauthenticated,
        tonic::Code::PermissionDenied => AdmissionError::PermissionDenied,
        tonic::Code::ResourceExhausted => AdmissionError::RateLimited,
        _ => AdmissionError::CoordinatorUnavailable,
    }
}

/// Extracts the host from `scheme://host:port` without pulling in a URL crate.
fn endpoint_host(endpoint: &str) -> Option<String> {
    let rest = endpoint
        .split_once("://")
        .map_or(endpoint, |(_, rest)| rest);
    let authority = rest.split('/').next()?;
    let host = match authority.rsplit_once(':') {
        Some((host, port)) if !port.contains(']') => host,
        _ => authority,
    };
    let host = host.trim_start_matches('[').trim_end_matches(']');
    (!host.is_empty()).then(|| host.to_owned())
}

fn install_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}
