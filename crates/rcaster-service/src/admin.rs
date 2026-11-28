use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    io::{self, Write as _},
    sync::Arc,
    time::Duration,
    time::SystemTime,
    time::UNIX_EPOCH,
};

use futures_util::{SinkExt, StreamExt};
use rcaster_core::{
    account::{
        Mountpoint, MountpointStrConfig, SourceExpectation, User, UserRole, valid_new_mountpoint,
        valid_new_username,
    },
    ntrip::validate_mountpoint,
};
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        handshake::derive_accept_key,
        protocol::{Role, WebSocketConfig},
    },
};

use crate::{
    account_auth::{
        PasswordValidationError, hash_password, validate_new_password, validate_upload_password,
    },
    account_directory::{AccountDirectory, AccountDirectoryError},
    admin_auth::{
        self, ADMIN_SESSION_COOKIE_HTTP, ADMIN_SESSION_COOKIE_TLS, ADMIN_SESSION_TTL_S,
        AdminAuthError, AdminAuthKind, AdminIdentity, LoginLimiter, admin_session_cookie,
    },
    audit::{AuditEvent, AuditLog},
    auth::AuthConcurrencyLimiter,
    cluster_runtime::SharedClusterRuntime,
    connections::ConnectionController,
    coordinator_grpc::{GrpcClientTls, GrpcServerTls, proto::RelayHealthRequest},
    health::HealthState,
    hub::MountpointHub,
    maintenance,
    ntrip_tls::validate_ntrip_tls_material,
    operations::OperationManager,
    pki_enrollment::{EnrollmentState, list_requests, load_request, replace_request},
    pki_http::PkiAdminState,
    pki_revocation::{load_crl, load_node_certificate, revoke_node},
    pki_rotation::{RotationPhase, begin_rotation, load_rotation_state, transition_rotation},
    proxy_protocol::{ProxyProtocolConfig, forwarded_client_ip, resolve_client_ip},
    relay::RelayManager,
    relay_grpc::RelayGrpcClient,
    source_claim::SourceAdmissionSummary,
    tls_reload::ReloadableTlsConfig,
    upgrade::UpgradeManager,
    web_security::{
        RequestScheme, current_request_scheme, scope_request_scheme,
        websocket_origin_allowed_for_request,
    },
};

#[derive(Clone)]
pub struct AdminState {
    pub cluster_id: String,
    pub caster_id: String,
    pub node_role: Option<&'static str>,
    pub token: String,
    pub ready: Arc<HealthState>,
    pub hub: Arc<MountpointHub>,
    pub runtime: Option<SharedClusterRuntime>,
    pub relays: Option<Arc<RelayManager>>,
    pub near_mountpoint: Option<String>,
    pub accounts: AccountDirectory,
    pub relay_tls: Option<GrpcClientTls>,
    pub upgrades: Option<UpgradeManager>,
    pub proxy_protocol: Option<ProxyProtocolConfig>,
    pub trusted_http_proxy: Option<ProxyProtocolConfig>,
    pub maintenance_state: Option<std::path::PathBuf>,
    pub listener_tls: Option<ReloadableTlsConfig>,
    pub config_revision_retention: usize,
    pub login_limiter: LoginLimiter,
    pub audit: AuditLog,
    pub websockets: WebSocketLimiter,
    pub connections: Arc<ConnectionController>,
    pub auth_limiter: AuthConcurrencyLimiter,
    pub pki_admin: Option<PkiAdminState>,
}

#[derive(Clone, Default)]
pub struct WebSocketLimiter {
    inner: Arc<WebSocketLimitInner>,
}

#[derive(Default)]
struct WebSocketLimitInner {
    total: AtomicUsize,
    next_id: AtomicUsize,
    by_actor: Mutex<BTreeMap<String, usize>>,
    by_mountpoint: Mutex<BTreeMap<usize, (String, tokio::sync::watch::Sender<bool>)>>,
}

pub struct WebSocketSlot {
    id: usize,
    limiter: WebSocketLimiter,
    actor: String,
    cancelled: tokio::sync::watch::Receiver<bool>,
}

impl WebSocketLimiter {
    pub fn acquire(&self, actor: &str, mountpoint: &str) -> Option<WebSocketSlot> {
        let id = self.inner.next_id.fetch_add(1, Ordering::AcqRel);
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let mut by_actor = self
            .inner
            .by_actor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.inner.total.load(Ordering::Acquire) >= 4
            || by_actor.get(actor).copied().unwrap_or_default() >= 4
        {
            return None;
        }
        self.inner.total.fetch_add(1, Ordering::AcqRel);
        *by_actor.entry(actor.to_owned()).or_default() += 1;
        self.inner
            .by_mountpoint
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id, (mountpoint.to_owned(), cancel_tx));
        Some(WebSocketSlot {
            id,
            limiter: self.clone(),
            actor: actor.to_owned(),
            cancelled: cancel_rx,
        })
    }

    pub fn cancel_mountpoint(&self, mountpoint: &str) -> usize {
        let senders = self
            .inner
            .by_mountpoint
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .filter(|(mount, _)| mount == mountpoint)
            .map(|(_, sender)| sender.clone())
            .collect::<Vec<_>>();
        for sender in &senders {
            sender.send_replace(true);
        }
        senders.len()
    }
}

impl Drop for WebSocketSlot {
    fn drop(&mut self) {
        self.limiter.inner.total.fetch_sub(1, Ordering::AcqRel);
        let mut by_actor = self
            .limiter
            .inner
            .by_actor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = by_actor.get_mut(&self.actor) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                by_actor.remove(&self.actor);
            }
        }
        self.limiter
            .inner
            .by_mountpoint
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.id);
    }
}

impl WebSocketSlot {
    async fn cancelled(&mut self) {
        while !*self.cancelled.borrow() {
            if self.cancelled.changed().await.is_err() {
                return;
            }
        }
    }
}

#[derive(Clone, Debug)]
enum Access {
    Service,
    Admin(AdminIdentity),
}

tokio::task_local! {
    static REQUEST_ID: String;
}

pub async fn serve_admin_mtls<F>(
    listener: TcpListener,
    tls: GrpcServerTls,
    state: AdminState,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let tls = ReloadableTlsConfig::from_pem_mtls_with_client_crl_and_ocsp(
        &tls.certificate_pem,
        &tls.private_key_pem,
        &tls.client_ca_pem,
        tls.client_crl_pem.as_deref(),
        tls.server_ocsp_der.as_deref(),
    )?;
    serve_admin_mtls_reloadable(listener, tls, state, shutdown).await
}

pub async fn serve_admin_mtls_reloadable<F>(
    listener: TcpListener,
    tls: ReloadableTlsConfig,
    state: AdminState,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let connection_limiter = crate::session_limit::ConnectionLimiter::with_accept_rate(64, 64)
        .expect("valid admin listener budget");
    let mut shutdown = Box::pin(shutdown);
    loop {
        let accepted = tokio::select! {
            _ = &mut shutdown => return Ok(()),
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(error) if crate::ntrip_server::is_transient_accept_error(&error) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
                Err(error) => return Err(error),
            },
        };
        if !connection_limiter.try_accept() {
            continue;
        }
        let Some(connection_slot) = connection_limiter.acquire() else {
            continue;
        };
        let acceptor = tls.current();
        let state = state.clone();
        tokio::spawn(async move {
            let _connection_slot = connection_slot;
            let (mut stream, peer) = accepted;
            let Ok(source_ip) =
                resolve_client_ip(&mut stream, peer.ip(), state.proxy_protocol.as_ref()).await
            else {
                return;
            };
            let acceptor = TlsAcceptor::from(acceptor);
            let Ok(Ok(mut stream)) = timeout(Duration::from_secs(5), acceptor.accept(stream)).await
            else {
                return;
            };
            let request_id = random_request_id();
            let Ok(response) = REQUEST_ID
                .scope(
                    request_id,
                    scope_request_scheme(
                        RequestScheme::Https,
                        handle(&mut stream, &state, Some(source_ip)),
                    ),
                )
                .await
            else {
                return;
            };
            let _ = stream.write_all(&response).await;
        });
    }
}

pub async fn serve_admin_plain_reloadable<F>(
    listener: TcpListener,
    state: AdminState,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let connection_limiter = crate::session_limit::ConnectionLimiter::with_accept_rate(64, 64)
        .expect("valid admin listener budget");
    let mut shutdown = Box::pin(shutdown);
    loop {
        let accepted = tokio::select! {
            _ = &mut shutdown => return Ok(()),
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(error) if crate::ntrip_server::is_transient_accept_error(&error) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
                Err(error) => return Err(error),
            },
        };
        if !connection_limiter.try_accept() {
            continue;
        }
        let Some(connection_slot) = connection_limiter.acquire() else {
            continue;
        };
        let state = state.clone();
        tokio::spawn(async move {
            let _connection_slot = connection_slot;
            let (mut stream, peer) = accepted;
            let Ok(source_ip) =
                resolve_client_ip(&mut stream, peer.ip(), state.proxy_protocol.as_ref()).await
            else {
                return;
            };
            let request_id = random_request_id();
            let Ok(response) = REQUEST_ID
                .scope(
                    request_id,
                    scope_request_scheme(
                        RequestScheme::Http,
                        handle(&mut stream, &state, Some(source_ip)),
                    ),
                )
                .await
            else {
                return;
            };
            let _ = stream.write_all(&response).await;
        });
    }
}

async fn handle<S>(
    stream: &mut S,
    state: &AdminState,
    source_ip: Option<std::net::IpAddr>,
) -> io::Result<Vec<u8>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let request = match read_admin_request(stream).await {
        Ok(request) => request,
        Err(status) => {
            return Ok(response(
                status,
                json!({"code":"BAD_REQUEST","message":"invalid or oversized admin request"}),
            ));
        }
    };
    let request = String::from_utf8_lossy(&request);
    let (head, body) = request.split_once("\r\n\r\n").unwrap_or((&request, ""));
    let mut lines = head.lines();
    let Some(first) = lines.next() else {
        return Ok(response(
            400,
            json!({"code":"BAD_REQUEST","message":"missing request"}),
        ));
    };
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let path = parts.next().unwrap_or_default();
    let (path, query) = path.split_once('?').unwrap_or((path, ""));
    let query = parse_query(query);
    let headers = lines.collect::<Vec<_>>();
    let source_ip = source_ip.map(|peer_ip| {
        forwarded_client_ip(
            peer_ip,
            header(&headers, "x-forwarded-for"),
            state.trusted_http_proxy.as_ref(),
        )
    });
    if method == "GET" && matches!(path, "/admin" | "/admin/") {
        return Ok(html_response(ADMIN_HTML));
    }
    if method == "GET" && path == "/admin/app.js" {
        return Ok(javascript_response(ADMIN_JS));
    }
    if method == "GET" && path == "/admin/v1/ws" {
        return serve_admin_websocket(stream, state, &headers, &query).await;
    }
    if method == "POST" && path == "/admin/v1/auth/login" {
        let Ok(body) = serde_json::from_str::<Value>(body) else {
            return Ok(response(
                400,
                json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
            ));
        };
        let (Some(username), Some(password)) = (
            body.get("username").and_then(Value::as_str),
            body.get("password").and_then(Value::as_str),
        ) else {
            return Ok(response(
                400,
                json!({"code":"BAD_REQUEST","message":"username and password are required"}),
            ));
        };
        if !admin_auth::valid_login_username(username) {
            return Ok(response(
                400,
                json!({"code":"BAD_REQUEST","message":"username is invalid"}),
            ));
        }
        let ip_key = format!(
            "ip:{}",
            source_ip.map(|ip| ip.to_string()).unwrap_or_default()
        );
        let user_key = format!("user:{username}");
        if let Some(retry_after) = state
            .login_limiter
            .retry_after_cluster(state.runtime.as_ref(), &ip_key)
            .await
        {
            return Ok(response_with_headers(
                429,
                json!({"code":"RATE_LIMITED","message":"too many login attempts"}),
                &[("Retry-After", retry_after.to_string())],
            ));
        }
        let issued = match admin_auth::login(
            &state.accounts,
            &state.auth_limiter,
            username,
            password,
        )
        .await
        {
            Ok(issued) => {
                state
                    .login_limiter
                    .success_cluster(state.runtime.as_ref(), &ip_key)
                    .await;
                state
                    .login_limiter
                    .success_cluster(state.runtime.as_ref(), &user_key)
                    .await;
                audit(
                    state,
                    source_ip,
                    username,
                    "auth.login",
                    "administrator session",
                    "success",
                    json!({}),
                );
                issued
            }
            Err(AdminAuthError::Invalid) => {
                let mut retry_after = state
                    .login_limiter
                    .failure_cluster(state.runtime.as_ref(), &user_key)
                    .await;
                if retry_after.is_none() {
                    retry_after = state
                        .login_limiter
                        .failure_cluster(state.runtime.as_ref(), &ip_key)
                        .await;
                }
                if let Some(retry_after) = retry_after {
                    audit(
                        state,
                        source_ip,
                        username,
                        "auth.login",
                        "administrator session",
                        "locked",
                        json!({}),
                    );
                    return Ok(response_with_headers(
                        429,
                        json!({"code":"RATE_LIMITED","message":"administrator login locked"}),
                        &[("Retry-After", retry_after.to_string())],
                    ));
                }
                audit(
                    state,
                    source_ip,
                    username,
                    "auth.login",
                    "administrator session",
                    "failure",
                    json!({}),
                );
                return Ok(response(
                    401,
                    json!({"code":"UNAUTHENTICATED","message":"invalid administrator credentials"}),
                ));
            }
            Err(_) => {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"administrator authentication unavailable"}),
                ));
            }
        };
        let cookie = session_cookie(&issued.cookie_value, ADMIN_SESSION_TTL_S);
        return Ok(response_with_headers(
            200,
            json!({
                "user_id": issued.identity.user_id,
                "username": issued.identity.username,
                "csrf_token": issued.identity.csrf_token,
                "expires_at": issued.expires_at,
            }),
            &[("Set-Cookie", cookie)],
        ));
    }
    let bearer = header(&headers, "authorization")
        .and_then(|value| value.strip_prefix("Bearer "))
        .filter(|value| !value.is_empty());
    let access = if bearer.is_some_and(|token| {
        token.len() == state.token.len()
            && bool::from(token.as_bytes().ct_eq(state.token.as_bytes()))
    }) {
        Access::Service
    } else {
        let cookie_name = admin_session_cookie(current_request_scheme());
        let cookie = header(&headers, "cookie").and_then(|value| {
            value.split(';').find_map(|part| {
                let (name, value) = part.trim().split_once('=')?;
                (name == cookie_name).then_some(value)
            })
        });
        match admin_auth::authenticate(&state.accounts, bearer, cookie).await {
            Ok(identity) => Access::Admin(identity),
            Err(AdminAuthError::Invalid) => {
                return Ok(response(
                    401,
                    json!({"code":"UNAUTHENTICATED","message":"invalid administrator session"}),
                ));
            }
            Err(_) => {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"administrator authentication unavailable"}),
                ));
            }
        }
    };
    if let Access::Admin(identity) = &access {
        let required = if method == "GET" {
            &["admin:read"][..]
        } else if path.starts_with("/admin/v1/upgrades") {
            &["upgrade:write"][..]
        } else if path.starts_with("/admin/v1/operations") {
            &["admin:write", "operations:write"][..]
        } else if path.starts_with("/admin/v1/pki/issuing-ca/rotate/") {
            &["cluster:pki_rotate"][..]
        } else if path.starts_with("/admin/v1/pki/") {
            &["cluster:pki"][..]
        } else {
            &["admin:write"][..]
        };
        if !required
            .iter()
            .all(|required| identity.scopes.iter().any(|scope| scope == required))
        {
            return Ok(response(
                403,
                json!({"code":"FORBIDDEN","message":"missing API token scope"}),
            ));
        }
    }
    if let Access::Admin(identity) = &access
        && identity.kind == AdminAuthKind::Session
        && method != "GET"
    {
        let Some(supplied) = header(&headers, "x-csrf-token") else {
            return Ok(response(
                403,
                json!({"code":"CSRF_REQUIRED","message":"X-CSRF-Token required"}),
            ));
        };
        let expected = identity.csrf_token.as_deref().unwrap_or_default();
        if supplied.len() != expected.len()
            || !bool::from(supplied.as_bytes().ct_eq(expected.as_bytes()))
        {
            return Ok(response(
                403,
                json!({"code":"CSRF_INVALID","message":"invalid CSRF token"}),
            ));
        }
    }
    if method != "GET" && matches!(&access, Access::Service) {
        return Ok(response(
            403,
            json!({"code":"FORBIDDEN","message":"service token is read-only"}),
        ));
    }
    if path.starts_with("/admin/v1/pki/join-requests") {
        return handle_pki_join_requests(state, &access, method, path, body).await;
    }
    if path == "/admin/v1/pki/ntrip-tls/import" {
        return handle_ntrip_tls_import(state, &access, method, body).await;
    }
    if path.starts_with("/admin/v1/pki/nodes/") || path == "/admin/v1/pki/crl" {
        return handle_pki_node_control(state, &access, method, path, body).await;
    }
    if path == "/admin/v1/pki/rotation" || path.starts_with("/admin/v1/pki/issuing-ca/rotate/") {
        return handle_pki_rotation(state, &access, method, path, body).await;
    }
    if state.runtime.is_none()
        && matches!(method, "POST" | "PATCH")
        && path == "/admin/v1/blacklist"
    {
        let Ok(body) = serde_json::from_str::<Value>(body) else {
            return Ok(response(
                400,
                json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
            ));
        };
        let Some(quota) = body
            .get("quota")
            .and_then(Value::as_i64)
            .and_then(|quota| i32::try_from(quota).ok())
        else {
            return Ok(response(
                400,
                json!({"code":"BAD_REQUEST","message":"invalid quota"}),
            ));
        };
        let rule = crate::blacklist::BlacklistRule {
            schema_version: 1,
            mod_revision: 0,
            id: body
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            cidr: body
                .get("cidr")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            quota,
            enabled: body.get("enabled").and_then(Value::as_bool).unwrap_or(true),
            description: body
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            updated_at: String::new(),
        };
        let expected = header(&headers, "if-match").and_then(parse_revision);
        return match state.accounts.put_blacklist_rule(&rule, expected).await {
            Ok(revision) => {
                audit(
                    state,
                    source_ip,
                    access_actor(&access),
                    "blacklist.upsert",
                    &rule.id,
                    "success",
                    json!({"cidr": rule.cidr, "quota": rule.quota}),
                );
                Ok(response(
                    if method == "POST" { 201 } else { 200 },
                    json!({"revision": revision}),
                ))
            }
            Err(error) => {
                audit(
                    state,
                    source_ip,
                    access_actor(&access),
                    "blacklist.upsert",
                    &rule.id,
                    "failure",
                    json!({"error": error.to_string()}),
                );
                Ok(blacklist_directory_error_response(error))
            }
        };
    }
    if state.runtime.is_none() && method == "DELETE" && path.starts_with("/admin/v1/blacklist/") {
        let id = &path["/admin/v1/blacklist/".len()..];
        let Some(revision) = header(&headers, "if-match").and_then(parse_revision) else {
            return Ok(response(
                428,
                json!({"code":"PRECONDITION_REQUIRED","message":"If-Match required"}),
            ));
        };
        return match state.accounts.delete_blacklist_rule(id, revision).await {
            Ok(()) => {
                audit(
                    state,
                    source_ip,
                    access_actor(&access),
                    "blacklist.delete",
                    id,
                    "success",
                    json!({}),
                );
                Ok(response(204, Value::Null))
            }
            Err(error) => {
                audit(
                    state,
                    source_ip,
                    access_actor(&access),
                    "blacklist.delete",
                    id,
                    "failure",
                    json!({"error": error.to_string()}),
                );
                Ok(blacklist_directory_error_response(error))
            }
        };
    }
    if state.runtime.is_none()
        && let Some(result) =
            standalone_account_write(state, &access, source_ip, method, path, &headers, body).await
    {
        return Ok(result);
    }
    if state.runtime.is_none() && method == "POST" && path == "/admin/v1/maintenance" {
        let Ok(body) = serde_json::from_str::<Value>(body) else {
            return Ok(response(
                400,
                json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
            ));
        };
        let Some(maintenance) = body.get("maintenance").and_then(Value::as_bool) else {
            return Ok(response(
                400,
                json!({"code":"BAD_REQUEST","message":"maintenance must be a boolean"}),
            ));
        };
        if let Some(path) = &state.maintenance_state
            && let Err(error) = maintenance::save(path, maintenance)
        {
            return Ok(response(
                503,
                json!({
                    "code":"UNAVAILABLE",
                    "message":format!("maintenance state cannot be persisted: {error}"),
                }),
            ));
        }
        state.ready.set_maintenance(maintenance);
        audit(
            state,
            source_ip,
            access_actor(&access),
            "node.maintenance",
            &state.caster_id,
            "success",
            json!({"maintenance": maintenance}),
        );
        return Ok(response(
            200,
            json!({
                "caster_id": state.caster_id,
                "maintenance": maintenance,
                "ready": state.ready.is_ready(),
            }),
        ));
    }
    if method != "GET" {
        if path == "/admin/v1/auth/logout" {
            if let Access::Admin(identity) = &access {
                let _ = admin_auth::logout(&state.accounts, identity).await;
                audit(
                    state,
                    source_ip,
                    &identity.username,
                    "auth.logout",
                    "administrator session",
                    "success",
                    json!({}),
                );
            }
            return Ok(response_with_headers(
                204,
                Value::Null,
                &[
                    (
                        "Set-Cookie",
                        session_cookie_named(ADMIN_SESSION_COOKIE_HTTP, "", 0),
                    ),
                    (
                        "Set-Cookie",
                        session_cookie_named(ADMIN_SESSION_COOKIE_TLS, "", 0),
                    ),
                ],
            ));
        }
        if matches!(method, "POST" | "DELETE") && path.starts_with("/admin/v1/api-tokens") {
            let Access::Admin(identity) = &access else {
                return Ok(response(
                    403,
                    json!({"code":"FORBIDDEN","message":"administrator account required"}),
                ));
            };
            if method == "POST" && path == "/admin/v1/api-tokens" {
                let Ok(body) = serde_json::from_str::<Value>(body) else {
                    return Ok(response(
                        400,
                        json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
                    ));
                };
                let name = body
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|name| !name.is_empty())
                    .unwrap_or("API token");
                let scopes = body
                    .get("scopes")
                    .and_then(Value::as_array)
                    .map(|scopes| {
                        scopes
                            .iter()
                            .filter_map(Value::as_str)
                            .map(str::to_owned)
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_else(|| {
                        vec![
                            "admin:read".to_owned(),
                            "admin:write".to_owned(),
                            "operations:write".to_owned(),
                        ]
                    });
                let expires_in_s = body
                    .get("expires_in_s")
                    .and_then(Value::as_u64)
                    .filter(|seconds| *seconds > 0 && *seconds <= 31_536_000);
                return Ok(
                    match admin_auth::create_api_token(
                        &state.accounts,
                        identity,
                        name,
                        scopes,
                        expires_in_s,
                    )
                    .await
                    {
                        Ok((token, view)) => {
                            audit(
                                state,
                                source_ip,
                                &identity.username,
                                "api_token.create",
                                &view.token_id,
                                "success",
                                json!({"name": view.name}),
                            );
                            response(
                                201,
                                json!({
                                    "token": token,
                                    "token_id": view.token_id,
                                    "name": view.name,
                                    "scopes": view.scopes,
                                    "expires_at": view.expires_at,
                                }),
                            )
                        }
                        Err(AdminAuthError::Invalid) => response(
                            403,
                            json!({"code":"TOKEN_SCOPE_FORBIDDEN","message":"API token scopes exceed caller privileges"}),
                        ),
                        Err(_) => response(
                            503,
                            json!({"code":"UNAVAILABLE","message":"API token store unavailable"}),
                        ),
                    },
                );
            }
            if method == "DELETE" && path.starts_with("/admin/v1/api-tokens/") {
                let token_id = &path["/admin/v1/api-tokens/".len()..];
                return Ok(
                    match admin_auth::delete_api_token(&state.accounts, token_id).await {
                        Ok(()) => {
                            audit(
                                state,
                                source_ip,
                                &identity.username,
                                "api_token.delete",
                                token_id,
                                "success",
                                json!({}),
                            );
                            response(204, Value::Null)
                        }
                        Err(AdminAuthError::NotFound) => response(
                            404,
                            json!({"code":"NOT_FOUND","message":"API token not found"}),
                        ),
                        Err(_) => response(
                            503,
                            json!({"code":"UNAVAILABLE","message":"API token store unavailable"}),
                        ),
                    },
                );
            }
        }
        if state.runtime.is_none() && method == "DELETE" && path.starts_with("/admin/v1/sources/") {
            let mountpoint = &path["/admin/v1/sources/".len()..];
            if state.hub.source_profile(mountpoint).is_none() {
                return Ok(response(
                    404,
                    json!({"code":"NOT_FOUND","message":"source not found"}),
                ));
            }
            if !state.connections.cancel_source(mountpoint) {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"source connection not found"}),
                ));
            }
            audit(
                state,
                source_ip,
                access_actor(&access),
                "source.disconnect",
                mountpoint,
                "accepted",
                json!({"caster_id": state.caster_id}),
            );
            return Ok(response(202, json!({"status":"accepted"})));
        }
        if state.runtime.is_none() && method == "DELETE" && path.starts_with("/admin/v1/sessions/")
        {
            let session_id = &path["/admin/v1/sessions/".len()..];
            if !state.connections.cancel_session(session_id) {
                return Ok(response(
                    404,
                    json!({"code":"NOT_FOUND","message":"session not found"}),
                ));
            }
            audit(
                state,
                source_ip,
                access_actor(&access),
                "session.disconnect",
                session_id,
                "accepted",
                json!({"caster_id": state.caster_id}),
            );
            return Ok(response(202, json!({"status":"accepted"})));
        }
        if method == "GET" && path == "/admin/v1/near/mountpoint" && state.runtime.is_none() {
            return Ok(response(
                200,
                json!({
                    "mountpoint": state.near_mountpoint,
                    "generation": null,
                    "revision": null,
                    "mode": "standalone",
                }),
            ));
        }
        let Some(runtime) = &state.runtime else {
            return Ok(response(
                503,
                json!({"code":"UNAVAILABLE","message":"cluster runtime unavailable"}),
            ));
        };
        if method == "POST" && path == "/admin/v1/config/reload" {
            return Ok(match runtime.reload_config().await {
                Ok(snapshot) => {
                    let pruned = runtime
                        .prune_config_revisions(state.config_revision_retention)
                        .await
                        .unwrap_or_default();
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "config.reload",
                        "caster config",
                        "success",
                        json!({
                            "generation": snapshot.config.generation,
                            "revision": snapshot.revision,
                            "pruned_revisions": pruned,
                        }),
                    );
                    response(
                        200,
                        json!({
                            "generation": snapshot.config.generation,
                            "revision": snapshot.revision,
                        }),
                    )
                }
                Err(_) => response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"config reload failed"}),
                ),
            });
        }
        if method == "POST" && path == "/admin/v1/maintenance" {
            let Ok(body) = serde_json::from_str::<Value>(body) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
                ));
            };
            let Some(maintenance) = body.get("maintenance").and_then(Value::as_bool) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"maintenance must be a boolean"}),
                ));
            };
            let previous = state.ready.is_maintenance();
            if let Some(runtime) = &state.runtime
                && runtime.set_maintenance(maintenance).await.is_err()
            {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"maintenance state unavailable"}),
                ));
            }
            if let Some(path) = &state.maintenance_state
                && let Err(error) = maintenance::save(path, maintenance)
            {
                if let Some(runtime) = &state.runtime {
                    let _ = runtime.set_maintenance(previous).await;
                }
                return Ok(response(
                    503,
                    json!({
                        "code":"UNAVAILABLE",
                        "message":format!("maintenance state cannot be persisted: {error}"),
                    }),
                ));
            }
            state.ready.set_maintenance(maintenance);
            audit(
                state,
                source_ip,
                access_actor(&access),
                "node.maintenance",
                &state.caster_id,
                "success",
                json!({"maintenance": maintenance}),
            );
            return Ok(response(
                200,
                json!({
                    "caster_id": state.caster_id,
                    "maintenance": maintenance,
                    "ready": state.ready.is_ready(),
                }),
            ));
        }
        if path == "/admin/v1/near/mountpoint" {
            let Some(runtime) = &state.runtime else {
                if method == "GET" {
                    return Ok(response(
                        200,
                        json!({
                            "mountpoint": state.near_mountpoint,
                            "generation": null,
                            "revision": null,
                            "mode": "standalone",
                        }),
                    ));
                }
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"cluster runtime unavailable"}),
                ));
            };
            if method == "GET" {
                let Some(snapshot) = runtime.config_snapshot().await else {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"config unavailable"}),
                    ));
                };
                return Ok(response(
                    200,
                    json!({
                        "mountpoint": snapshot.config.near_mountpoint,
                        "generation": snapshot.config.generation,
                        "revision": snapshot.revision,
                    }),
                ));
            }
            if method == "PUT" {
                let Ok(body) = serde_json::from_str::<Value>(body) else {
                    return Ok(response(
                        400,
                        json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
                    ));
                };
                let Some(mountpoint) = body.get("mountpoint").and_then(Value::as_str) else {
                    return Ok(response(
                        400,
                        json!({"code":"BAD_REQUEST","message":"mountpoint is required"}),
                    ));
                };
                if validate_mountpoint(mountpoint).is_err() {
                    return Ok(response(
                        400,
                        json!({"code":"BAD_REQUEST","message":"invalid mountpoint"}),
                    ));
                }
                if state.accounts.snapshot().mountpoint(mountpoint).is_some() {
                    return Ok(response(
                        409,
                        json!({
                            "code":"MOUNTPOINT_CONFLICT",
                            "message":"NEAR name conflicts with an existing mountpoint"
                        }),
                    ));
                }
                let Some(snapshot) = runtime.config_snapshot().await else {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"config unavailable"}),
                    ));
                };
                if snapshot.config.near_mountpoint == mountpoint {
                    return Ok(response(
                        200,
                        json!({
                            "mountpoint": snapshot.config.near_mountpoint,
                            "generation": snapshot.config.generation,
                            "revision": snapshot.revision,
                            "unchanged": true,
                        }),
                    ));
                }
                let mut config = snapshot.config;
                config.generation = config.generation.saturating_add(1);
                config.near_mountpoint = mountpoint.to_owned();
                return Ok(match runtime.publish_config(config).await {
                    Ok(snapshot) => {
                        audit(
                            state,
                            source_ip,
                            access_actor(&access),
                            "near.mountpoint.update",
                            mountpoint,
                            "success",
                            json!({
                                "generation": snapshot.config.generation,
                                "revision": snapshot.revision,
                            }),
                        );
                        response(
                            200,
                            json!({
                                "mountpoint": snapshot.config.near_mountpoint,
                                "generation": snapshot.config.generation,
                                "revision": snapshot.revision,
                            }),
                        )
                    }
                    Err(error) => response(
                        409,
                        json!({"code":"CONFIG_CONFLICT","message":error.to_string()}),
                    ),
                });
            }
            return Ok(response(405, json!({"code":"METHOD_NOT_ALLOWED"})));
        }
        if matches!(method, "PUT") && path == "/admin/v1/config"
            || method == "POST" && path == "/admin/v1/config/apply"
        {
            let Ok(config) = serde_json::from_str::<crate::config::CasterConfig>(body) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid Caster Config"}),
                ));
            };
            if config.schema_version != 1
                || !config.near_mountpoint_is_valid()
                || !config.source_health.is_valid()
                || config.limits.max_source_bitrate_bps == 0
                || config.limits.max_sources == 0
                || config.limits.max_validating_sources == 0
                || config.limits.max_subscribers == 0
                || config.limits.max_subscribers_per_source == 0
            {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid Caster Config values"}),
                ));
            }
            return Ok(match runtime.publish_config(config.clone()).await {
                Ok(snapshot) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "config.apply",
                        "caster config",
                        "success",
                        json!({
                            "generation": snapshot.config.generation,
                            "revision": snapshot.revision,
                        }),
                    );
                    response(
                        200,
                        json!({
                            "generation": snapshot.config.generation,
                            "revision": snapshot.revision,
                        }),
                    )
                }
                Err(error) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "config.apply",
                        "caster config",
                        "failure",
                        json!({"error": error.to_string()}),
                    );
                    response(
                        409,
                        json!({"code":"CONFIG_CONFLICT","message":error.to_string()}),
                    )
                }
            });
        }
        if method == "POST" && path == "/admin/v1/operations/preview" {
            let Ok(body) = serde_json::from_str::<Value>(body) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
                ));
            };
            return Ok(match operation_preview(state, runtime, &body).await {
                Ok(value) => response(200, value),
                Err((status, message)) => response(
                    status,
                    json!({"code":"INVALID_OPERATION","message":message}),
                ),
            });
        }
        if method == "POST" && path == "/admin/v1/operations" {
            let Ok(body) = serde_json::from_str::<Value>(body) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
                ));
            };
            let action = body
                .get("action")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if action != "config.rollback" {
                let manager = OperationManager::new(
                    runtime.clone(),
                    state.accounts.clone(),
                    state.cluster_id.clone(),
                    state.caster_id.clone(),
                    Some(Arc::clone(&state.ready)),
                )
                .with_connections(Arc::clone(&state.connections));
                return Ok(
                    match manager
                        .start(
                            &body,
                            upgrade_actor(&access).to_owned(),
                            REQUEST_ID
                                .try_with(Clone::clone)
                                .unwrap_or_else(|_| random_request_id()),
                        )
                        .await
                    {
                        Ok(operation) => {
                            audit(
                                state,
                                source_ip,
                                access_actor(&access),
                                "operation.create",
                                operation["operation_id"].as_str().unwrap_or("operation"),
                                "accepted",
                                json!({"action": action}),
                            );
                            response(202, operation)
                        }
                        Err((status, message)) => response(
                            status,
                            json!({"code":"INVALID_OPERATION","message":message}),
                        ),
                    },
                );
            }
            let preview = match operation_preview(state, runtime, &body).await {
                Ok(value) => value,
                Err((status, message)) => {
                    return Ok(response(
                        status,
                        json!({"code":"INVALID_OPERATION","message":message}),
                    ));
                }
            };
            let target_generation = preview["target_generation"].as_u64().unwrap_or_default();
            let operation_id = random_request_id();
            let key = format!(
                "/rcaster/{}/runtime/operations/{operation_id}",
                state.cluster_id
            );
            let target = runtime
                .config_revisions(500)
                .await
                .unwrap_or_default()
                .into_iter()
                .find(|revision| revision.config.generation == target_generation);
            let Some(target) = target else {
                return Ok(response(
                    404,
                    json!({"code":"NOT_FOUND","message":"target config revision not found"}),
                ));
            };
            let mut config = target.config;
            config.generation = runtime
                .config_snapshot()
                .await
                .map(|snapshot| snapshot.config.generation.saturating_add(1))
                .unwrap_or(1);
            let result = runtime.publish_config(config).await;
            if result.is_ok() {
                let _ = runtime
                    .prune_config_revisions(state.config_revision_retention)
                    .await;
            }
            let status = if result.is_ok() {
                "SUCCEEDED"
            } else {
                "FAILED"
            };
            let operation = json!({
                "schema_version": 1,
                "operation_id": operation_id,
                "type": "config.rollback",
                "status": status,
                "created_by": upgrade_actor(&access),
                "request_id": REQUEST_ID
                    .try_with(Clone::clone)
                    .unwrap_or_else(|_| random_request_id()),
                "target_generation": target_generation,
                "config_generation": result.as_ref().ok().map(|snapshot| snapshot.config.generation),
                "config_revision": result.as_ref().ok().map(|snapshot| snapshot.revision),
                "error": result.as_ref().err().map(ToString::to_string),
                "created_at": now_timestamp(),
                "updated_at": now_timestamp(),
            });
            let _ = state
                .accounts
                .etcd_put(
                    &key,
                    serde_json::to_vec(&operation).unwrap_or_default(),
                    None,
                )
                .await;
            audit(
                state,
                source_ip,
                access_actor(&access),
                "operation.create",
                &operation_id,
                status,
                json!({"type": "config.rollback", "target_generation": target_generation}),
            );
            return Ok(response(if result.is_ok() { 202 } else { 503 }, operation));
        }
        if method == "POST"
            && path.starts_with("/admin/v1/operations/")
            && (path.ends_with("/cancel") || path.ends_with("/retry"))
        {
            let control = if path.ends_with("/retry") {
                "retry"
            } else {
                "cancel"
            };
            let suffix = format!("/{control}");
            let Some(operation_id) = strip_path_segment(path, "/admin/v1/operations/", &suffix)
            else {
                return Ok(response(404, json!({"code":"NOT_FOUND"})));
            };
            let key = format!(
                "/rcaster/{}/runtime/operations/{operation_id}",
                state.cluster_id
            );
            let (value, revision) = match state.accounts.etcd_get(&key).await {
                Ok(Some(record)) => record,
                Ok(None) => {
                    return Ok(response(
                        404,
                        json!({"code":"NOT_FOUND","message":"operation not found"}),
                    ));
                }
                Err(_) => {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"operation store unavailable"}),
                    ));
                }
            };
            let Ok(mut operation) = serde_json::from_slice::<Value>(&value) else {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"operation record is corrupt"}),
                ));
            };
            if !operation_cancel_allowed(&access, &operation) {
                return Ok(response(
                    403,
                    json!({"code":"FORBIDDEN","message":"operation cancellation is not permitted"}),
                ));
            }
            if control == "retry" {
                let manager = OperationManager::new(
                    runtime.clone(),
                    state.accounts.clone(),
                    state.cluster_id.clone(),
                    state.caster_id.clone(),
                    Some(Arc::clone(&state.ready)),
                )
                .with_connections(Arc::clone(&state.connections));
                let result = manager.retry(operation_id).await;
                audit(
                    state,
                    source_ip,
                    access_actor(&access),
                    "operation.retry",
                    operation_id,
                    if result.is_ok() {
                        "accepted"
                    } else {
                        "failure"
                    },
                    json!({"revision": revision}),
                );
                return Ok(match result {
                    Ok(operation) => response(202, operation),
                    Err((status, message)) => response(
                        status,
                        json!({"code":"OPERATION_CONFLICT","message":message}),
                    ),
                });
            }
            if matches!(
                operation["status"].as_str(),
                Some("SUCCEEDED" | "PARTIAL" | "FAILED" | "CANCELED")
            ) {
                return Ok(response(
                    409,
                    json!({"code":"OPERATION_TERMINAL","message":"operation already completed"}),
                ));
            }
            operation["status"] = json!("CANCELED");
            operation["updated_at"] = json!(now_timestamp());
            let result = state
                .accounts
                .etcd_put_if_revision(
                    &key,
                    serde_json::to_vec(&operation).unwrap_or_default(),
                    revision,
                )
                .await;
            audit(
                state,
                source_ip,
                access_actor(&access),
                "operation.cancel",
                operation_id,
                if result.is_ok() {
                    "accepted"
                } else {
                    "failure"
                },
                json!({"revision": revision}),
            );
            return Ok(match result {
                Ok(true) => response(202, operation),
                Ok(false) => response(
                    409,
                    json!({"code":"OPERATION_CONFLICT","message":"operation changed concurrently"}),
                ),
                Err(_) => response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"operation store unavailable"}),
                ),
            });
        }
        if method == "POST" && matches!(path, "/admin/v1/upgrades/preview" | "/admin/v1/upgrades") {
            let Some(upgrades) = &state.upgrades else {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"upgrade controller unavailable"}),
                ));
            };
            let Ok(body) = serde_json::from_str::<Value>(body) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
                ));
            };
            let result = if path.ends_with("/preview") {
                upgrades.preview(&body).await
            } else {
                upgrades.start_as(&body, upgrade_actor(&access)).await
            };
            return Ok(match result {
                Ok(value) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        if path.ends_with("/preview") {
                            "upgrade.preview"
                        } else {
                            "upgrade.start"
                        },
                        value["operation_id"].as_str().unwrap_or("upgrade preview"),
                        "accepted",
                        json!({
                            "target_version": value["target_version"],
                            "status": value["status"],
                            "created_by": value["created_by"],
                            "approved_by": value["approved_by"],
                        }),
                    );
                    response(if path.ends_with("/preview") { 200 } else { 202 }, value)
                }
                Err(error) => response(
                    error.status(),
                    json!({"code":"UPGRADE_REJECTED","message":error.to_string()}),
                ),
            });
        }
        if method == "POST" && path.starts_with("/admin/v1/upgrades/") {
            let Some(upgrades) = &state.upgrades else {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"upgrade controller unavailable"}),
                ));
            };
            let operation_path = &path["/admin/v1/upgrades/".len()..];
            let (operation_id, action) =
                if let Some(operation_id) = operation_path.strip_suffix("/cancel") {
                    (operation_id, "cancel")
                } else if let Some(operation_id) = operation_path.strip_suffix("/approve") {
                    (operation_id, "approve")
                } else if let Some(operation_id) = operation_path.strip_suffix("/rollback") {
                    (operation_id, "rollback")
                } else {
                    return Ok(response(
                        404,
                        json!({"code":"NOT_FOUND","message":"upgrade route not found"}),
                    ));
                };
            let Ok(body) = serde_json::from_str::<Value>(body) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
                ));
            };
            let result = match action {
                "cancel" => upgrades.cancel(operation_id).await,
                "approve" => upgrades.approve(operation_id, upgrade_actor(&access)).await,
                _ => {
                    upgrades
                        .rollback_as(operation_id, &body, upgrade_actor(&access))
                        .await
                }
            };
            return Ok(match result {
                Ok(value) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        match action {
                            "cancel" => "upgrade.cancel",
                            "approve" => "upgrade.approve",
                            _ => "upgrade.rollback",
                        },
                        operation_id,
                        "accepted",
                        json!({
                            "status": value["status"],
                            "created_by": value["created_by"],
                            "approved_by": value["approved_by"],
                        }),
                    );
                    response(202, value)
                }
                Err(error) => response(
                    error.status(),
                    json!({"code":"UPGRADE_REJECTED","message":error.to_string()}),
                ),
            });
        }
        if method == "POST" && path.starts_with("/admin/v1/streams/") && path.ends_with("/monitor")
        {
            let Some(mountpoint) = strip_path_segment(path, "/admin/v1/streams/", "/monitor")
            else {
                return Ok(response(404, json!({"code":"NOT_FOUND"})));
            };
            if source(state, mountpoint).await.is_none() {
                return Ok(response(
                    404,
                    json!({"code":"NOT_FOUND","message":"stream not found"}),
                ));
            }
            audit(
                state,
                source_ip,
                access_actor(&access),
                "stream.monitor.create",
                mountpoint,
                "accepted",
                json!({}),
            );
            return Ok(response(
                201,
                json!({
                    "mountpoint": mountpoint,
                    "websocket": format!("/admin/v1/ws?mountpoint={mountpoint}"),
                }),
            ));
        }
        if method == "DELETE"
            && path.starts_with("/admin/v1/streams/")
            && path.ends_with("/monitor")
        {
            let Some(mountpoint) = strip_path_segment(path, "/admin/v1/streams/", "/monitor")
            else {
                return Ok(response(404, json!({"code":"NOT_FOUND"})));
            };
            let stopped = state.websockets.cancel_mountpoint(mountpoint);
            audit(
                state,
                source_ip,
                access_actor(&access),
                "stream.monitor.stop",
                mountpoint,
                "accepted",
                json!({"stopped": stopped}),
            );
            return Ok(response(
                202,
                json!({"status": "accepted", "stopped": stopped}),
            ));
        }
        if method == "DELETE" && path.starts_with("/admin/v1/sessions/") {
            if !state.connections.is_watch_healthy() {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"connection command watch is unavailable"}),
                ));
            }
            let session_id = &path["/admin/v1/sessions/".len()..];
            let sessions = runtime.sessions().await.map_err(|_| ());
            let Ok(sessions) = sessions else {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"session state unavailable"}),
                ));
            };
            let Some(session) = sessions
                .into_iter()
                .find(|session| session.session_id == session_id)
            else {
                return Ok(response(
                    404,
                    json!({"code":"NOT_FOUND","message":"session not found"}),
                ));
            };
            return Ok(match runtime.request_session_disconnect(&session).await {
                Ok(()) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "session.disconnect",
                        session_id,
                        "accepted",
                        json!({"caster_id": session.caster_id}),
                    );
                    response(202, json!({"status": "accepted"}))
                }
                Err(error) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "session.disconnect",
                        session_id,
                        "failure",
                        json!({"error": error.to_string()}),
                    );
                    response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"disconnect command failed"}),
                    )
                }
            });
        }
        if method == "DELETE" && path.starts_with("/admin/v1/sources/") {
            let mountpoint = &path["/admin/v1/sources/".len()..];
            let Some(route) = runtime.source_route(mountpoint).await else {
                return Ok(response(
                    404,
                    json!({"code":"NOT_FOUND","message":"source not found"}),
                ));
            };
            return Ok(match runtime.request_source_disconnect(&route).await {
                Ok(()) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "source.disconnect",
                        mountpoint,
                        "accepted",
                        json!({"caster_id": route.caster_id}),
                    );
                    response(202, json!({"status": "accepted"}))
                }
                Err(error) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "source.disconnect",
                        mountpoint,
                        "failure",
                        json!({"error": error.to_string()}),
                    );
                    response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"disconnect command failed"}),
                    )
                }
            });
        }
        if method == "DELETE" && path.starts_with("/admin/v1/source-cooldowns/") {
            let fingerprint = &path["/admin/v1/source-cooldowns/".len()..];
            return Ok(match runtime.clear_source_cooldown(fingerprint).await {
                Ok(()) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "source_cooldown.delete",
                        fingerprint,
                        "success",
                        json!({}),
                    );
                    response(204, Value::Null)
                }
                Err(_) => response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid source cooldown"}),
                ),
            });
        }
        if method == "POST" && path == "/admin/v1/users" {
            let Ok(body) = serde_json::from_str::<Value>(body) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
                ));
            };
            let Some(username) = body.get("username").and_then(Value::as_str) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"username is required"}),
                ));
            };
            if body.get("user_id").is_some() {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"user_id is assigned by the server"}),
                ));
            }
            let user_id = generated_user_id();
            let Some(password) = body.get("password").and_then(Value::as_str) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"password is required"}),
                ));
            };
            if let Some(error) = validate_new_account(state, username, password) {
                return Ok(error);
            }
            let password = password.to_owned();
            let Ok(Ok(password_hash)) =
                tokio::task::spawn_blocking(move || hash_password(&password)).await
            else {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"password hashing unavailable"}),
                ));
            };
            let now = now_timestamp();
            let role = match body.get("role").and_then(Value::as_str) {
                Some("admin") => UserRole::Admin,
                Some("user") | None => UserRole::User,
                Some(_) => {
                    return Ok(response(
                        400,
                        json!({"code":"BAD_REQUEST","message":"invalid role"}),
                    ));
                }
            };
            let user = User {
                schema_version: 1,
                mod_revision: 0,
                user_id: user_id.clone(),
                username: username.to_owned(),
                password_hash,
                auth_version: 1,
                enabled: body.get("enabled").and_then(Value::as_bool).unwrap_or(true),
                ntrip_enabled: body
                    .get("ntrip_enabled")
                    .and_then(Value::as_bool)
                    .unwrap_or(true),
                web_enabled: body
                    .get("web_enabled")
                    .and_then(Value::as_bool)
                    .unwrap_or(true),
                role,
                created_at: now.clone(),
                updated_at: now,
            };
            return Ok(match runtime.upsert_user(user, None).await {
                Ok(revision) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "user.create",
                        &user_id,
                        "success",
                        json!({"username": username, "role": role}),
                    );
                    response(201, json!({"revision": revision, "user_id": user_id}))
                }
                Err(error) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "user.create",
                        &user_id,
                        "failure",
                        json!({"error": error.to_string()}),
                    );
                    account_error_response(error)
                }
            });
        }
        if method == "PATCH" && path.starts_with("/admin/v1/users/") {
            let user_id = &path["/admin/v1/users/".len()..];
            let Some(revision) = header(&headers, "if-match").and_then(parse_revision) else {
                return Ok(response(
                    428,
                    json!({"code":"PRECONDITION_REQUIRED","message":"If-Match required"}),
                ));
            };
            let Ok(body) = serde_json::from_str::<Value>(body) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
                ));
            };
            let accounts = state.accounts.snapshot();
            let Some(current) = accounts.user_by_id(user_id).cloned() else {
                return Ok(response(
                    404,
                    json!({"code":"NOT_FOUND","message":"user not found"}),
                ));
            };
            let mut updated = current.clone();
            if let Some(value) = body.get("user_id")
                && value.as_str() != Some(current.user_id.as_str())
            {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"user_id cannot be changed"}),
                ));
            }
            if let Some(value) = body.get("username")
                && value.as_str() != Some(current.username.as_str())
            {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"username cannot be changed"}),
                ));
            }
            if let Some(password) = body.get("password").and_then(Value::as_str) {
                if let Err(error) = validate_new_password(&current.username, password) {
                    return Ok(password_error_response(error));
                }
                let password = password.to_owned();
                let Ok(Ok(password_hash)) =
                    tokio::task::spawn_blocking(move || hash_password(&password)).await
                else {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"password hashing unavailable"}),
                    ));
                };
                updated.password_hash = password_hash;
                updated.auth_version = updated.auth_version.saturating_add(1);
            }
            if let Some(role) = body.get("role").and_then(Value::as_str) {
                let role = match role {
                    "admin" => UserRole::Admin,
                    "user" => UserRole::User,
                    _ => {
                        return Ok(response(
                            400,
                            json!({"code":"BAD_REQUEST","message":"invalid role"}),
                        ));
                    }
                };
                if updated.role != role {
                    updated.role = role;
                    updated.auth_version = updated.auth_version.saturating_add(1);
                }
            }
            if let Some(enabled) = body.get("enabled").and_then(Value::as_bool)
                && updated.enabled != enabled
            {
                updated.enabled = enabled;
                updated.auth_version = updated.auth_version.saturating_add(1);
            }
            if let Some(enabled) = body.get("web_enabled").and_then(Value::as_bool)
                && updated.web_enabled != enabled
            {
                updated.web_enabled = enabled;
                updated.auth_version = updated.auth_version.saturating_add(1);
            }
            if let Some(enabled) = body.get("ntrip_enabled").and_then(Value::as_bool) {
                updated.ntrip_enabled = enabled;
            }
            updated.updated_at = now_timestamp();
            return Ok(match runtime.upsert_user(updated, Some(revision)).await {
                Ok(revision) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "user.update",
                        user_id,
                        "success",
                        json!({"revision": revision}),
                    );
                    response(200, json!({"revision": revision}))
                }
                Err(error) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "user.update",
                        user_id,
                        "failure",
                        json!({"error": error.to_string()}),
                    );
                    account_error_response(error)
                }
            });
        }
        if method == "DELETE" && path.starts_with("/admin/v1/users/") {
            let user_id = &path["/admin/v1/users/".len()..];
            let Some(revision) = header(&headers, "if-match").and_then(parse_revision) else {
                return Ok(response(
                    428,
                    json!({"code":"PRECONDITION_REQUIRED","message":"If-Match required"}),
                ));
            };
            return Ok(match runtime.delete_user(user_id, revision).await {
                Ok(()) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "user.delete",
                        user_id,
                        "success",
                        json!({}),
                    );
                    response(204, Value::Null)
                }
                Err(error) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "user.delete",
                        user_id,
                        "failure",
                        json!({"error": error.to_string()}),
                    );
                    account_error_response(error)
                }
            });
        }
        if method == "POST" && path == "/admin/v1/mountpoints" {
            let Ok(body) = serde_json::from_str::<Value>(body) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
                ));
            };
            let Some(mountpoint) = body.get("mountpoint").and_then(Value::as_str) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"mountpoint is required"}),
                ));
            };
            if !valid_new_mountpoint(mountpoint) {
                return Ok(response(
                    400,
                    json!({
                        "code": "MOUNTPOINT_INVALID",
                        "message": "mountpoint must be 3-64 ASCII letters or digits"
                    }),
                ));
            }
            if state.accounts.snapshot().mountpoint(mountpoint).is_some() {
                return Ok(response(
                    409,
                    json!({
                        "code": "MOUNTPOINT_TAKEN",
                        "message": "mountpoint already exists"
                    }),
                ));
            }
            let owner_user_id = match resolve_owner_user_id(state, &body) {
                Ok(owner) => owner,
                Err(error) => return Ok(error),
            };
            let upload_password = body
                .get("ntrip1_upload_password")
                .and_then(Value::as_str)
                .filter(|password| !password.is_empty())
                .map(str::to_owned);
            if upload_password.is_none() {
                return Ok(response(
                    400,
                    json!({
                        "code": "MOUNTPOINT_PASSWORD_REQUIRED",
                        "message": "an NTRIP 1 upload password is required"
                    }),
                ));
            }
            if let Some(password) = upload_password.as_deref()
                && let Err(error) = validate_upload_password(password)
            {
                return Ok(password_error_response(error));
            }
            let ntrip1_upload_password_hash = match upload_password {
                Some(password) => {
                    let Ok(Ok(hash)) =
                        tokio::task::spawn_blocking(move || hash_password(&password)).await
                    else {
                        return Ok(response(
                            503,
                            json!({"code":"UNAVAILABLE","message":"password hashing unavailable"}),
                        ));
                    };
                    Some(hash)
                }
                None => None,
            };
            let now = now_timestamp();
            let mountpoint_name = mountpoint.to_owned();
            let source_expectation = match body.get("source_expectation") {
                None | Some(Value::Null) => None,
                Some(value) => match serde_json::from_value::<SourceExpectation>(value.clone()) {
                    Ok(expectation) => Some(expectation),
                    Err(_) => {
                        return Ok(response(
                            400,
                            json!({"code":"BAD_REQUEST","message":"invalid source expectation"}),
                        ));
                    }
                },
            };
            let Ok(latitude) = parse_optional_number(&body, "latitude") else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid latitude"}),
                ));
            };
            let Ok(longitude) = parse_optional_number(&body, "longitude") else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid longitude"}),
                ));
            };
            let Ok(coverage_radius_m) = parse_optional_number(&body, "coverage_radius_m") else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid coverage radius"}),
                ));
            };
            let Ok(str_fields) = parse_optional_str_fields(&body) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid STR fields"}),
                ));
            };
            let owner_user_id_for_audit = owner_user_id.clone();
            let mountpoint = Mountpoint {
                schema_version: 1,
                mod_revision: 0,
                mountpoint: mountpoint_name.clone(),
                owner_user_id,
                enabled: body.get("enabled").and_then(Value::as_bool).unwrap_or(true),
                ntrip1_upload_password_hash,
                advertise: body
                    .get("advertise")
                    .and_then(Value::as_bool)
                    .unwrap_or(true),
                region: body
                    .get("region")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                latitude,
                longitude,
                coverage_radius_m,
                str_fields,
                source_expectation,
                created_at: now.clone(),
                updated_at: now,
            };
            return Ok(match runtime.upsert_mountpoint(mountpoint, None).await {
                Ok(revision) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "mountpoint.create",
                        &mountpoint_name,
                        "success",
                        json!({"owner_user_id": owner_user_id_for_audit}),
                    );
                    response(201, json!({"revision": revision}))
                }
                Err(error) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "mountpoint.create",
                        &mountpoint_name,
                        "failure",
                        json!({"error": error.to_string()}),
                    );
                    account_error_response(error)
                }
            });
        }
        if method == "PATCH" && path.starts_with("/admin/v1/mountpoints/") {
            let mountpoint_name = &path["/admin/v1/mountpoints/".len()..];
            let Some(revision) = header(&headers, "if-match").and_then(parse_revision) else {
                return Ok(response(
                    428,
                    json!({"code":"PRECONDITION_REQUIRED","message":"If-Match required"}),
                ));
            };
            let Ok(body) = serde_json::from_str::<Value>(body) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
                ));
            };
            let accounts = state.accounts.snapshot();
            let Some(current) = accounts.mountpoint(mountpoint_name).cloned() else {
                return Ok(response(
                    404,
                    json!({"code":"NOT_FOUND","message":"mountpoint not found"}),
                ));
            };
            let active_route = runtime.source_route(mountpoint_name).await;
            let disabling = body.get("enabled").and_then(Value::as_bool) == Some(false);
            if active_route.is_some() && !disabling {
                return Ok(response(
                    409,
                    json!({"code":"ACTIVE_SOURCE","message":"mountpoint has an active source"}),
                ));
            }
            let mut updated = current.clone();
            if let Some(value) = body.get("mountpoint")
                && value.as_str() != Some(current.mountpoint.as_str())
            {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"mountpoint cannot be renamed"}),
                ));
            }
            if body.get("owner_user_id").is_some() || body.get("owner_username").is_some() {
                let owner_user_id = match resolve_owner_user_id(state, &body) {
                    Ok(owner) => owner,
                    Err(error) => return Ok(error),
                };
                updated.owner_user_id = owner_user_id;
            }
            if let Some(enabled) = body.get("enabled").and_then(Value::as_bool) {
                updated.enabled = enabled;
            }
            if let Some(advertise) = body.get("advertise").and_then(Value::as_bool) {
                updated.advertise = advertise;
            }
            if let Some(region) = body.get("region") {
                updated.region = region.as_str().map(str::to_owned);
            }
            if body.get("latitude").is_some() {
                let Ok(latitude) = parse_optional_number(&body, "latitude") else {
                    return Ok(response(
                        400,
                        json!({"code":"BAD_REQUEST","message":"invalid latitude"}),
                    ));
                };
                updated.latitude = latitude;
            }
            if body.get("longitude").is_some() {
                let Ok(longitude) = parse_optional_number(&body, "longitude") else {
                    return Ok(response(
                        400,
                        json!({"code":"BAD_REQUEST","message":"invalid longitude"}),
                    ));
                };
                updated.longitude = longitude;
            }
            if body.get("coverage_radius_m").is_some() {
                let Ok(coverage_radius_m) = parse_optional_number(&body, "coverage_radius_m")
                else {
                    return Ok(response(
                        400,
                        json!({"code":"BAD_REQUEST","message":"invalid coverage radius"}),
                    ));
                };
                updated.coverage_radius_m = coverage_radius_m;
            }
            if body.get("str_fields").is_some() {
                let Ok(str_fields) = parse_optional_str_fields(&body) else {
                    return Ok(response(
                        400,
                        json!({"code":"BAD_REQUEST","message":"invalid STR fields"}),
                    ));
                };
                updated.str_fields = str_fields;
            }
            if let Some(value) = body.get("source_expectation") {
                updated.source_expectation = if value.is_null() {
                    None
                } else {
                    match serde_json::from_value::<SourceExpectation>(value.clone()) {
                        Ok(expectation) => Some(expectation),
                        Err(_) => {
                            return Ok(response(
                                400,
                                json!({"code":"BAD_REQUEST","message":"invalid source expectation"}),
                            ));
                        }
                    }
                };
            }
            if let Some(password) = body
                .get("ntrip1_upload_password")
                .and_then(Value::as_str)
                .filter(|password| !password.is_empty())
            {
                if let Err(error) = validate_upload_password(password) {
                    return Ok(password_error_response(error));
                }
                let password = password.to_owned();
                let Ok(Ok(hash)) =
                    tokio::task::spawn_blocking(move || hash_password(&password)).await
                else {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"password hashing unavailable"}),
                    ));
                };
                updated.ntrip1_upload_password_hash = Some(hash);
            }
            if body
                .get("ntrip1_upload_password")
                .is_some_and(Value::is_null)
            {
                updated.ntrip1_upload_password_hash = None;
            }
            if updated.owner_user_id.is_none() && updated.ntrip1_upload_password_hash.is_none() {
                return Ok(response(
                    400,
                    json!({
                        "code": "SOURCE_AUTH_REQUIRED",
                        "message": "choose an owner account or set an NTRIP 1 password"
                    }),
                ));
            }
            updated.updated_at = now_timestamp();
            return Ok(
                match runtime.upsert_mountpoint(updated, Some(revision)).await {
                    Ok(revision) => {
                        let mut affected_connections = 0;
                        let mut disconnect_pending = false;
                        if disabling {
                            if let Ok(sessions) = runtime.sessions().await {
                                affected_connections = sessions
                                    .iter()
                                    .filter(|session| session.mountpoint == *mountpoint_name)
                                    .count();
                            }
                            if let Some(route) = &active_route
                                && runtime.request_source_disconnect(route).await.is_err()
                            {
                                disconnect_pending = true;
                            }
                        }
                        audit(
                            state,
                            source_ip,
                            access_actor(&access),
                            "mountpoint.update",
                            mountpoint_name,
                            if disconnect_pending {
                                "partial"
                            } else {
                                "success"
                            },
                            json!({
                                "revision": revision,
                                "affected_connections": affected_connections,
                                "disconnect_pending": disconnect_pending,
                            }),
                        );
                        response(
                            if disconnect_pending { 503 } else { 200 },
                            json!({
                                "revision": revision,
                                "affected_connections": affected_connections,
                                "disconnect_pending": disconnect_pending,
                            }),
                        )
                    }
                    Err(error) => {
                        audit(
                            state,
                            source_ip,
                            access_actor(&access),
                            "mountpoint.update",
                            mountpoint_name,
                            "failure",
                            json!({"error": error.to_string()}),
                        );
                        account_error_response(error)
                    }
                },
            );
        }
        if method == "DELETE" && path.starts_with("/admin/v1/mountpoints/") {
            let mountpoint = &path["/admin/v1/mountpoints/".len()..];
            let Some(revision) = header(&headers, "if-match").and_then(parse_revision) else {
                return Ok(response(
                    428,
                    json!({"code":"PRECONDITION_REQUIRED","message":"If-Match required"}),
                ));
            };
            if let Some(route) = runtime.source_route(mountpoint).await {
                if !query
                    .get("force")
                    .is_some_and(|value| value.eq_ignore_ascii_case("true"))
                {
                    return Ok(response(
                        409,
                        json!({"code":"ACTIVE_SOURCE","message":"mountpoint has an active source"}),
                    ));
                }
                if runtime.request_source_disconnect(&route).await.is_err() {
                    return Ok(response(
                        503,
                        json!({"code":"DISCONNECT_PENDING","message":"source disconnect command failed"}),
                    ));
                }
                let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                while runtime.source_route(mountpoint).await.is_some()
                    && tokio::time::Instant::now() < deadline
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                if runtime.source_route(mountpoint).await.is_some() {
                    return Ok(response(
                        409,
                        json!({"code":"DISCONNECT_PENDING","message":"source has not released mountpoint"}),
                    ));
                }
            }
            return Ok(
                match runtime.delete_mountpoint(mountpoint, revision).await {
                    Ok(()) => {
                        audit(
                            state,
                            source_ip,
                            access_actor(&access),
                            "mountpoint.delete",
                            mountpoint,
                            "success",
                            json!({}),
                        );
                        response(204, Value::Null)
                    }
                    Err(error) => {
                        audit(
                            state,
                            source_ip,
                            access_actor(&access),
                            "mountpoint.delete",
                            mountpoint,
                            "failure",
                            json!({"error": error.to_string()}),
                        );
                        account_error_response(error)
                    }
                },
            );
        }
        if matches!(method, "POST" | "PATCH") && path == "/admin/v1/blacklist" {
            let Ok(body) = serde_json::from_str::<Value>(body) else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid JSON body"}),
                ));
            };
            let Some(quota) = body
                .get("quota")
                .and_then(Value::as_i64)
                .and_then(|quota| i32::try_from(quota).ok())
            else {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid quota"}),
                ));
            };
            let rule = crate::blacklist::BlacklistRule {
                schema_version: 1,
                mod_revision: 0,
                id: body
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                cidr: body
                    .get("cidr")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                quota,
                enabled: body.get("enabled").and_then(Value::as_bool).unwrap_or(true),
                description: body
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                updated_at: String::new(),
            };
            let expected = header(&headers, "if-match").and_then(parse_revision);
            return match runtime.upsert_blacklist_rule(&rule, expected).await {
                Ok(revision) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "blacklist.upsert",
                        &rule.id,
                        "success",
                        json!({"cidr": rule.cidr, "quota": rule.quota}),
                    );
                    Ok(response(
                        if method == "POST" { 201 } else { 200 },
                        json!({"revision": revision}),
                    ))
                }
                Err(error) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "blacklist.upsert",
                        &rule.id,
                        "failure",
                        json!({"error": error.to_string()}),
                    );
                    Ok(match error {
                        crate::blacklist::BlacklistError::Conflict => response(
                            409,
                            json!({"code":"CONFLICT","message":"blacklist revision conflict"}),
                        ),
                        _ => response(
                            400,
                            json!({"code":"BAD_REQUEST","message":"invalid blacklist rule"}),
                        ),
                    })
                }
            };
        }
        if method == "DELETE" && path.starts_with("/admin/v1/blacklist/") {
            let id = &path["/admin/v1/blacklist/".len()..];
            let Some(revision) = header(&headers, "if-match").and_then(parse_revision) else {
                return Ok(response(
                    428,
                    json!({"code":"PRECONDITION_REQUIRED","message":"If-Match required"}),
                ));
            };
            return match runtime.delete_blacklist_rule(id, revision).await {
                Ok(()) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "blacklist.delete",
                        id,
                        "success",
                        json!({}),
                    );
                    Ok(response(204, Value::Null))
                }
                Err(error) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(&access),
                        "blacklist.delete",
                        id,
                        "failure",
                        json!({"error": error.to_string()}),
                    );
                    Ok(match error {
                        crate::blacklist::BlacklistError::Conflict => response(
                            409,
                            json!({"code":"CONFLICT","message":"blacklist revision conflict"}),
                        ),
                        _ => response(
                            404,
                            json!({"code":"NOT_FOUND","message":"blacklist rule not found"}),
                        ),
                    })
                }
            };
        }
        return Ok(response(
            405,
            json!({"code":"METHOD_NOT_ALLOWED","message":"unsupported admin method"}),
        ));
    }
    let value = match path {
        "/admin/v1/auth/session" => match &access {
            Access::Service => json!({
                "kind": "service",
                "authenticated": true,
            }),
            Access::Admin(identity) => json!({
                "kind": match identity.kind {
                    AdminAuthKind::Session => "session",
                    AdminAuthKind::ApiToken => "api_token",
                },
                "authenticated": true,
                "user_id": identity.user_id,
                "username": identity.username,
            }),
        },
        "/admin/v1/auth/csrf" => {
            let Access::Admin(identity) = &access else {
                return Ok(response(
                    403,
                    json!({"code":"FORBIDDEN","message":"administrator session required"}),
                ));
            };
            json!({"csrf_token": identity.csrf_token})
        }
        "/admin/v1/api-tokens" => {
            let Access::Admin(_) = &access else {
                return Ok(response(
                    403,
                    json!({"code":"FORBIDDEN","message":"administrator account required"}),
                ));
            };
            match admin_auth::list_api_tokens(&state.accounts).await {
                Ok(tokens) => json!({"tokens": tokens}),
                Err(_) => {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"API token store unavailable"}),
                    ));
                }
            }
        }
        "/admin/v1/audit" => {
            let limit = query
                .get("limit")
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(100)
                .clamp(1, 1000);
            match state.audit.recent(limit).await {
                Ok(events) => json!({"events": events, "limit": limit}),
                Err(_) => {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"audit log unavailable"}),
                    ));
                }
            }
        }
        "/admin/v1/source-events" => {
            let limit = query
                .get("limit")
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(100)
                .clamp(1, 1000);
            let before = query.get("before").copied();
            match state.audit.recent(1000).await {
                Ok(events) => {
                    let mut events = events
                        .into_iter()
                        .filter(|event| event.action.starts_with("source."))
                        .collect::<Vec<_>>();
                    if let Some(before) = before {
                        if let Some(position) =
                            events.iter().position(|event| event.request_id == before)
                        {
                            events.drain(..=position);
                        } else {
                            events.clear();
                        }
                    }
                    let next_cursor =
                        (events.len() > limit).then(|| events[limit - 1].request_id.clone());
                    let events = events
                        .into_iter()
                        .take(limit)
                        .map(|event| {
                            json!({
                                "event_id": event.request_id,
                                "mountpoint": event.target,
                                "event": event.action.trim_start_matches("source."),
                                "caster_id": event.details.get("caster_id"),
                                "source_generation": event.details.get("source_generation"),
                                "connection_id": event.details.get("connection_id"),
                                "reason": event.details.get("reason"),
                                "timestamp": event.timestamp,
                            })
                        })
                        .collect::<Vec<_>>();
                    json!({
                        "events": events,
                        "limit": limit,
                        "next_cursor": next_cursor
                    })
                }
                Err(_) => {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"source event log unavailable"}),
                    ));
                }
            }
        }
        "/admin/v1/cluster/status" => {
            let local_sources = state.hub.active_sources();
            let mut cluster_sources = local_sources.iter().cloned().collect::<BTreeSet<_>>();
            if let Some(runtime) = &state.runtime {
                cluster_sources.extend(
                    runtime
                        .sourcetable_records()
                        .await
                        .into_iter()
                        .map(|record| record.mountpoint),
                );
            }
            json!({
                "mode": if state.runtime.is_some() { "cluster" } else { "standalone" },
                "cluster_id": state.cluster_id,
                "caster_id": state.caster_id,
                "node_role": state.node_role,
                "ready": state.ready.is_ready(),
                "local_active_sources": local_sources.len(),
                "cluster_active_sources": cluster_sources.len(),
            })
        }
        "/admin/v1/sources" => match sources(state, &query).await {
            Ok(sources) => sources,
            Err(message) => {
                return Ok(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":message}),
                ));
            }
        },
        "/admin/v1/relays" => json!({
            "relays": match &state.relays {
                Some(relays) => serde_json::to_value(relays.views().await).unwrap_or(Value::Array(Vec::new())),
                None => Value::Array(Vec::new()),
            },
        }),
        "/admin/v1/near" => {
            let enabled = state.near_mountpoint.is_some();
            let mountpoint = match &state.runtime {
                Some(runtime) => match runtime.config_snapshot().await {
                    Some(snapshot) => Some(snapshot.config.near_mountpoint),
                    None => {
                        return Ok(response(
                            503,
                            json!({"code":"UNAVAILABLE","message":"config unavailable"}),
                        ));
                    }
                },
                None => state.near_mountpoint.clone(),
            };
            json!({
                "enabled": enabled,
                "mountpoint": mountpoint,
            })
        }
        "/admin/v1/near/mountpoint" => {
            let Some(runtime) = &state.runtime else {
                return Ok(response(
                    200,
                    json!({
                        "mountpoint": state.near_mountpoint,
                        "generation": null,
                        "revision": null,
                        "mode": "standalone",
                    }),
                ));
            };
            let Some(snapshot) = runtime.config_snapshot().await else {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"config unavailable"}),
                ));
            };
            json!({
                "mountpoint": snapshot.config.near_mountpoint,
                "generation": snapshot.config.generation,
                "revision": snapshot.revision,
            })
        }
        "/admin/v1/maintenance" => json!({
            "caster_id": state.caster_id,
            "maintenance": state.ready.is_maintenance(),
            "ready": state.ready.is_ready(),
        }),
        "/admin/v1/near/clients" => {
            if state.near_mountpoint.is_none() {
                let mountpoint = match &state.runtime {
                    Some(runtime) => match runtime.config_snapshot().await {
                        Some(snapshot) => Some(snapshot.config.near_mountpoint),
                        None => None,
                    },
                    None => None,
                };
                return Ok(response(
                    200,
                    json!({
                        "mountpoint": mountpoint,
                        "clients": [],
                    }),
                ));
            }
            let Some(runtime) = &state.runtime else {
                return Ok(response(
                    200,
                    json!({
                        "mountpoint": state.near_mountpoint,
                        "clients": [],
                    }),
                ));
            };
            let Some(snapshot) = runtime.config_snapshot().await else {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"config unavailable"}),
                ));
            };
            let mountpoint = snapshot.config.near_mountpoint;
            match runtime.sessions().await {
                Ok(sessions) => json!({
                    "mountpoint": mountpoint,
                    "clients": sessions
                        .into_iter()
                        .filter(|session| session.mountpoint == mountpoint)
                        .collect::<Vec<_>>(),
                }),
                Err(_) => {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"session state unavailable"}),
                    ));
                }
            }
        }
        "/admin/v1/users" => users_json(state, &query).await,
        "/admin/v1/mountpoints" => mountpoints_json(state, &query).await,
        "/admin/v1/blacklist" => json!({
            "rules": match &state.runtime {
                Some(runtime) => serde_json::to_value(runtime.blacklist_rules().await).unwrap_or(Value::Array(Vec::new())),
                None => serde_json::to_value(state.accounts.blacklist_rules()).unwrap_or(Value::Array(Vec::new())),
            },
        }),
        path if path.starts_with("/admin/v1/blacklist/") => {
            let id = &path["/admin/v1/blacklist/".len()..];
            if state.runtime.is_none() {
                return match state
                    .accounts
                    .blacklist_rules()
                    .into_iter()
                    .find(|rule| rule.id == id)
                {
                    Some(rule) => Ok(response(200, json!({"rule": rule}))),
                    None => Ok(response(
                        404,
                        json!({"code":"NOT_FOUND","message":"blacklist rule not found"}),
                    )),
                };
            }
            let key = format!("/rcaster/{}/config/blacklist/{id}", state.cluster_id);
            let rule = match state.accounts.etcd_get(&key).await {
                Ok(Some((value, revision))) => {
                    serde_json::from_slice::<crate::blacklist::BlacklistRule>(&value)
                        .ok()
                        .map(|mut rule| {
                            rule.mod_revision = revision as u64;
                            rule
                        })
                }
                _ => None,
            };
            match rule {
                Some(rule) => json!({"rule": rule}),
                None => {
                    return Ok(response(
                        404,
                        json!({"code":"NOT_FOUND","message":"blacklist rule not found"}),
                    ));
                }
            }
        }
        "/admin/v1/sessions" => json!({
            "sessions": match &state.runtime {
                Some(runtime) => match runtime.sessions().await {
                    Ok(sessions) => serde_json::to_value(sessions).unwrap_or(Value::Array(Vec::new())),
                    Err(_) => return Ok(response(503, json!({"code":"UNAVAILABLE","message":"session state unavailable"}))),
                },
                None => Value::Array(
                    state
                        .connections
                        .sessions()
                        .into_iter()
                        .map(|session| json!({
                            "schema_version": 1,
                            "session_id": session.session_id,
                            "session_type": session.session_type,
                            "user_id": session.user_id,
                            "mountpoint": session.mountpoint,
                            "caster_id": state.caster_id,
                            "runtime_epoch": "standalone",
                            "ntrip_version": session.ntrip_version,
                            "client_ip": session.client_ip,
                            "software": session.software,
                            "started_at": session.started_at.to_string(),
                        }))
                        .collect(),
                ),
            },
        }),
        "/admin/v1/source-cooldowns" => match &state.runtime {
            Some(runtime) => match runtime.source_cooldowns().await {
                Ok(cooldowns) => json!({"cooldowns": cooldowns}),
                Err(_) => {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"source cooldowns unavailable"}),
                    ));
                }
            },
            None => json!({"cooldowns": []}),
        },
        "/admin/v1/config/status" => match &state.runtime {
            Some(runtime) => {
                let snapshot = runtime.config_snapshot().await;
                json!({
                    "generation": snapshot.as_ref().map(|snapshot| snapshot.config.generation),
                    "revision": snapshot.as_ref().map(|snapshot| snapshot.revision),
                    "available": snapshot.is_some(),
                    "healthy": runtime.config_healthy().await,
                    "source_health": snapshot.as_ref().map(|snapshot| &snapshot.config.source_health),
                })
            }
            None => json!({"available": false}),
        },
        "/admin/v1/config" => match &state.runtime {
            Some(runtime) => match runtime.config_snapshot().await {
                Some(snapshot) => json!({
                    "config": snapshot.config,
                    "revision": snapshot.revision,
                }),
                None => {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"config unavailable"}),
                    ));
                }
            },
            None => {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"cluster runtime unavailable"}),
                ));
            }
        },
        "/admin/v1/config/revisions" => match &state.runtime {
            Some(runtime) => {
                let limit = query
                    .get("limit")
                    .and_then(|value| value.parse::<usize>().ok())
                    .unwrap_or(50)
                    .clamp(1, 500);
                match runtime.config_revisions(limit).await {
                    Ok(revisions) => json!({"revisions": revisions}),
                    Err(_) => {
                        return Ok(response(
                            503,
                            json!({"code":"UNAVAILABLE","message":"config revisions unavailable"}),
                        ));
                    }
                }
            }
            None => {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"cluster runtime unavailable"}),
                ));
            }
        },
        path if path.starts_with("/admin/v1/operations/") => {
            let operation_id = &path["/admin/v1/operations/".len()..];
            let key = format!(
                "/rcaster/{}/runtime/operations/{operation_id}",
                state.cluster_id
            );
            match state.accounts.etcd_get(&key).await {
                Ok(Some((value, _))) => match serde_json::from_slice::<Value>(&value) {
                    Ok(operation) => operation,
                    Err(_) => {
                        return Ok(response(
                            503,
                            json!({"code":"UNAVAILABLE","message":"operation record is corrupt"}),
                        ));
                    }
                },
                Ok(None) => {
                    return Ok(response(
                        404,
                        json!({"code":"NOT_FOUND","message":"operation not found"}),
                    ));
                }
                Err(_) => {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"operation store unavailable"}),
                    ));
                }
            }
        }
        path if path.starts_with("/admin/v1/upgrades/") => {
            let operation_id = &path["/admin/v1/upgrades/".len()..];
            let Some(upgrades) = &state.upgrades else {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"upgrade controller unavailable"}),
                ));
            };
            match upgrades.get(operation_id).await {
                Ok(operation) => operation,
                Err(error) => {
                    return Ok(response(
                        error.status(),
                        json!({"code":"UPGRADE_REJECTED","message":error.to_string()}),
                    ));
                }
            }
        }
        "/admin/v1/versions" => {
            let nodes = match &state.runtime {
                Some(runtime) => runtime.node_versions().await.unwrap_or_default(),
                None => Vec::new(),
            };
            json!({
                "caster_version": env!("CARGO_PKG_VERSION"),
                "config_schema": 1,
                "local_caster_id": state.caster_id,
                "tls_certificate_expires_at": state.listener_tls.as_ref().and_then(ReloadableTlsConfig::certificate_expiry),
                "nodes": nodes,
            })
        }
        path if path.starts_with("/admin/v1/users/") && path.ends_with("/sessions") => {
            let Some(user_id) = strip_path_segment(path, "/admin/v1/users/", "/sessions") else {
                return Ok(response(404, json!({"code":"NOT_FOUND"})));
            };
            let Some(runtime) = &state.runtime else {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"cluster runtime unavailable"}),
                ));
            };
            match runtime.sessions().await {
                Ok(sessions) => json!({
                    "sessions": sessions
                        .into_iter()
                        .filter(|session| session.user_id == user_id)
                        .collect::<Vec<_>>(),
                }),
                Err(_) => {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"session state unavailable"}),
                    ));
                }
            }
        }
        path if path.starts_with("/admin/v1/users/") => {
            let user_id = &path["/admin/v1/users/".len()..];
            let accounts = state.accounts.snapshot();
            match accounts.user_by_id(user_id) {
                Some(user) => json!({"user": user_view(user, None)}),
                None => {
                    return Ok(response(
                        404,
                        json!({"code":"NOT_FOUND","message":"user not found"}),
                    ));
                }
            }
        }
        path if path.starts_with("/admin/v1/mountpoints/") => {
            let mountpoint = &path["/admin/v1/mountpoints/".len()..];
            let accounts = state.accounts.snapshot();
            match accounts.mountpoint(mountpoint) {
                Some(mountpoint) => json!({
                    "mountpoint": mountpoint_view(mountpoint, &accounts, None, None),
                }),
                None => {
                    return Ok(response(
                        404,
                        json!({"code":"NOT_FOUND","message":"mountpoint not found"}),
                    ));
                }
            }
        }
        path if path.starts_with("/admin/v1/sources/") && !path.ends_with("/health") => {
            let mountpoint = &path["/admin/v1/sources/".len()..];
            match source(state, mountpoint).await {
                Some(record) => json!({"source": record}),
                None => {
                    return Ok(response(
                        404,
                        json!({"code":"NOT_FOUND","message":"source not found"}),
                    ));
                }
            }
        }
        path if path.starts_with("/admin/v1/streams/") && path.ends_with("/summary") => {
            let Some(mountpoint) = strip_path_segment(path, "/admin/v1/streams/", "/summary")
            else {
                return Ok(response(404, json!({"code":"NOT_FOUND"})));
            };
            match stream_summary(state, mountpoint).await {
                Some(summary) => summary,
                None => {
                    return Ok(response(
                        404,
                        json!({"code":"NOT_FOUND","message":"stream not found"}),
                    ));
                }
            }
        }
        path if path.starts_with("/admin/v1/streams/") && path.ends_with("/history") => {
            let Some(mountpoint) = strip_path_segment(path, "/admin/v1/streams/", "/history")
            else {
                return Ok(response(404, json!({"code":"NOT_FOUND"})));
            };
            if source(state, mountpoint).await.is_none() {
                return Ok(response(
                    404,
                    json!({"code":"NOT_FOUND","message":"stream not found"}),
                ));
            }
            let limit = query
                .get("limit")
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(60)
                .clamp(1, 300);
            json!({
                "mountpoint": mountpoint,
                "points": state.hub.source_history(mountpoint, limit),
            })
        }
        path if path.starts_with("/admin/v1/sources/") && path.ends_with("/health") => {
            let Some(mountpoint) = strip_path_segment(path, "/admin/v1/sources/", "/health") else {
                return Ok(response(404, json!({"code":"NOT_FOUND"})));
            };
            if let Some(profile) = state.hub.source_profile(mountpoint) {
                let health = state.hub.source_health(mountpoint);
                json!({
                    "mountpoint": mountpoint,
                    "profile": profile_view(&profile),
                    "health": health.map(|health| json!({
                        "packets": health.packets,
                        "bytes": health.bytes,
                        "last_packet_age_seconds": health.last_packet_age_seconds,
                        "bitrate_bps": health.bitrate_bps,
                        "stream_health_warning": health.warning_codes != 0,
                        "warning_codes": health.warning_codes,
                        "last_correction_age_seconds": health.last_correction_age_seconds,
                        "valid_frame_ratio": health.valid_frame_ratio,
                        "crc_error_ratio": health.crc_error_ratio,
                    })),
                })
            } else {
                let Some(runtime) = &state.runtime else {
                    return Ok(response(
                        404,
                        json!({"code":"NOT_FOUND","message":"source health not found"}),
                    ));
                };
                let Some(route) = runtime.source_route(mountpoint).await else {
                    return Ok(response(
                        404,
                        json!({"code":"NOT_FOUND","message":"source health not found"}),
                    ));
                };
                let Some(tls) = state.relay_tls.clone() else {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":"remote health unavailable"}),
                    ));
                };
                let endpoint = format!("https://{}", route.relay_endpoint);
                let mut tls = tls;
                if tls.server_name.is_empty() || tls.server_name == "target-derived-by-caller" {
                    tls.server_name = endpoint_server_name(&endpoint)
                        .unwrap_or_else(|| route.relay_endpoint.clone());
                }
                let mut client = match RelayGrpcClient::connect_mtls(endpoint, tls).await {
                    Ok(client) => client,
                    Err(_) => {
                        return Ok(response(
                            503,
                            json!({"code":"UNAVAILABLE","message":"owner unavailable"}),
                        ));
                    }
                };
                match client
                    .health(RelayHealthRequest {
                        cluster_id: state.cluster_id.clone(),
                        mountpoint: route.mountpoint,
                        source_generation: route.source_generation,
                        connection_id: route.connection_id,
                    })
                    .await
                {
                    Ok(health) => {
                        json!({"remote": true, "owner_caster_id": route.caster_id, "health": health})
                    }
                    Err(_) => {
                        return Ok(response(
                            503,
                            json!({"code":"UNAVAILABLE","message":"owner health unavailable"}),
                        ));
                    }
                }
            }
        }
        _ => {
            return Ok(response(
                404,
                json!({"code":"NOT_FOUND","message":"unknown admin route"}),
            ));
        }
    };
    Ok(response(200, value))
}

async fn serve_admin_websocket<S>(
    stream: &mut S,
    state: &AdminState,
    headers: &[&str],
    query: &BTreeMap<&str, &str>,
) -> io::Result<Vec<u8>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if !websocket_origin_allowed_for_request(
        headers,
        current_request_scheme(),
        state.trusted_http_proxy.is_some(),
    ) {
        return Ok(response(
            403,
            json!({"code":"FORBIDDEN","message":"WebSocket origin mismatch"}),
        ));
    }
    let bearer = header(headers, "authorization")
        .and_then(|value| value.strip_prefix("Bearer "))
        .filter(|value| !value.is_empty());
    let access = if bearer.is_some_and(|token| {
        token.len() == state.token.len()
            && bool::from(token.as_bytes().ct_eq(state.token.as_bytes()))
    }) {
        Access::Service
    } else {
        let cookie_name = admin_session_cookie(current_request_scheme());
        let cookie = header(headers, "cookie").and_then(|value| {
            value.split(';').find_map(|part| {
                let (name, value) = part.trim().split_once('=')?;
                (name == cookie_name).then_some(value)
            })
        });
        match admin_auth::authenticate(&state.accounts, bearer, cookie).await {
            Ok(identity) => Access::Admin(identity),
            Err(AdminAuthError::Invalid) => {
                return Ok(response(
                    401,
                    json!({"code":"UNAUTHENTICATED","message":"invalid administrator session"}),
                ));
            }
            Err(_) => {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"administrator authentication unavailable"}),
                ));
            }
        }
    };
    let mut web_cancel = state.connections.connection();
    if let Access::Admin(identity) = &access {
        web_cancel.bind(format!("web-user:{}", identity.user_id));
    }
    let Some(mountpoint) = query.get("mountpoint").copied() else {
        return Ok(response(
            400,
            json!({"code":"BAD_REQUEST","message":"mountpoint is required"}),
        ));
    };
    if source(state, mountpoint).await.is_none() {
        return Ok(response(
            404,
            json!({"code":"NOT_FOUND","message":"stream not found"}),
        ));
    }
    if state.hub.source_profile(mountpoint).is_none()
        && let Some(relays) = &state.relays
        && relays.ensure(mountpoint).await.is_err()
    {
        return Ok(response(
            503,
            json!({"code":"UNAVAILABLE","message":"stream monitor relay unavailable"}),
        ));
    }
    let actor = access_actor(&access).to_owned();
    let Some(mut slot) = state.websockets.acquire(&actor, mountpoint) else {
        return Ok(response_with_headers(
            429,
            json!({"code":"WS_LIMIT","message":"administrator WebSocket limit reached"}),
            &[("Retry-After", "5".to_owned())],
        ));
    };
    let Some(key) = header(headers, "sec-websocket-key") else {
        return Ok(response(
            400,
            json!({"code":"BAD_REQUEST","message":"Sec-WebSocket-Key required"}),
        ));
    };
    if header(headers, "sec-websocket-version") != Some("13") {
        return Ok(response(
            400,
            json!({"code":"BAD_REQUEST","message":"WebSocket version 13 required"}),
        ));
    }
    stream
        .write_all(
            format!(
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
                derive_accept_key(key.as_bytes())
            )
            .as_bytes(),
        )
        .await?;
    let config = WebSocketConfig::default()
        .max_message_size(Some(64 * 1024))
        .max_frame_size(Some(64 * 1024));
    let mut websocket = WebSocketStream::from_raw_socket(stream, Role::Server, Some(config)).await;
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let ready = json!({
        "type": "monitor_ready",
        "schema_version": 1,
        "mountpoint": mountpoint,
        "actor": actor,
    });
    if !matches!(
        timeout(
            Duration::from_secs(2),
            websocket.send(Message::Text(ready.to_string().into())),
        )
        .await,
        Ok(Ok(()))
    ) {
        return Ok(Vec::new());
    }
    loop {
        tokio::select! {
            _ = web_cancel.cancelled() => {
                let _ = websocket
                    .send(Message::Text(
                        json!({"type":"monitor_closed","mountpoint":mountpoint,"reason":"AUTH_CHANGED"})
                            .to_string()
                            .into(),
                    ))
                    .await;
                let _ = websocket.close(None).await;
                break;
            }
            _ = slot.cancelled() => {
                let _ = websocket
                    .send(Message::Text(
                        json!({"type":"monitor_closed","mountpoint":mountpoint,"reason":"ADMIN_CANCELED"})
                            .to_string()
                            .into(),
                    ))
                    .await;
                let _ = websocket.close(None).await;
                break;
            }
            _ = interval.tick() => {
                if let Access::Admin(identity) = &access
                    && !admin_auth::still_authorized(&state.accounts, identity).await
                {
                    let _ = websocket
                        .send(Message::Text(
                            json!({"type":"monitor_closed","mountpoint":mountpoint,"reason":"AUTH_CHANGED"})
                                .to_string()
                                .into(),
                        ))
                        .await;
                    let _ = websocket.close(None).await;
                    break;
                }
                let Some(summary) = stream_summary(state, mountpoint).await else {
                    let _ = websocket
                        .send(Message::Text(
                            json!({"type":"monitor_closed","mountpoint":mountpoint,"reason":"SOURCE_CHANGED"})
                                .to_string()
                                .into(),
                        ))
                        .await;
                    let _ = websocket.close(None).await;
                    break;
                };
                let message = json!({
                    "type": "monitor_snapshot",
                    "schema_version": 1,
                    "mountpoint": mountpoint,
                    "timestamp": now_timestamp(),
                    "snapshot": summary,
                });
                if !matches!(
                    timeout(
                        Duration::from_secs(2),
                        websocket.send(Message::Text(message.to_string().into())),
                    )
                    .await,
                    Ok(Ok(()))
                ) {
                    break;
                }
            }
            message = websocket.next() => {
                match message {
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                    Some(Ok(_)) => {}
                }
            }
        }
    }
    Ok(Vec::new())
}

const ADMIN_MAX_HEAD_BYTES: usize = 16 * 1024;
const ADMIN_MAX_BODY_BYTES: usize = 64 * 1024;

async fn read_admin_request<S>(stream: &mut S) -> Result<Vec<u8>, u16>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    timeout(Duration::from_secs(5), async {
        let mut request = Vec::new();
        let mut chunk = [0_u8; 4096];
        loop {
            if let Some(head_end) = find_bytes(&request, b"\r\n\r\n") {
                if head_end > ADMIN_MAX_HEAD_BYTES {
                    return Err(431);
                }
                let head = std::str::from_utf8(&request[..head_end]).map_err(|_| 400_u16)?;
                let content_length = header_lines(head)
                    .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .map(|(_, value)| value.trim().parse::<usize>().map_err(|_| 400_u16))
                    .collect::<Result<Vec<_>, _>>()?;
                if content_length.len() > 1 {
                    return Err(400);
                }
                let content_length = content_length.first().copied().unwrap_or_default();
                if content_length > ADMIN_MAX_BODY_BYTES {
                    return Err(413);
                }
                let body_start = head_end + 4;
                if request.len() >= body_start.saturating_add(content_length) {
                    request.truncate(body_start + content_length);
                    return Ok(request);
                }
            } else if request.len() > ADMIN_MAX_HEAD_BYTES {
                return Err(431);
            }
            if request.len() > ADMIN_MAX_HEAD_BYTES + ADMIN_MAX_BODY_BYTES {
                return Err(413);
            }
            let read = stream.read(&mut chunk).await.map_err(|_| 400_u16)?;
            if read == 0 {
                return Err(400);
            }
            request.extend_from_slice(&chunk[..read]);
        }
    })
    .await
    .map_err(|_| 408_u16)?
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn header_lines(head: &str) -> impl Iterator<Item = (&str, &str)> {
    head.lines().skip(1).filter_map(|line| line.split_once(':'))
}

fn profile_view(profile: &rcaster_core::protocol::DataProfile) -> Value {
    let integrity_attempts = profile.valid_frames.saturating_add(profile.crc_errors);
    let crc_ratio =
        (integrity_attempts > 0).then_some(profile.crc_errors as f64 / integrity_attempts as f64);
    json!({
        "total_bytes": profile.total_bytes,
        "unknown_bytes": profile.unknown_bytes,
        "valid_frames": profile.valid_frames,
        "crc_errors": profile.crc_errors,
        "crc_error_ratio": crc_ratio,
        "nmea_lines": profile.nmea_lines,
        "message_numbers": profile.message_numbers.iter().copied().collect::<Vec<_>>(),
        "msm_versions": profile.msm_versions.iter().copied().collect::<Vec<_>>(),
        "satellite_count": profile.satellite_count,
        "signal_count": profile.signal_count,
        "satellite_ids": profile.satellite_ids.iter().copied().collect::<Vec<_>>(),
        "signal_ids": profile.signal_ids.iter().copied().collect::<Vec<_>>(),
        "satellites": profile.satellite_positions.iter().map(|satellite| json!({
            "system": satellite.system,
            "prn": satellite.prn,
            "elevation_deg": satellite.elevation_deg,
            "azimuth_deg": satellite.azimuth_deg,
            "snr_db": satellite.snr_db,
        })).collect::<Vec<_>>(),
        "satellite_cn0_db_hz": profile.satellite_cn0_q4.iter().map(|(prn, cn0_q4)| {
            (prn.to_string(), json!(f64::from(*cn0_q4) / 4.0))
        }).collect::<serde_json::Map<_, _>>(),
        "msm_observation_count": profile.msm_observations.len(),
        "msm_observations": profile.msm_observations.iter().map(observation_view).collect::<Vec<_>>(),
        "has_correction_data": profile.has_correction_data,
        "position_available": profile.position.is_some(),
        "device_available": profile.device.is_some(),
    })
}

fn observation_view(observation: &rcaster_core::protocol::GnssObservation) -> Value {
    json!({
        "system": observation.system.as_str(),
        "message_number": observation.message_number,
        "station_id": observation.station_id,
        "epoch_time_ms": observation.epoch_time_ms,
        "satellite_id": observation.satellite_id,
        "signal_id": observation.signal_id,
        "pseudorange_m": observation.pseudorange_mm.map(|value| value as f64 / 1000.0),
        "carrier_phase_m": observation.carrier_phase_mm.map(|value| value as f64 / 1000.0),
        "doppler_m_s": observation.doppler_mm_s.map(|value| value as f64 / 1000.0),
        "cn0_db_hz": observation.cn0_q4.map(|value| f64::from(value) / 4.0),
        "lock_time_raw": observation.lock_time_raw,
        "half_cycle_ambiguity": observation.half_cycle_ambiguity,
        "pseudorange_ambiguity_raw": observation.pseudorange_ambiguity_raw,
        "glonass_frequency_channel": observation.glonass_frequency_channel,
    })
}

#[derive(Clone, Default)]
struct UserOnlineState {
    session_count: usize,
    started_at: Option<u64>,
    client_ips: BTreeSet<String>,
}

fn merge_user_online(
    online: &mut BTreeMap<String, UserOnlineState>,
    user_id: &str,
    started_at: Option<u64>,
    client_ip: Option<&str>,
) {
    let state = online.entry(user_id.to_owned()).or_default();
    state.session_count = state.session_count.saturating_add(1);
    state.started_at = match (state.started_at, started_at) {
        (Some(current), Some(candidate)) => Some(current.min(candidate)),
        (None, candidate) => candidate,
        (current, None) => current,
    };
    if let Some(client_ip) = client_ip.filter(|value| !value.is_empty()) {
        state.client_ips.insert(client_ip.to_owned());
    }
}

async fn user_online_states(state: &AdminState) -> BTreeMap<String, UserOnlineState> {
    let mut online = BTreeMap::new();
    if let Some(runtime) = &state.runtime {
        if let Ok(sessions) = runtime.sessions().await {
            for session in sessions {
                merge_user_online(
                    &mut online,
                    &session.user_id,
                    session.started_at.parse::<u64>().ok(),
                    session.client_ip.as_deref(),
                );
            }
        }
    } else {
        for session in state.connections.sessions() {
            merge_user_online(
                &mut online,
                &session.user_id,
                Some(session.started_at),
                Some(&session.client_ip),
            );
        }
    }
    online
}

fn user_view(user: &rcaster_core::account::User, online: Option<&UserOnlineState>) -> Value {
    let online = online.cloned().unwrap_or_default();
    let now = now_timestamp().parse::<u64>().unwrap_or_default();
    json!({
        "user_id": user.user_id,
        "username": user.username,
        "mod_revision": user.mod_revision,
        "auth_version": user.auth_version,
        "enabled": user.enabled,
        "ntrip_enabled": user.ntrip_enabled,
        "web_enabled": user.web_enabled,
        "role": user.role,
        "created_at": user.created_at,
        "updated_at": user.updated_at,
        "online": online.session_count > 0,
        "online_since": online.started_at,
        "online_seconds": online.started_at.map(|started_at| now.saturating_sub(started_at)),
        "online_ips": online.client_ips.into_iter().collect::<Vec<_>>(),
        "online_session_count": online.session_count,
    })
}

async fn users_json(state: &AdminState, query: &BTreeMap<&str, &str>) -> Value {
    let snapshot = state.accounts.snapshot();
    let online = user_online_states(state).await;
    let search = query
        .get("search")
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty());
    let mut users = snapshot
        .users()
        .filter(|user| {
            search.as_deref().is_none_or(|search| {
                user.username.to_ascii_lowercase().contains(search)
                    || user.user_id.to_ascii_lowercase().contains(search)
            })
        })
        .collect::<Vec<_>>();
    users.sort_by(|left, right| {
        let left_online = online.contains_key(&left.user_id);
        let right_online = online.contains_key(&right.user_id);
        right_online
            .cmp(&left_online)
            .then_with(|| {
                left.username
                    .to_ascii_lowercase()
                    .cmp(&right.username.to_ascii_lowercase())
            })
            .then_with(|| left.user_id.cmp(&right.user_id))
    });
    let page_size = query
        .get("limit")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(25)
        .clamp(1, 500);
    let total = users.len();
    let total_pages = total.max(1).div_ceil(page_size);
    let requested_page = query
        .get("page")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(1)
        .max(1);
    let page = requested_page.min(total_pages);
    let offset = (page - 1) * page_size;
    let users = users
        .into_iter()
        .skip(offset)
        .take(page_size)
        .map(|user| user_view(user, online.get(&user.user_id)))
        .collect::<Vec<_>>();
    json!({
        "users": users,
        "page": page,
        "page_size": page_size,
        "total": total,
        "total_pages": total_pages,
        "search": query.get("search").copied().unwrap_or_default(),
    })
}

async fn mountpoints_json(state: &AdminState, query: &BTreeMap<&str, &str>) -> Value {
    let snapshot = state.accounts.snapshot();
    let online_nodes = active_source_nodes(state).await;
    let connections = source_connection_metadata(state, &snapshot).await;
    let search = query
        .get("search")
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty());
    let mut mountpoints = snapshot
        .mountpoints()
        .filter(|mountpoint| {
            search.as_deref().is_none_or(|search| {
                mountpoint.mountpoint.to_ascii_lowercase().contains(search)
                    || mountpoint_owner_username(&snapshot, &mountpoint.mountpoint)
                        .is_some_and(|owner| owner.to_ascii_lowercase().contains(search))
            })
        })
        .collect::<Vec<_>>();
    mountpoints.sort_by(|left, right| {
        left.mountpoint
            .to_ascii_lowercase()
            .cmp(&right.mountpoint.to_ascii_lowercase())
    });
    let page_size = query
        .get("limit")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(25)
        .clamp(1, 500);
    let total = mountpoints.len();
    let total_pages = total.max(1).div_ceil(page_size);
    let requested_page = query
        .get("page")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(1)
        .max(1);
    let page = requested_page.min(total_pages);
    let offset = (page - 1) * page_size;
    let mountpoints = mountpoints
        .into_iter()
        .skip(offset)
        .take(page_size)
        .map(|mountpoint| {
            mountpoint_view(
                mountpoint,
                &snapshot,
                online_nodes.get(&mountpoint.mountpoint).map(String::as_str),
                connections.get(&mountpoint.mountpoint),
            )
        })
        .collect::<Vec<_>>();
    json!({
        "mountpoints": mountpoints,
        "page": page,
        "page_size": page_size,
        "total": total,
        "total_pages": total_pages,
    })
}

fn mountpoint_view(
    mountpoint: &rcaster_core::account::Mountpoint,
    accounts: &rcaster_core::account::AccountSnapshot,
    online_caster_id: Option<&str>,
    connection: Option<&SourceConnectionMetadata>,
) -> Value {
    let owner_username = mountpoint
        .owner_user_id
        .as_deref()
        .and_then(|user_id| accounts.user_by_id(user_id))
        .or_else(|| accounts.user_by_username("admin"))
        .map(|user| user.username.clone());
    json!({
        "mountpoint": mountpoint.mountpoint,
        "owner_user_id": mountpoint.owner_user_id,
        "owner_username": owner_username,
        "online": online_caster_id.is_some(),
        "caster_id": online_caster_id
            .map(str::to_owned)
            .or_else(|| connection.and_then(|state| state.caster_id.clone())),
        "connected_at": connection.and_then(|state| state.connected_at.clone()),
        "source_ip": connection.and_then(|state| state.source_ip.clone()),
        "software": connection.and_then(|state| state.software.clone()),
        "has_ntrip1_password": mountpoint.ntrip1_upload_password_hash.is_some(),
        "mod_revision": mountpoint.mod_revision,
        "enabled": mountpoint.enabled,
        "advertise": mountpoint.advertise,
        "region": mountpoint.region,
        "latitude": mountpoint.latitude,
        "longitude": mountpoint.longitude,
        "coverage_radius_m": mountpoint.coverage_radius_m,
        "str_fields": mountpoint.str_fields,
        "source_expectation": mountpoint.source_expectation,
        "created_at": mountpoint.created_at,
        "updated_at": mountpoint.updated_at,
    })
}

fn parse_optional_number(body: &Value, key: &str) -> Result<Option<f64>, ()> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value.as_f64().map(Some).ok_or(()),
    }
}

fn generated_user_id() -> String {
    let bytes = rand::random::<[u8; 16]>();
    let encoded = bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format!("u_{encoded}")
}

fn validate_new_account(state: &AdminState, username: &str, password: &str) -> Option<Vec<u8>> {
    if !valid_new_username(username) {
        return Some(response(
            400,
            json!({
                "code": "USERNAME_INVALID",
                "message": "username must be 3-32 ASCII letters or digits and start with a letter"
            }),
        ));
    }
    if state
        .accounts
        .snapshot()
        .users()
        .any(|user| user.username.eq_ignore_ascii_case(username))
    {
        return Some(response(
            400,
            json!({"code":"USERNAME_TAKEN","message":"username already exists"}),
        ));
    }
    validate_new_password(username, password)
        .err()
        .map(password_error_response)
}

fn password_error_response(error: PasswordValidationError) -> Vec<u8> {
    let (code, message) = match error {
        PasswordValidationError::Length => (
            "PASSWORD_LENGTH_INVALID",
            "password must be 4 to 64 printable ASCII characters",
        ),
        PasswordValidationError::Characters => (
            "PASSWORD_INVALID_CHARACTERS",
            "password cannot contain spaces or colons",
        ),
        PasswordValidationError::Weak => (
            "PASSWORD_WEAK",
            "password is too weak or predictable; use numbers only or a stronger password",
        ),
    };
    response(400, json!({"code": code, "message": message}))
}

fn resolve_owner_user_id(state: &AdminState, body: &Value) -> Result<Option<String>, Vec<u8>> {
    let by_id = body.get("owner_user_id").and_then(Value::as_str);
    let by_name = body.get("owner_username").and_then(Value::as_str);
    if by_id.is_some() && by_name.is_some() {
        return Err(response(
            400,
            json!({
                "code": "OWNER_AMBIGUOUS",
                "message": "provide owner_username or owner_user_id, not both"
            }),
        ));
    }
    if let Some(username) = by_name {
        let snapshot = state.accounts.snapshot();
        let user = snapshot
            .users()
            .find(|user| user.enabled && user.username.eq_ignore_ascii_case(username))
            .ok_or_else(|| {
                response(
                    400,
                    json!({"code":"OWNER_NOT_FOUND","message":"owner username does not exist"}),
                )
            })?;
        return Ok(Some(user.user_id.clone()));
    }
    if let Some(user_id) = by_id {
        if state
            .accounts
            .snapshot()
            .user_by_id(user_id)
            .is_none_or(|user| !user.enabled)
        {
            return Err(response(
                400,
                json!({"code":"OWNER_NOT_FOUND","message":"owner user does not exist"}),
            ));
        }
        return Ok(Some(user_id.to_owned()));
    }
    let snapshot = state.accounts.snapshot();
    let admin = snapshot
        .users()
        .find(|user| user.enabled && user.role == UserRole::Admin && user.username == "admin")
        .or_else(|| {
            snapshot
                .users()
                .find(|user| user.enabled && user.role == UserRole::Admin)
        })
        .ok_or_else(|| {
            response(
                400,
                json!({
                    "code": "ADMIN_OWNER_MISSING",
                    "message": "no enabled administrator is available as the default owner"
                }),
            )
        })?;
    Ok(Some(admin.user_id.clone()))
}

fn parse_optional_str_fields(body: &Value) -> Result<Option<MountpointStrConfig>, ()> {
    match body.get("str_fields") {
        None | Some(Value::Null) => Ok(None),
        Some(value) => serde_json::from_value(value.clone())
            .map(Some)
            .map_err(|_| ()),
    }
}

fn strip_path_segment<'a>(path: &'a str, prefix: &str, suffix: &str) -> Option<&'a str> {
    path.strip_prefix(prefix)?
        .strip_suffix(suffix)
        .filter(|segment| !segment.is_empty())
}

fn account_error_response(error: AccountDirectoryError) -> Vec<u8> {
    match error {
        AccountDirectoryError::Conflict => response(
            409,
            json!({"code":"CONFLICT","message":"account revision conflict"}),
        ),
        AccountDirectoryError::NotFound => response(
            404,
            json!({"code":"NOT_FOUND","message":"account record not found"}),
        ),
        AccountDirectoryError::InUse => response(
            409,
            json!({"code":"ACCOUNT_IN_USE","message":"account record is still in use"}),
        ),
        AccountDirectoryError::InvalidRecord | AccountDirectoryError::Account(_) => response(
            400,
            json!({"code":"BAD_REQUEST","message":"invalid account record"}),
        ),
        _ => response(
            503,
            json!({"code":"UNAVAILABLE","message":"account directory unavailable"}),
        ),
    }
}

async fn standalone_account_write(
    state: &AdminState,
    access: &Access,
    source_ip: Option<std::net::IpAddr>,
    method: &str,
    path: &str,
    headers: &[&str],
    body: &str,
) -> Option<Vec<u8>> {
    if method == "POST" && path == "/admin/v1/users" {
        let body = serde_json::from_str::<Value>(body).ok()?;
        if body.get("user_id").is_some() {
            return Some(response(
                400,
                json!({"code":"BAD_REQUEST","message":"user_id is assigned by the server"}),
            ));
        }
        let user_id = generated_user_id();
        let username = body.get("username")?.as_str()?.to_owned();
        let password = body.get("password")?.as_str()?.to_owned();
        if let Some(error) = validate_new_account(state, &username, &password) {
            return Some(error);
        }
        let password_hash = tokio::task::spawn_blocking(move || hash_password(&password))
            .await
            .ok()?
            .ok()?;
        let role = match body.get("role").and_then(Value::as_str) {
            Some("admin") => UserRole::Admin,
            Some("user") | None => UserRole::User,
            Some(_) => {
                return Some(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid role"}),
                ));
            }
        };
        let now = now_timestamp();
        let user = User {
            schema_version: 1,
            mod_revision: 0,
            user_id: user_id.clone(),
            username,
            password_hash,
            auth_version: 1,
            enabled: body.get("enabled").and_then(Value::as_bool).unwrap_or(true),
            ntrip_enabled: body
                .get("ntrip_enabled")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            web_enabled: body
                .get("web_enabled")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            role,
            created_at: now.clone(),
            updated_at: now,
        };
        return Some(match state.accounts.upsert_user(user, None).await {
            Ok(revision) => {
                audit(
                    state,
                    source_ip,
                    access_actor(access),
                    "user.create",
                    &user_id,
                    "success",
                    json!({"username": body["username"]}),
                );
                response(201, json!({"revision": revision, "user_id": user_id}))
            }
            Err(error) => {
                audit(
                    state,
                    source_ip,
                    access_actor(access),
                    "user.create",
                    &user_id,
                    "failure",
                    json!({"error": error.to_string()}),
                );
                account_error_response(error)
            }
        });
    }
    if method == "PATCH" && path.starts_with("/admin/v1/users/") {
        let user_id = &path["/admin/v1/users/".len()..];
        let Some(revision) = header(headers, "if-match").and_then(parse_revision) else {
            return Some(response(
                428,
                json!({"code":"PRECONDITION_REQUIRED","message":"If-Match required"}),
            ));
        };
        let body = serde_json::from_str::<Value>(body).ok()?;
        let current = state.accounts.snapshot().user_by_id(user_id).cloned()?;
        let mut updated = current.clone();
        if body
            .get("username")
            .and_then(Value::as_str)
            .is_some_and(|username| username != current.username)
        {
            return Some(response(
                400,
                json!({"code":"BAD_REQUEST","message":"username cannot be changed"}),
            ));
        }
        if let Some(password) = body.get("password").and_then(Value::as_str) {
            if let Err(error) = validate_new_password(&current.username, password) {
                return Some(password_error_response(error));
            }
            let password = password.to_owned();
            let password_hash = tokio::task::spawn_blocking(move || hash_password(&password))
                .await
                .ok()?
                .ok()?;
            updated.password_hash = password_hash;
            updated.auth_version = updated.auth_version.saturating_add(1);
        }
        if let Some(role) = body.get("role").and_then(Value::as_str) {
            let role = match role {
                "admin" => UserRole::Admin,
                "user" => UserRole::User,
                _ => {
                    return Some(response(
                        400,
                        json!({"code":"BAD_REQUEST","message":"invalid role"}),
                    ));
                }
            };
            if role != updated.role {
                updated.role = role;
                updated.auth_version = updated.auth_version.saturating_add(1);
            }
        }
        if let Some(enabled) = body.get("enabled").and_then(Value::as_bool)
            && enabled != updated.enabled
        {
            updated.enabled = enabled;
            updated.auth_version = updated.auth_version.saturating_add(1);
        }
        if let Some(enabled) = body.get("ntrip_enabled").and_then(Value::as_bool) {
            updated.ntrip_enabled = enabled;
        }
        if let Some(enabled) = body.get("web_enabled").and_then(Value::as_bool)
            && updated.web_enabled != enabled
        {
            updated.web_enabled = enabled;
            updated.auth_version = updated.auth_version.saturating_add(1);
        }
        updated.updated_at = now_timestamp();
        return Some(
            match state.accounts.upsert_user(updated, Some(revision)).await {
                Ok(revision) => {
                    if body.get("enabled").and_then(Value::as_bool) == Some(false)
                        || body.get("ntrip_enabled").and_then(Value::as_bool) == Some(false)
                    {
                        state.connections.cancel_user(user_id);
                    }
                    if body.get("enabled").and_then(Value::as_bool) == Some(false)
                        || body.get("web_enabled").and_then(Value::as_bool) == Some(false)
                    {
                        state.connections.cancel_web_user(user_id);
                    }
                    audit(
                        state,
                        source_ip,
                        access_actor(access),
                        "user.update",
                        user_id,
                        "success",
                        json!({"revision": revision}),
                    );
                    response(200, json!({"revision": revision}))
                }
                Err(error) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(access),
                        "user.update",
                        user_id,
                        "failure",
                        json!({"error": error.to_string()}),
                    );
                    account_error_response(error)
                }
            },
        );
    }
    if method == "DELETE" && path.starts_with("/admin/v1/users/") {
        let user_id = &path["/admin/v1/users/".len()..];
        let Some(revision) = header(headers, "if-match").and_then(parse_revision) else {
            return Some(response(
                428,
                json!({"code":"PRECONDITION_REQUIRED","message":"If-Match required"}),
            ));
        };
        return Some(match state.accounts.delete_user(user_id, revision).await {
            Ok(()) => {
                state.connections.cancel_user(user_id);
                state.connections.cancel_web_user(user_id);
                audit(
                    state,
                    source_ip,
                    access_actor(access),
                    "user.delete",
                    user_id,
                    "success",
                    json!({}),
                );
                response(204, Value::Null)
            }
            Err(error) => {
                audit(
                    state,
                    source_ip,
                    access_actor(access),
                    "user.delete",
                    user_id,
                    "failure",
                    json!({"error": error.to_string()}),
                );
                account_error_response(error)
            }
        });
    }
    if method == "POST" && path == "/admin/v1/mountpoints" {
        let body = serde_json::from_str::<Value>(body).ok()?;
        let mountpoint_name = body.get("mountpoint")?.as_str()?.to_owned();
        if !valid_new_mountpoint(&mountpoint_name) {
            return Some(response(
                400,
                json!({
                    "code": "MOUNTPOINT_INVALID",
                    "message": "mountpoint must be 3-64 ASCII letters or digits"
                }),
            ));
        }
        if state
            .accounts
            .snapshot()
            .mountpoint(&mountpoint_name)
            .is_some()
        {
            return Some(response(
                409,
                json!({
                    "code": "MOUNTPOINT_TAKEN",
                    "message": "mountpoint already exists"
                }),
            ));
        }
        let owner_user_id = match resolve_owner_user_id(state, &body) {
            Ok(owner) => owner,
            Err(error) => return Some(error),
        };
        let upload_password = body
            .get("ntrip1_upload_password")
            .and_then(Value::as_str)
            .filter(|password| !password.is_empty())
            .map(str::to_owned);
        if upload_password.is_none() {
            return Some(response(
                400,
                json!({
                    "code": "MOUNTPOINT_PASSWORD_REQUIRED",
                    "message": "an NTRIP 1 upload password is required"
                }),
            ));
        }
        if let Some(password) = upload_password.as_deref()
            && let Err(error) = validate_upload_password(password)
        {
            return Some(password_error_response(error));
        }
        let ntrip1_upload_password_hash = match upload_password {
            Some(password) => Some(
                tokio::task::spawn_blocking(move || hash_password(&password))
                    .await
                    .ok()?
                    .ok()?,
            ),
            _ => None,
        };
        let now = now_timestamp();
        let mountpoint = Mountpoint {
            schema_version: 1,
            mod_revision: 0,
            mountpoint: mountpoint_name.clone(),
            owner_user_id,
            enabled: body.get("enabled").and_then(Value::as_bool).unwrap_or(true),
            ntrip1_upload_password_hash,
            advertise: body
                .get("advertise")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            region: body
                .get("region")
                .and_then(Value::as_str)
                .map(str::to_owned),
            latitude: parse_optional_number(&body, "latitude").ok()?,
            longitude: parse_optional_number(&body, "longitude").ok()?,
            coverage_radius_m: parse_optional_number(&body, "coverage_radius_m").ok()?,
            str_fields: parse_optional_str_fields(&body).ok()?,
            source_expectation: body
                .get("source_expectation")
                .filter(|value| !value.is_null())
                .cloned()
                .and_then(|value| serde_json::from_value(value).ok()),
            created_at: now.clone(),
            updated_at: now,
        };
        return Some(
            match state.accounts.upsert_mountpoint(mountpoint, None).await {
                Ok(revision) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(access),
                        "mountpoint.create",
                        &mountpoint_name,
                        "success",
                        json!({}),
                    );
                    response(201, json!({"revision": revision}))
                }
                Err(error) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(access),
                        "mountpoint.create",
                        &mountpoint_name,
                        "failure",
                        json!({"error": error.to_string()}),
                    );
                    account_error_response(error)
                }
            },
        );
    }
    if method == "PATCH" && path.starts_with("/admin/v1/mountpoints/") {
        let mountpoint_name = &path["/admin/v1/mountpoints/".len()..];
        let Some(revision) = header(headers, "if-match").and_then(parse_revision) else {
            return Some(response(
                428,
                json!({"code":"PRECONDITION_REQUIRED","message":"If-Match required"}),
            ));
        };
        let body = serde_json::from_str::<Value>(body).ok()?;
        let mut updated = state
            .accounts
            .snapshot()
            .mountpoint(mountpoint_name)?
            .clone();
        let disabling = body.get("enabled").and_then(Value::as_bool) == Some(false);
        if !disabling && state.hub.source_profile(mountpoint_name).is_some() {
            return Some(response(
                409,
                json!({"code":"ACTIVE_SOURCE","message":"mountpoint has an active source"}),
            ));
        }
        if let Some(value) = body.get("mountpoint")
            && value.as_str() != Some(mountpoint_name)
        {
            return Some(response(
                400,
                json!({"code":"BAD_REQUEST","message":"mountpoint cannot be renamed"}),
            ));
        }
        if body.get("owner_user_id").is_some() || body.get("owner_username").is_some() {
            updated.owner_user_id = match resolve_owner_user_id(state, &body) {
                Ok(owner) => owner,
                Err(error) => return Some(error),
            };
        }
        if let Some(enabled) = body.get("enabled").and_then(Value::as_bool) {
            updated.enabled = enabled;
        }
        if let Some(advertise) = body.get("advertise").and_then(Value::as_bool) {
            updated.advertise = advertise;
        }
        if let Some(region) = body.get("region") {
            updated.region = region.as_str().map(str::to_owned);
        }
        if body.get("latitude").is_some() {
            let Ok(latitude) = parse_optional_number(&body, "latitude") else {
                return Some(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid latitude"}),
                ));
            };
            updated.latitude = latitude;
        }
        if body.get("longitude").is_some() {
            let Ok(longitude) = parse_optional_number(&body, "longitude") else {
                return Some(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid longitude"}),
                ));
            };
            updated.longitude = longitude;
        }
        if body.get("coverage_radius_m").is_some() {
            let Ok(coverage_radius_m) = parse_optional_number(&body, "coverage_radius_m") else {
                return Some(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid coverage radius"}),
                ));
            };
            updated.coverage_radius_m = coverage_radius_m;
        }
        if body.get("str_fields").is_some() {
            let Ok(str_fields) = parse_optional_str_fields(&body) else {
                return Some(response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"invalid STR fields"}),
                ));
            };
            updated.str_fields = str_fields;
        }
        if let Some(value) = body.get("source_expectation") {
            updated.source_expectation = if value.is_null() {
                None
            } else {
                match serde_json::from_value::<SourceExpectation>(value.clone()) {
                    Ok(expectation) => Some(expectation),
                    Err(_) => {
                        return Some(response(
                            400,
                            json!({"code":"BAD_REQUEST","message":"invalid source expectation"}),
                        ));
                    }
                }
            };
        }
        if let Some(password) = body
            .get("ntrip1_upload_password")
            .and_then(Value::as_str)
            .filter(|password| !password.is_empty())
        {
            if let Err(error) = validate_upload_password(password) {
                return Some(password_error_response(error));
            }
            let password = password.to_owned();
            let Ok(Ok(hash)) = tokio::task::spawn_blocking(move || hash_password(&password)).await
            else {
                return Some(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":"password hashing unavailable"}),
                ));
            };
            updated.ntrip1_upload_password_hash = Some(hash);
        }
        if body
            .get("ntrip1_upload_password")
            .is_some_and(Value::is_null)
        {
            updated.ntrip1_upload_password_hash = None;
        }
        if updated.owner_user_id.is_none() && updated.ntrip1_upload_password_hash.is_none() {
            return Some(response(
                400,
                json!({
                    "code": "SOURCE_AUTH_REQUIRED",
                    "message": "choose an owner account or set an NTRIP 1 password"
                }),
            ));
        }
        updated.updated_at = now_timestamp();
        return Some(
            match state
                .accounts
                .upsert_mountpoint(updated, Some(revision))
                .await
            {
                Ok(revision) => {
                    let disconnect_pending = disabling
                        && state.hub.source_profile(mountpoint_name).is_some()
                        && !state.connections.cancel_source(mountpoint_name);
                    audit(
                        state,
                        source_ip,
                        access_actor(access),
                        "mountpoint.update",
                        mountpoint_name,
                        if disconnect_pending {
                            "partial"
                        } else {
                            "success"
                        },
                        json!({
                            "revision": revision,
                            "disconnect_pending": disconnect_pending,
                        }),
                    );
                    response(
                        if disconnect_pending { 503 } else { 200 },
                        json!({
                            "revision": revision,
                            "disconnect_pending": disconnect_pending,
                        }),
                    )
                }
                Err(error) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(access),
                        "mountpoint.update",
                        mountpoint_name,
                        "failure",
                        json!({"error": error.to_string()}),
                    );
                    account_error_response(error)
                }
            },
        );
    }
    if method == "DELETE" && path.starts_with("/admin/v1/mountpoints/") {
        let mountpoint_name = &path["/admin/v1/mountpoints/".len()..];
        let Some(revision) = header(headers, "if-match").and_then(parse_revision) else {
            return Some(response(
                428,
                json!({"code":"PRECONDITION_REQUIRED","message":"If-Match required"}),
            ));
        };
        if state.hub.source_profile(mountpoint_name).is_some() {
            return Some(response(
                409,
                json!({"code":"ACTIVE_SOURCE","message":"mountpoint has an active source"}),
            ));
        }
        return Some(
            match state
                .accounts
                .delete_mountpoint(mountpoint_name, revision)
                .await
            {
                Ok(()) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(access),
                        "mountpoint.delete",
                        mountpoint_name,
                        "success",
                        json!({}),
                    );
                    response(204, Value::Null)
                }
                Err(error) => {
                    audit(
                        state,
                        source_ip,
                        access_actor(access),
                        "mountpoint.delete",
                        mountpoint_name,
                        "failure",
                        json!({"error": error.to_string()}),
                    );
                    account_error_response(error)
                }
            },
        );
    }
    None
}

fn blacklist_directory_error_response(error: AccountDirectoryError) -> Vec<u8> {
    match error {
        AccountDirectoryError::Blacklist(crate::blacklist::BlacklistError::Conflict) => response(
            409,
            json!({"code":"CONFLICT","message":"blacklist revision conflict"}),
        ),
        AccountDirectoryError::Blacklist(crate::blacklist::BlacklistError::NotFound) => response(
            404,
            json!({"code":"NOT_FOUND","message":"blacklist rule not found"}),
        ),
        AccountDirectoryError::Blacklist(crate::blacklist::BlacklistError::InvalidConfig) => {
            response(
                400,
                json!({"code":"BAD_REQUEST","message":"invalid blacklist rule"}),
            )
        }
        _ => response(
            503,
            json!({"code":"UNAVAILABLE","message":"blacklist store unavailable"}),
        ),
    }
}

fn now_timestamp() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .to_string()
}

fn random_request_id() -> String {
    rand::random::<[u8; 16]>()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn audit(
    state: &AdminState,
    source_ip: Option<std::net::IpAddr>,
    actor: &str,
    action: &str,
    target: &str,
    result: &str,
    details: Value,
) {
    state.audit.record(AuditEvent {
        timestamp: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        request_id: REQUEST_ID
            .try_with(Clone::clone)
            .unwrap_or_else(|_| random_request_id()),
        actor: actor.to_owned(),
        source_ip: source_ip.map(|ip| ip.to_string()),
        action: action.to_owned(),
        target: target.to_owned(),
        result: result.to_owned(),
        details,
    });
}

fn access_actor(access: &Access) -> &str {
    match access {
        Access::Service => "service",
        Access::Admin(identity) => &identity.username,
    }
}

fn upgrade_actor(access: &Access) -> &str {
    match access {
        Access::Service => "service",
        Access::Admin(identity) => &identity.user_id,
    }
}

fn operation_cancel_allowed(access: &Access, operation: &Value) -> bool {
    let Access::Admin(identity) = access else {
        return false;
    };
    operation["created_by"].as_str() == Some(identity.user_id.as_str())
        || identity.scopes.iter().any(|scope| scope == "cluster:admin")
}

struct SourceEntry {
    record: rcaster_core::str_record::StrRecord,
    caster_id: String,
    region: Option<String>,
    admission: Option<SourceAdmissionSummary>,
    owner_username: Option<String>,
    source_ip: Option<String>,
    software: Option<String>,
    ntrip_version: Option<String>,
    connected_at: Option<String>,
}

#[derive(Clone, Default)]
struct SourceConnectionMetadata {
    owner_username: Option<String>,
    caster_id: Option<String>,
    source_ip: Option<String>,
    software: Option<String>,
    ntrip_version: Option<String>,
    connected_at: Option<String>,
}

fn mountpoint_owner_username(
    accounts: &rcaster_core::account::AccountSnapshot,
    mountpoint: &str,
) -> Option<String> {
    let owner_user_id = accounts
        .mountpoint(mountpoint)
        .and_then(|mountpoint| mountpoint.owner_user_id.as_deref());
    owner_user_id
        .and_then(|user_id| accounts.user_by_id(user_id))
        .or_else(|| accounts.user_by_username("admin"))
        .map(|user| user.username.clone())
}

async fn source_connection_metadata(
    state: &AdminState,
    accounts: &rcaster_core::account::AccountSnapshot,
) -> BTreeMap<String, SourceConnectionMetadata> {
    let mut metadata = BTreeMap::new();
    if let Some(runtime) = &state.runtime
        && let Ok(sessions) = runtime.sessions().await
    {
        for session in sessions
            .into_iter()
            .filter(|session| matches!(session.session_type, crate::admission::SessionType::Source))
        {
            metadata.insert(
                session.mountpoint.clone(),
                SourceConnectionMetadata {
                    owner_username: mountpoint_owner_username(accounts, &session.mountpoint),
                    caster_id: Some(session.caster_id),
                    source_ip: session.client_ip,
                    software: session.software,
                    ntrip_version: session.ntrip_version,
                    connected_at: Some(session.started_at),
                },
            );
        }
    }
    for session in state
        .connections
        .sessions()
        .into_iter()
        .filter(|session| session.session_type == "source")
    {
        metadata.insert(
            session.mountpoint.clone(),
            SourceConnectionMetadata {
                owner_username: mountpoint_owner_username(accounts, &session.mountpoint),
                caster_id: Some(state.caster_id.clone()),
                source_ip: Some(session.client_ip),
                software: session.software,
                ntrip_version: Some(session.ntrip_version),
                connected_at: Some(session.started_at.to_string()),
            },
        );
    }
    metadata
}

async fn active_source_nodes(state: &AdminState) -> BTreeMap<String, String> {
    let mut nodes = state
        .hub
        .active_sources()
        .into_iter()
        .map(|mountpoint| (mountpoint, state.caster_id.clone()))
        .collect::<BTreeMap<_, _>>();
    if let Some(runtime) = &state.runtime {
        for record in runtime.sourcetable_records().await {
            if let Some(route) = runtime.source_route(&record.mountpoint).await {
                nodes.insert(record.mountpoint, route.caster_id);
            }
        }
    }
    nodes
}

async fn sources(state: &AdminState, query: &BTreeMap<&str, &str>) -> Result<Value, &'static str> {
    let primary_format = query
        .get("primary_format")
        .map(|value| value.to_ascii_lowercase());
    if primary_format.as_deref().is_some_and(|format| {
        !matches!(
            format,
            "rtcm3" | "rtcm2" | "binex" | "cmr" | "nmea" | "unknown"
        )
    }) {
        return Err("invalid primary_format");
    }
    let limit = query
        .get("limit")
        .map(|value| value.parse::<usize>())
        .transpose()
        .map_err(|_| "invalid limit")?
        .unwrap_or(100);
    if limit == 0 || limit > 500 {
        return Err("limit must be between 1 and 500");
    }
    let validation_result = query.get("validation_result").copied();
    if validation_result.is_some_and(|result| !matches!(result, "pass" | "warn" | "fail")) {
        return Err("invalid validation_result");
    }
    let expected_format_mismatch = match query.get("expected_format_mismatch").copied() {
        None => None,
        Some("true") => Some(true),
        Some("false") => Some(false),
        Some(_) => return Err("invalid expected_format_mismatch"),
    };
    let mountpoint_search = query
        .get("mountpoint")
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty());
    if mountpoint_search.as_deref().is_some_and(|value| {
        value.len() > 64 || !value.bytes().all(|byte| byte.is_ascii_alphanumeric())
    }) {
        return Err("invalid mountpoint search");
    }
    let msm_version = query
        .get("msm_version")
        .map(|value| value.parse::<u8>())
        .transpose()
        .map_err(|_| "invalid msm_version")?;
    if msm_version.is_some_and(|version| !(1..=7).contains(&version)) {
        return Err("msm_version must be between 1 and 7");
    }
    let accounts = state.accounts.snapshot();
    let connection_metadata = source_connection_metadata(state, &accounts).await;
    let mut entries = state
        .hub
        .sourcetable_records()
        .into_iter()
        .map(|record| {
            let admission = state
                .hub
                .source_profile(&record.mountpoint)
                .map(|profile| SourceAdmissionSummary::from_profile(&profile, &[]));
            let entry = SourceEntry {
                region: accounts
                    .mountpoint(&record.mountpoint)
                    .and_then(|mountpoint| mountpoint.region.clone()),
                owner_username: connection_metadata
                    .get(&record.mountpoint)
                    .and_then(|metadata| metadata.owner_username.clone())
                    .or_else(|| mountpoint_owner_username(&accounts, &record.mountpoint)),
                source_ip: connection_metadata
                    .get(&record.mountpoint)
                    .and_then(|metadata| metadata.source_ip.clone()),
                software: connection_metadata
                    .get(&record.mountpoint)
                    .and_then(|metadata| metadata.software.clone()),
                ntrip_version: connection_metadata
                    .get(&record.mountpoint)
                    .and_then(|metadata| metadata.ntrip_version.clone()),
                connected_at: connection_metadata
                    .get(&record.mountpoint)
                    .and_then(|metadata| metadata.connected_at.clone()),
                record,
                caster_id: state.caster_id.clone(),
                admission,
            };
            (entry.record.mountpoint.clone(), entry)
        })
        .collect::<BTreeMap<_, _>>();
    if let Some(runtime) = &state.runtime {
        for record in runtime.sourcetable_records().await {
            let route = runtime.source_route(&record.mountpoint).await;
            let caster_id = route
                .as_ref()
                .map(|route| route.caster_id.clone())
                .unwrap_or_default();
            let admission = route.and_then(|route| route.admission);
            let region = accounts
                .mountpoint(&record.mountpoint)
                .and_then(|mountpoint| mountpoint.region.clone());
            entries.insert(
                record.mountpoint.clone(),
                SourceEntry {
                    owner_username: connection_metadata
                        .get(&record.mountpoint)
                        .and_then(|metadata| metadata.owner_username.clone())
                        .or_else(|| mountpoint_owner_username(&accounts, &record.mountpoint)),
                    source_ip: connection_metadata
                        .get(&record.mountpoint)
                        .and_then(|metadata| metadata.source_ip.clone()),
                    software: connection_metadata
                        .get(&record.mountpoint)
                        .and_then(|metadata| metadata.software.clone()),
                    ntrip_version: connection_metadata
                        .get(&record.mountpoint)
                        .and_then(|metadata| metadata.ntrip_version.clone()),
                    connected_at: connection_metadata
                        .get(&record.mountpoint)
                        .and_then(|metadata| metadata.connected_at.clone()),
                    record,
                    caster_id,
                    region,
                    admission,
                },
            );
        }
    }
    let caster_id = query.get("caster_id").copied();
    let region = query.get("region").copied();
    let cursor = query.get("cursor").copied();
    let filtered = entries
        .into_values()
        .filter(|entry| {
            mountpoint_search
                .as_deref()
                .is_none_or(|name| entry.record.mountpoint.to_ascii_lowercase().contains(name))
                && primary_format
                    .as_deref()
                    .is_none_or(|format| source_format(&entry.record.format) == format)
                && caster_id.is_none_or(|caster_id| entry.caster_id == caster_id)
                && region.is_none_or(|region| entry.region.as_deref() == Some(region))
                && validation_result.is_none_or(|result| {
                    entry
                        .admission
                        .as_ref()
                        .is_some_and(|admission| admission.validation_result == result)
                })
                && expected_format_mismatch.is_none_or(|expected| {
                    entry
                        .admission
                        .as_ref()
                        .is_some_and(|admission| admission.expected_format_mismatch == expected)
                })
                && msm_version.is_none_or(|version| {
                    entry
                        .admission
                        .as_ref()
                        .is_some_and(|admission| admission.msm_versions.contains(&version))
                })
                && cursor.is_none_or(|cursor| entry.record.mountpoint.as_str() > cursor)
        })
        .collect::<Vec<_>>();
    let next_cursor =
        (filtered.len() > limit).then(|| filtered[limit - 1].record.mountpoint.clone());
    let records = filtered
        .into_iter()
        .take(limit)
        .map(|entry| {
            let mut record = serde_json::to_value(entry.record).unwrap_or(Value::Null);
            if let Some(object) = record.as_object_mut() {
                object.insert("caster_id".to_owned(), Value::String(entry.caster_id));
                object.insert(
                    "region".to_owned(),
                    entry.region.map(Value::String).unwrap_or(Value::Null),
                );
                object.insert(
                    "admission".to_owned(),
                    serde_json::to_value(entry.admission).unwrap_or(Value::Null),
                );
                object.insert(
                    "owner_username".to_owned(),
                    entry
                        .owner_username
                        .map(Value::String)
                        .unwrap_or(Value::Null),
                );
                object.insert(
                    "source_ip".to_owned(),
                    entry.source_ip.map(Value::String).unwrap_or(Value::Null),
                );
                object.insert(
                    "software".to_owned(),
                    entry.software.map(Value::String).unwrap_or(Value::Null),
                );
                object.insert(
                    "ntrip_version".to_owned(),
                    entry
                        .ntrip_version
                        .map(Value::String)
                        .unwrap_or(Value::Null),
                );
                object.insert(
                    "connected_at".to_owned(),
                    entry.connected_at.map(Value::String).unwrap_or(Value::Null),
                );
            }
            record
        })
        .collect::<Vec<_>>();
    Ok(json!({"sources": records, "next_cursor": next_cursor}))
}

fn source_format(value: &str) -> &'static str {
    if value.starts_with("RTCM 3") {
        "rtcm3"
    } else if value.starts_with("RTCM 2") {
        "rtcm2"
    } else if value.starts_with("BINEX") {
        "binex"
    } else if value.starts_with("CMR") {
        "cmr"
    } else if value.starts_with("NMEA") {
        "nmea"
    } else {
        "unknown"
    }
}

fn parse_query(query: &str) -> BTreeMap<&str, &str> {
    query
        .split('&')
        .filter(|part| !part.is_empty())
        .filter_map(|part| part.split_once('='))
        .collect()
}

async fn source(
    state: &AdminState,
    mountpoint: &str,
) -> Option<rcaster_core::str_record::StrRecord> {
    if let Some(record) = state
        .hub
        .sourcetable_records()
        .into_iter()
        .find(|record| record.mountpoint == mountpoint)
    {
        return Some(record);
    }
    if let Some(runtime) = &state.runtime {
        return runtime
            .sourcetable_records()
            .await
            .into_iter()
            .find(|record| record.mountpoint == mountpoint);
    }
    None
}

async fn stream_summary(state: &AdminState, mountpoint: &str) -> Option<Value> {
    let record = source(state, mountpoint).await?;
    Some(json!({
        "mountpoint": mountpoint,
        "subscribers": state.hub.subscriber_count(mountpoint).unwrap_or_default(),
        "str": record,
        "profile": state.hub.source_profile(mountpoint).map(|profile| profile_view(&profile)),
        "health": state.hub.source_health(mountpoint).map(|health| json!({
            "packets": health.packets,
            "bytes": health.bytes,
            "last_packet_age_seconds": health.last_packet_age_seconds,
            "bitrate_bps": health.bitrate_bps,
            "stream_health_warning": health.warning_codes != 0,
            "warning_codes": health.warning_codes,
            "last_correction_age_seconds": health.last_correction_age_seconds,
            "valid_frame_ratio": health.valid_frame_ratio,
            "crc_error_ratio": health.crc_error_ratio,
        })),
    }))
}

async fn operation_preview(
    state: &AdminState,
    runtime: &SharedClusterRuntime,
    body: &Value,
) -> Result<Value, (u16, String)> {
    if body.get("action").and_then(Value::as_str) != Some("config.rollback") {
        let manager = OperationManager::new(
            runtime.clone(),
            state.accounts.clone(),
            state.cluster_id.clone(),
            state.caster_id.clone(),
            Some(Arc::clone(&state.ready)),
        )
        .with_connections(Arc::clone(&state.connections));
        return manager.preview(body).await;
    }
    let Some(target_generation) = body.get("generation").and_then(Value::as_u64) else {
        return Err((400, "generation is required".to_owned()));
    };
    let Some(current) = runtime.config_snapshot().await else {
        return Err((503, "config unavailable".to_owned()));
    };
    let Some(target) = runtime
        .config_revisions(500)
        .await
        .ok()
        .and_then(|revisions| {
            revisions
                .into_iter()
                .find(|revision| revision.config.generation == target_generation)
        })
    else {
        return Err((404, "target config revision not found".to_owned()));
    };
    Ok(json!({
        "action": "config.rollback",
        "current_generation": current.config.generation,
        "target_generation": target_generation,
        "result_generation": current.config.generation.saturating_add(1),
        "target_config": target.config,
    }))
}

fn response(status: u16, body: Value) -> Vec<u8> {
    response_with_headers(status, body, &[])
}

async fn handle_pki_join_requests(
    state: &AdminState,
    access: &Access,
    method: &str,
    path: &str,
    body: &str,
) -> io::Result<Vec<u8>> {
    let Access::Admin(identity) = access else {
        return Ok(response(
            403,
            json!({"code":"FORBIDDEN","message":"administrator account required"}),
        ));
    };
    let Some(pki) = &state.pki_admin else {
        return Ok(response(
            503,
            json!({"code":"UNAVAILABLE","message":"PKI enrollment store unavailable"}),
        ));
    };
    if method == "GET" && path == "/admin/v1/pki/join-requests" {
        let mut client = pki.client.clone();
        let requests = match list_requests(&mut client, &pki.cluster_id).await {
            Ok(requests) => requests,
            Err(error) => {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":error.to_string()}),
                ));
            }
        };
        return Ok(response(
            200,
            json!({
                "requests": requests
                    .into_iter()
                    .map(|stored| stored.record)
                    .collect::<Vec<_>>()
            }),
        ));
    }
    let Some(rest) = path.strip_prefix("/admin/v1/pki/join-requests/") else {
        return Ok(response(404, json!({"code":"NOT_FOUND"})));
    };
    let Some((request_id, action)) = rest.rsplit_once('/') else {
        return Ok(response(404, json!({"code":"NOT_FOUND"})));
    };
    if request_id.is_empty() || !matches!(action, "approve" | "reject") {
        return Ok(response(404, json!({"code":"NOT_FOUND"})));
    }
    let mut client = pki.client.clone();
    let mut stored = match load_request(&mut client, &pki.cluster_id, request_id).await {
        Ok(Some(stored)) => stored,
        Ok(None) => return Ok(response(404, json!({"code":"NOT_FOUND"}))),
        Err(error) => {
            return Ok(response(
                503,
                json!({"code":"UNAVAILABLE","message":error.to_string()}),
            ));
        }
    };
    if action == "approve" {
        let requests = match list_requests(&mut client, &pki.cluster_id).await {
            Ok(requests) => requests,
            Err(error) => {
                return Ok(response(
                    503,
                    json!({"code":"UNAVAILABLE","message":error.to_string()}),
                ));
            }
        };
        if requests.iter().any(|candidate| {
            candidate.record.request_id != stored.record.request_id
                && candidate.record.caster_id == stored.record.caster_id
                && matches!(
                    candidate.record.state,
                    EnrollmentState::Approved | EnrollmentState::Issued | EnrollmentState::Active
                )
        }) {
            return Ok(response(
                409,
                json!({
                    "code": "IDENTITY_CONFLICT",
                    "message": "caster_id already has an approved or active certificate"
                }),
            ));
        }
    }
    let now = now_timestamp().parse::<i64>().unwrap_or_default();
    let transition = if action == "approve" {
        stored.record.approve(&identity.username, now)
    } else {
        let reason = serde_json::from_str::<Value>(body)
            .ok()
            .and_then(|body| {
                body.get("reason")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| "administrator rejected enrollment".to_owned());
        stored.record.reject(&reason, now)
    };
    if let Err(error) = transition {
        return Ok(response(
            409,
            json!({"code":"INVALID_STATE","message":error.to_string()}),
        ));
    }
    let updated = match replace_request(&mut client, &stored).await {
        Ok(updated) => updated,
        Err(error) => {
            return Ok(response(
                409,
                json!({"code":"REQUEST_CHANGED","message":error.to_string()}),
            ));
        }
    };
    audit(
        state,
        None,
        &identity.username,
        if action == "approve" {
            "pki.join.approve"
        } else {
            "pki.join.reject"
        },
        &stored.record.request_id,
        "success",
        json!({
            "caster_id": stored.record.caster_id,
            "public_key_fingerprint": stored.record.public_key_fingerprint,
        }),
    );
    Ok(response(
        200,
        json!({
            "request_id": updated.record.request_id,
            "state": updated.record.state,
        }),
    ))
}

async fn handle_ntrip_tls_import(
    state: &AdminState,
    access: &Access,
    method: &str,
    body: &str,
) -> io::Result<Vec<u8>> {
    let Access::Admin(identity) = access else {
        return Ok(response(
            403,
            json!({"code":"FORBIDDEN","message":"administrator account required"}),
        ));
    };
    if method != "POST" {
        return Ok(response(405, json!({"code":"METHOD_NOT_ALLOWED"})));
    }
    if current_request_scheme() != RequestScheme::Https {
        return Ok(response(
            403,
            json!({"code":"HTTPS_REQUIRED","message":"private key import requires HTTPS"}),
        ));
    }
    let Some(pki) = &state.pki_admin else {
        return Ok(response(
            503,
            json!({"code":"UNAVAILABLE","message":"PKI store unavailable"}),
        ));
    };
    let (Some(certificate_file), Some(private_key_file)) = (
        pki.public_tls_certificate.as_ref(),
        pki.public_tls_private_key.as_ref(),
    ) else {
        return Ok(response(
            503,
            json!({"code":"UNAVAILABLE","message":"public TLS paths unavailable"}),
        ));
    };
    let Ok(value) = serde_json::from_str::<Value>(body) else {
        return Ok(response(400, json!({"code":"BAD_REQUEST"})));
    };
    let Some(certificate) = value.get("certificate_pem").and_then(Value::as_str) else {
        return Ok(response(400, json!({"code":"BAD_REQUEST"})));
    };
    let Some(private_key) = value.get("private_key_pem").and_then(Value::as_str) else {
        return Ok(response(400, json!({"code":"BAD_REQUEST"})));
    };
    let Some(expected_names) = value
        .get("expected_names")
        .and_then(Value::as_array)
        .map(|names| {
            names
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
    else {
        return Ok(response(400, json!({"code":"BAD_REQUEST"})));
    };
    let material = match validate_ntrip_tls_material(certificate, private_key, &expected_names) {
        Ok(material) => material,
        Err(error) => {
            return Ok(response(
                400,
                json!({"code":"NTRIP_TLS_INVALID","message":error.to_string()}),
            ));
        }
    };
    write_admin_file(certificate_file, certificate.as_bytes(), false)?;
    write_admin_file(private_key_file, private_key.as_bytes(), true)?;
    audit(
        state,
        None,
        &identity.username,
        "pki.ntrip_tls.import",
        "NTRIP TLS certificate",
        "success",
        json!({
            "fingerprint": material.certificate_fingerprint,
            "names": material.names,
            "not_after_unix": material.not_after_unix,
        }),
    );
    Ok(response(
        200,
        json!({
            "certificate_fingerprint": material.certificate_fingerprint,
            "names": material.names,
            "not_after_unix": material.not_after_unix,
            "certificate_file": certificate_file,
            "private_key_file": private_key_file,
        }),
    ))
}

async fn handle_pki_node_control(
    state: &AdminState,
    access: &Access,
    method: &str,
    path: &str,
    body: &str,
) -> io::Result<Vec<u8>> {
    let Access::Admin(identity) = access else {
        return Ok(response(
            403,
            json!({"code":"FORBIDDEN","message":"administrator account required"}),
        ));
    };
    let Some(pki) = &state.pki_admin else {
        return Ok(response(
            503,
            json!({"code":"UNAVAILABLE","message":"PKI store unavailable"}),
        ));
    };
    let mut client = pki.client.clone();
    if method == "GET" && path == "/admin/v1/pki/crl" {
        return match load_crl(&mut client, &pki.cluster_id).await {
            Ok(Some(crl)) => Ok(response(200, json!({"crl_pem": crl}))),
            Ok(None) => Ok(response(404, json!({"code":"NOT_FOUND"}))),
            Err(error) => Ok(response(
                503,
                json!({"code":"UNAVAILABLE","message":error.to_string()}),
            )),
        };
    }
    if method != "POST" {
        return Ok(response(405, json!({"code":"METHOD_NOT_ALLOWED"})));
    }
    let Some(caster_id) = path
        .strip_prefix("/admin/v1/pki/nodes/")
        .and_then(|value| value.strip_suffix("/revoke"))
    else {
        return Ok(response(404, json!({"code":"NOT_FOUND"})));
    };
    // 优先使用「当前在用证书」登记表：节点续期后 serial 会变，join-request 里留下的是旧号。
    let serial_number = match load_node_certificate(&mut client, &pki.cluster_id, caster_id).await {
        Ok(Some(node)) => node.serial_number,
        Ok(None) => {
            let requests = match list_requests(&mut client, &pki.cluster_id).await {
                Ok(requests) => requests,
                Err(error) => {
                    return Ok(response(
                        503,
                        json!({"code":"UNAVAILABLE","message":error.to_string()}),
                    ));
                }
            };
            match requests
                .into_iter()
                .filter(|stored| {
                    stored.record.caster_id == caster_id && stored.record.serial_number.is_some()
                })
                .max_by_key(|stored| stored.record.created_at_unix_s)
                .and_then(|stored| stored.record.serial_number)
            {
                Some(serial) => serial,
                None => return Ok(response(404, json!({"code":"NOT_FOUND"}))),
            }
        }
        Err(error) => {
            return Ok(response(
                503,
                json!({"code":"UNAVAILABLE","message":error.to_string()}),
            ));
        }
    };
    let reason = serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|body| {
            body.get("reason")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "unspecified".to_owned());
    let now = now_timestamp().parse::<i64>().unwrap_or_default();
    let record = match revoke_node(
        &mut client,
        &pki.cluster_id,
        caster_id,
        &serial_number,
        &reason,
        now,
    )
    .await
    {
        Ok(record) => record,
        Err(error) => {
            return Ok(response(
                503,
                json!({"code":"UNAVAILABLE","message":error.to_string()}),
            ));
        }
    };
    audit(
        state,
        None,
        &identity.username,
        "pki.node.revoke",
        caster_id,
        "success",
        json!({
            "serial_number": record.serial_number,
            "reason": record.reason,
        }),
    );
    Ok(response(
        200,
        json!({
            "caster_id": caster_id,
            "serial_number": record.serial_number,
            "reason": record.reason,
            "state": "revoked"
        }),
    ))
}

async fn handle_pki_rotation(
    state: &AdminState,
    access: &Access,
    method: &str,
    path: &str,
    body: &str,
) -> io::Result<Vec<u8>> {
    let Access::Admin(identity) = access else {
        return Ok(response(
            403,
            json!({"code":"FORBIDDEN","message":"administrator account required"}),
        ));
    };
    let Some(pki) = &state.pki_admin else {
        return Ok(response(
            503,
            json!({"code":"UNAVAILABLE","message":"PKI store unavailable"}),
        ));
    };
    let mut client = pki.client.clone();
    if method == "GET" && path == "/admin/v1/pki/rotation" {
        return match load_rotation_state(&mut client, &pki.cluster_id).await {
            Ok(Some(rotation)) => Ok(response(200, json!({"rotation": rotation}))),
            Ok(None) => Ok(response(
                200,
                json!({
                    "rotation": {
                        "phase": RotationPhase::Idle,
                        "generation": 0,
                        "previous_generation": 0
                    }
                }),
            )),
            Err(error) => Ok(response(
                503,
                json!({"code":"UNAVAILABLE","message":error.to_string()}),
            )),
        };
    }
    if method != "POST" {
        return Ok(response(405, json!({"code":"METHOD_NOT_ALLOWED"})));
    }
    let action = path
        .strip_prefix("/admin/v1/pki/issuing-ca/rotate/")
        .unwrap_or_default();
    let now = now_timestamp().parse::<i64>().unwrap_or_default();
    let result = if action == "prepare" {
        let value = serde_json::from_str::<Value>(body).unwrap_or(Value::Null);
        let Some(generation) = value.get("generation").and_then(Value::as_u64) else {
            return Ok(response(400, json!({"code":"BAD_REQUEST"})));
        };
        let previous = value
            .get("previous_generation")
            .and_then(Value::as_u64)
            .unwrap_or(1);
        begin_rotation(
            &mut client,
            &pki.cluster_id,
            u32::try_from(generation).unwrap_or(u32::MAX),
            u32::try_from(previous).unwrap_or(u32::MAX),
            &identity.username,
            now,
        )
        .await
        .map(|state| (200, state))
    } else {
        let (phase, note) = match action {
            "import" => (
                RotationPhase::Signed,
                "new Issuing CA public certificate imported",
            ),
            "distributed" => (
                RotationPhase::Distributed,
                "new CA key distributed to core nodes",
            ),
            "publish" => (
                RotationPhase::TrustPublished,
                "trust bundle includes old and new CA",
            ),
            "activate" => (RotationPhase::Issuing, "new CA generation is active"),
            "drain" => (
                RotationPhase::Draining,
                "old CA retained for overlap window",
            ),
            "finalize" => (RotationPhase::Idle, "old CA removed and revoked"),
            "abort" => (RotationPhase::Idle, "rotation aborted by administrator"),
            _ => return Ok(response(404, json!({"code":"NOT_FOUND"}))),
        };
        transition_rotation(
            &mut client,
            &pki.cluster_id,
            phase,
            &identity.username,
            note,
            now,
        )
        .await
        .map(|state| (200, state))
    };
    match result {
        Ok((status, rotation)) => {
            audit(
                state,
                None,
                &identity.username,
                "pki.ca.rotate",
                action,
                "success",
                json!({"generation": rotation.generation, "phase": rotation.phase}),
            );
            Ok(response(status, json!({"rotation": rotation})))
        }
        Err(error) => Ok(response(
            409,
            json!({"code":"ROTATION_INVALID","message":error.to_string()}),
        )),
    }
}

fn write_admin_file(path: &std::path::Path, contents: &[u8], private: bool) -> io::Result<()> {
    let temporary = path.with_extension(format!(
        "tmp-{}-{}",
        std::process::id(),
        random_request_id()
    ));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    file.write_all(contents)?;
    file.sync_all()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            &temporary,
            std::fs::Permissions::from_mode(if private { 0o600 } else { 0o644 }),
        )?;
    }
    #[cfg(not(unix))]
    let _ = private;
    std::fs::rename(&temporary, path)?;
    Ok(())
}

fn hsts_header() -> &'static str {
    match current_request_scheme() {
        RequestScheme::Https => "Strict-Transport-Security: max-age=31536000\r\n",
        RequestScheme::Http => "",
    }
}

fn session_cookie(value: &str, max_age: i64) -> String {
    session_cookie_named(
        admin_session_cookie(current_request_scheme()),
        value,
        max_age,
    )
}

fn session_cookie_named(name: &str, value: &str, max_age: i64) -> String {
    let secure = match current_request_scheme() {
        RequestScheme::Https => "; Secure",
        RequestScheme::Http => "",
    };
    format!("{name}={value}; Path=/admin; HttpOnly{secure}; SameSite=Strict; Max-Age={max_age}")
}

fn response_with_headers(status: u16, body: Value, extra: &[(&str, String)]) -> Vec<u8> {
    let reason = match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        409 => "Conflict",
        413 => "Content Too Large",
        429 => "Too Many Requests",
        428 => "Precondition Required",
        431 => "Request Header Fields Too Large",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let request_id = REQUEST_ID.try_with(Clone::clone).ok();
    let body = if status == 204 {
        String::new()
    } else {
        let mut body = body;
        if status >= 400
            && let Some(object) = body.as_object_mut()
        {
            object.entry("details").or_insert(Value::Null);
            if let Some(request_id) = &request_id {
                object
                    .entry("request_id")
                    .or_insert_with(|| Value::String(request_id.clone()));
            }
        }
        body.to_string()
    };
    let mut response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\n{hsts}Referrer-Policy: no-referrer\r\nConnection: close\r\n",
        body.len(),
        hsts = hsts_header(),
    );
    if let Some(request_id) = request_id {
        response.push_str(&format!("X-Request-ID: {request_id}\r\n"));
    }
    for (name, value) in extra {
        response.push_str(&format!("{name}: {value}\r\n"));
    }
    response.push_str("\r\n");
    response.push_str(&body);
    response.into_bytes()
}

fn html_response(body: &str) -> Vec<u8> {
    let body = body.replace("__RCASTER_VERSION__", env!("CARGO_PKG_VERSION"));
    let request_id = REQUEST_ID
        .try_with(Clone::clone)
        .map(|request_id| format!("X-Request-ID: {request_id}\r\n"))
        .unwrap_or_default();
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nCache-Control: no-store\r\nContent-Security-Policy: default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'unsafe-inline'\r\nX-Content-Type-Options: nosniff\r\n{hsts}Referrer-Policy: no-referrer\r\n{request_id}Connection: close\r\n\r\n{body}",
        body.len(),
        hsts = hsts_header(),
    )
    .into_bytes()
}

fn javascript_response(body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/javascript; charset=utf-8\r\nContent-Length: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nReferrer-Policy: no-referrer\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

const ADMIN_HTML: &str = r##"<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>RCaster Admin</title>
<style>
*{box-sizing:border-box}[hidden]{display:none!important}html,body{width:100%;max-width:100%;overflow-x:hidden}body{font:15px system-ui;margin:0;background:#f3f5f7;color:#17202a}
.admin-layout{min-height:100vh;padding-left:230px}.admin-sidebar{position:fixed;inset:0 auto 0 0;width:230px;height:100vh;overflow:auto;background:#17202a;color:#f8fafc;padding:18px;display:flex;flex-direction:column}
.admin-layout[hidden]{display:none}.login-shell{max-width:420px;margin:clamp(40px,14vh,120px) auto;padding:24px;background:white;border:1px solid #d9dee5;border-radius:10px;box-shadow:0 10px 30px #0f172a1a}.login-shell h3{margin-top:0}.login-shell label{display:block;margin:10px 0}.login-shell input{width:100%;margin:5px 0}.login-shell button{width:100%;margin-top:10px;background:#17202a;color:white;border:0;border-radius:6px}
.admin-embedded .admin-layout{padding-left:0}.admin-embedded .admin-sidebar{display:none}.admin-embedded main{max-width:none;padding:14px}.admin-embedded .login-shell{margin-top:40px}.admin-language{position:fixed;right:18px;top:12px;z-index:30;padding:7px 9px;border:1px solid #cbd5e1;border-radius:7px;background:#fff;color:#17202a}.admin-embedded .admin-language{display:none}
.brand{display:flex;flex-direction:column;gap:4px;padding:4px 6px 18px}.brand span{color:#94a3b8;font-size:12px}.sidebar-card{background:#213041;border:1px solid #334155;border-radius:8px;padding:12px;margin-bottom:12px}.sidebar-card input{width:100%;margin:4px 0;background:#0f172a;color:white;border:1px solid #475569;border-radius:6px;padding:8px}.sidebar-card button{width:100%;margin:8px 0 0}
.sidebar-brand-meta{display:flex;flex-direction:column;gap:5px;margin-top:auto;padding:14px 6px 4px;border-top:1px solid #334155;color:#94a3b8;font-size:12px}.sidebar-brand-meta a{color:#93c5fd;text-decoration:none}
nav[aria-label="Admin pages"]{display:flex;flex-direction:column;gap:4px}nav a{color:#cbd5e1;text-decoration:none;padding:10px 12px;border-radius:7px}nav a:hover,nav a[aria-current="page"]{background:#e2e8f0;color:#0f172a}
main{min-width:0;padding:28px;max-width:1500px;margin:0 auto}.page-heading{margin:0 0 18px}.page-heading h2{margin:0 0 5px;font-size:24px}.page-heading p{margin:0;color:#64748b}.page[hidden]{display:none}.page>section{max-width:100%;min-width:0;overflow-x:auto;background:white;border:1px solid #d9dee5;border-radius:9px;padding:18px;margin-bottom:16px;box-shadow:0 1px 2px #0f172a0d}
section h3{margin-top:0}input,select{padding:8px;margin:3px;border:1px solid #cbd5e1;border-radius:6px}input{width:min(360px,70%)}textarea{width:100%;min-height:260px;font:13px ui-monospace}button{padding:8px 14px;margin:6px 6px 6px 0}pre{max-width:100%;overflow:auto;white-space:pre-wrap;overflow-wrap:anywhere}table{border-collapse:collapse;width:100%}td,th{border-bottom:1px solid #e5e7eb;padding:7px;text-align:left;vertical-align:top;overflow-wrap:normal;word-break:normal}th{white-space:nowrap}canvas{width:100%;height:auto;border:1px solid #d9dee5}.write-control{display:flex;flex-wrap:wrap;align-items:center;gap:8px}.write-control input,.write-control select,.write-control button,.write-control label{margin:0}.write-control>strong,.write-control>small{flex-basis:100%}.write-control label{display:inline-flex;align-items:center;gap:5px;padding:7px 10px;border:1px solid #e2e8f0;border-radius:6px;background:#f8fafc;white-space:nowrap}input[aria-invalid="true"],select[aria-invalid="true"]{border-color:#dc2626!important;background:#fef2f2;outline:2px solid #fecaca}[role="alert"]{color:#b91c1c!important}details.advanced-settings{width:100%;border:1px solid #e2e8f0;border-radius:7px;padding:10px;background:#f8fafc}details.advanced-settings summary{cursor:pointer;font-weight:650;color:#334155}.field-help{display:block;width:100%;color:#64748b;font-size:12px}
#status{color:#cbd5e1}#data-freshness[data-stale="true"]{color:#fca5a5!important}#read-only{color:#fde68a}
@media(max-width:700px){.admin-layout{padding-left:0}.admin-sidebar{position:static;width:auto;height:auto}main{padding:14px}input{width:100%;max-width:100%}.write-control{align-items:stretch}.write-control input,.write-control select,.write-control button{width:100%;max-width:100%}.page>section{padding:12px;overflow-x:auto}}
#admin-toasts{position:fixed;right:16px;bottom:16px;z-index:60;display:flex;flex-direction:column;gap:8px;max-width:min(420px,calc(100vw - 32px));pointer-events:none}
.admin-toast{padding:10px 14px;border-radius:8px;font-size:14px;line-height:1.45;box-shadow:0 10px 30px #0f172a26;background:#17202a;color:#fff;pointer-events:auto;animation:admin-toast-in .18s ease-out}
.admin-toast.success{background:#166534}.admin-toast.error{background:#b91c1c}
button.danger{background:#b91c1c;border-color:#991b1b;color:#fff}
button.danger:hover{background:#991b1b}
.fingerprint{display:inline-block;max-width:34ch;padding:2px 6px;border-radius:4px;background:#0f172a0d;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;line-height:1.4;word-break:break-all;cursor:pointer}
.fingerprint:hover{background:#0f172a1a}
.fingerprint:focus-visible{outline:2px solid #2563eb;outline-offset:1px}
.rotation-summary{white-space:pre-line;padding:10px 12px;border-radius:8px;background:#0f172a0d;line-height:1.6;margin:0 0 12px}
.field-help.warn{color:#92400e;background:#fffbeb;border:1px solid #fcd34d;border-radius:6px;padding:6px 9px}
.filter-bar{display:flex;flex-wrap:wrap;align-items:flex-end;gap:10px;margin:0 0 12px}
.filter-bar label{display:flex;flex-direction:column;gap:4px;font-size:12px;color:#5b6675}
.filter-bar input,.filter-bar select{min-width:120px}
.stat-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin:0 0 12px}
.stat-card{display:flex;flex-direction:column;gap:4px;padding:10px 12px;border:1px solid #0f172a1a;border-radius:8px;background:#ffffff}
.stat-card .stat-label{font-size:12px;color:#5b6675}
.stat-card .stat-value{font-size:18px;line-height:1.25;font-variant-numeric:tabular-nums}
.stat-card.ok{border-color:#16a34a66;background:#f0fdf4}
.stat-card.warn{border-color:#d9770666;background:#fffbeb}
.stat-card.bad{border-color:#dc262666;background:#fef2f2}
.sat-monitor-empty{padding:20px;text-align:center;color:#64748b;border:1px dashed #cbd5e1;border-radius:10px;background:#f8fafc}
.sat-monitor-summary{display:grid;grid-template-columns:repeat(auto-fit,minmax(135px,1fr));gap:9px;margin:0 0 14px}
.sat-summary-card{padding:9px 11px;border:1px solid #e2e8f0;border-radius:8px;background:#f8fafc}
.sat-summary-card span{display:block;color:#64748b;font-size:12px}.sat-summary-card strong{display:block;margin-top:3px;font-size:18px;font-variant-numeric:tabular-nums}
.user-status{display:inline-flex;align-items:center;gap:5px;font-weight:650}.user-status::before{content:"";width:8px;height:8px;border-radius:50%;background:#94a3b8}.user-status.online{color:#15803d}.user-status.online::before{background:#22c55e;box-shadow:0 0 0 3px #bbf7d0}
.pager-bar{display:flex;align-items:center;justify-content:flex-end;gap:8px;margin-top:12px;color:#475569;font-size:13px}.pager-bar button{margin:0}.pager-bar button:disabled{opacity:.45;cursor:not-allowed}
.satellite-groups{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:10px}
.gnss-block{border:1px solid #dbe3ec;border-radius:10px;background:#fff;padding:9px;min-width:0}
.gnss-block-header{display:flex;align-items:center;gap:8px;margin-bottom:8px}.gnss-dot{width:10px;height:10px;border-radius:50%;background:var(--gnss-color);box-shadow:0 0 0 3px color-mix(in srgb,var(--gnss-color) 18%,transparent)}.gnss-block-header strong{font-size:14px}.gnss-count{margin-left:auto;padding:2px 7px;border-radius:999px;background:color-mix(in srgb,var(--gnss-color) 12%,white);color:var(--gnss-color);font-size:12px;font-weight:650}
.page[data-page="sources"] table{min-width:1200px}
.signal-bars{display:flex;align-items:flex-end;gap:4px;height:172px;padding:22px 2px 24px;overflow-x:auto;overflow-y:hidden;border-top:1px solid #eef2f7}
.signal-bar{position:relative;flex:0 0 24px;width:24px;min-height:4px;border-radius:6px 6px 2px 2px;background:linear-gradient(180deg,#ffffff66,transparent),var(--bar-color);transition:height .3s ease,background-color .3s ease;cursor:default}
.bar-band{position:absolute;bottom:calc(100% + 3px);left:50%;transform:translateX(-50%);font-size:10px;font-weight:700;color:#475569;white-space:nowrap}
.bar-prn{position:absolute;top:calc(100% + 4px);left:50%;transform:translateX(-50%);font-size:9px;color:#64748b;white-space:nowrap}
.sat-monitor-note{margin:10px 0 0;color:#64748b;font-size:12px}
@keyframes admin-toast-in{from{opacity:0;transform:translateY(6px)}to{opacity:1;transform:none}}
@media(max-width:700px){#admin-toasts{left:10px;right:10px;bottom:10px;max-width:none}}
@media(max-width:700px){.admin-language{position:static;display:block;margin:0 0 8px auto}.admin-embedded .admin-language{position:fixed;margin:0}#admin-nav{display:flex;gap:6px;overflow-x:auto;white-space:nowrap;padding:6px 0;scrollbar-width:thin}#admin-nav a{flex:0 0 auto;padding:6px 12px;border-radius:999px;border:1px solid #0f172a1f}.sidebar-card{margin:6px 0}.brand span{display:none}}
</style></head>
<body><select id="admin-language" class="admin-language" aria-label="Language"><option value="zh-CN">中文</option><option value="en">English</option></select><section id="login" class="login-shell" onkeydown="if(event.key==='Enter')login()"><h3 data-admin-i18n="login.title">Administrator login</h3><label><span data-admin-i18n="login.username">Username</span> <input id="username" autocomplete="username"></label><label><span data-admin-i18n="login.password">Password</span> <input id="password" type="password" autocomplete="current-password"></label><button onclick="login()" data-admin-i18n="login.signIn">Sign in</button><p id="status" role="status" aria-live="polite" data-admin-i18n="login.prompt">Sign in to continue.</p></section>
<div class="admin-layout" id="admin-shell" hidden><aside class="admin-sidebar">
<div class="brand"><strong>Rcaster</strong><span>(2RTK NTRIP Caster)</span></div>
<section id="account" class="sidebar-card" hidden><p id="account-name"></p><p><span id="connection-status" role="status" aria-live="polite"></span></p><p id="data-freshness" role="status" aria-live="polite"></p><p id="read-only" hidden><strong>Read-only service session.</strong> Mutations are disabled.</p><button id="logout" onclick="logout()">Sign out</button></section>
<nav id="admin-nav" aria-label="Admin pages" hidden>
<a href="#/overview" data-route="overview" data-admin-i18n="nav.overview">Overview</a><a href="#/sources" data-route="sources" data-admin-i18n="nav.sources">Sources</a><a href="#/users" data-route="users" data-admin-i18n="nav.users">Users</a><a href="#/mountpoints" data-route="mountpoints" data-admin-i18n="nav.mountpoints">Mountpoints</a><a href="#/near" data-route="near" data-admin-i18n="nav.near">Sessions &amp; NEAR</a><a href="#/security" data-route="security" data-admin-i18n="nav.security">Access Security</a><a href="#/operations" data-route="operations" data-admin-i18n="nav.operations">Configuration &amp; Operations</a><a href="#/upgrade" data-route="upgrade" data-admin-i18n="nav.upgrade">Rolling Upgrade</a><a href="#/pki" data-route="pki" data-admin-i18n="nav.pki">PKI</a><a href="#/audit" data-route="audit" data-admin-i18n="nav.audit">Audit</a>
</nav>
<div class="sidebar-brand-meta"><span>版本 __RCASTER_VERSION__</span><a href="https://2RTK.com" target="_blank" rel="noopener noreferrer">2RTK.com</a><a href="mailto:i@jia.im">i@jia.im</a></div>
</aside>
<main>
<div class="page" data-page="overview"><div class="page-heading"><h2 data-admin-i18n="page.overview.title">Overview</h2><p data-admin-i18n="page.overview.description">Cluster state, relays, versions and maintenance.</p></div>
<section><h3>Cluster</h3><div id="cluster" class="stat-grid"></div></section><section><h3>Relays</h3><table><thead><tr><th>Mountpoint</th><th>Subscribers</th></tr></thead><tbody id="relays"></tbody></table></section><section><h3>Versions</h3><div id="versions-summary" class="stat-grid"></div><table><thead><tr><th>Caster</th><th>Version</th><th>Healthy</th><th>Maintenance</th><th>Started</th></tr></thead><tbody id="versions"></tbody></table></section><section><h3>Maintenance</h3><div id="maintenance" class="stat-grid"></div><p class="write-control"><button data-action-key="maintenance-enable" onclick="setMaintenance(true)">Enter maintenance</button><button data-action-key="maintenance-disable" onclick="setMaintenance(false)">Leave maintenance</button></p></section>
</div>
<div class="page" data-page="sources" hidden><div class="page-heading"><h2 data-admin-i18n="page.sources.title">Online base stations</h2><p data-admin-i18n="page.sources.description">Live online base stations, validation, health and lifecycle events.</p></div>
<section><h3>Online base station filters</h3><div class="filter-bar"><label>名称 <input id="source-name" placeholder="挂载点名称"></label><label>格式 <input id="source-format" placeholder="例如 RTCM 3.2"></label><label>校验结果 <select id="source-validation"><option value="">全部</option><option value="pass">通过</option><option value="warn">警告</option><option value="fail">失败</option></select></label><label>节点 ID <input id="source-caster" placeholder="core-a"></label><label>格式一致性 <select id="source-mismatch"><option value="">不限</option><option value="true">不一致</option><option value="false">一致</option></select></label><label>MSM 版本 <input id="source-msm" type="number" min="1" max="7" placeholder="1-7"></label><button onclick="loadSources()">应用筛选</button><button onclick="resetSourceFilters()">清空</button></div><h3>Online base stations</h3><table><thead><tr><th>Mountpoint</th><th>Owner</th><th>Source IP</th><th>Software / model</th><th>NTRIP</th><th>Connected</th><th>Format</th><th>Details</th><th>Caster</th><th>Validation</th><th>MSM</th><th>Action</th></tr></thead><tbody id="sources"></tbody></table></section>
<section><h3>Live monitor</h3><button id="live-retry" hidden onclick="retrySourceMonitor()">Retry live</button><div id="source-health" class="sat-monitor-empty">Select Live on a base station.</div></section><section><h3>Online base station events</h3><table><thead><tr><th>Timestamp</th><th>Mountpoint</th><th>Event</th><th>Reason</th><th>Caster</th></tr></thead><tbody id="source-events"></tbody></table></section>
</div>
<div class="page" data-page="users" hidden><div class="page-heading"><h2 data-admin-i18n="page.users.title">Users</h2><p data-admin-i18n="page.users.description">Create, edit and control shared user accounts.</p></div>
<section><h3>Users</h3><div class="filter-bar"><label><span data-admin-i18n="user.search">Search users</span><input id="user-search" placeholder="username"></label><button id="user-search-button" onclick="applyUserSearch()" data-admin-i18n="user.searchButton">Search</button><button id="user-search-clear" onclick="clearUserSearch()" data-admin-i18n="user.clearSearch">Clear</button></div><p class="write-control"><strong id="user-mode" data-admin-i18n="user.new">New user</strong><button id="user-cancel" onclick="resetUser()">Cancel</button><input id="user-id" type="hidden"><input id="user-name" aria-label="Username" aria-describedby="user-validation" maxlength="32" pattern="[A-Za-z][A-Za-z0-9]{2,31}" placeholder="username"><input id="user-password" aria-label="Password" type="password" aria-describedby="user-validation" minlength="4" maxlength="64" placeholder="password (blank to keep)"><select id="user-role" aria-label="Role"><option value="user">user</option><option value="admin">admin</option></select><button id="user-save" data-action-key="user-save" onclick="saveUser()">Save user</button><small class="field-help" data-admin-i18n="help.username">3–32 characters; English letters and digits only; must start with a letter.</small><small class="field-help" data-admin-i18n="help.password">Passwords: 4–64 printable ASCII characters; numbers-only passwords are allowed; other passwords are checked for common patterns.</small><small id="user-validation" role="alert"></small><details id="user-permissions" class="advanced-settings" hidden><summary data-admin-i18n="permissions.title">Account status and permissions (edit only)</summary><div class="write-control"><label><input id="user-enabled" type="checkbox" checked><span data-admin-i18n="field.enabled">enabled</span></label><label><input id="user-ntrip-enabled" type="checkbox" checked> NTRIP</label><label><input id="user-web-enabled" type="checkbox" checked> Web</label></div></details></p><table><thead><tr><th>Username</th><th>Status</th><th>Role</th><th>Enabled</th><th>NTRIP</th><th>Web</th><th>Online time</th><th>IP address</th><th>Action</th></tr></thead><tbody id="users"></tbody></table><div class="pager-bar"><button id="user-page-prev" onclick="changeUserPage(-1)" data-admin-i18n="pager.prev">Previous</button><span id="user-page-status"></span><button id="user-page-next" onclick="changeUserPage(1)" data-admin-i18n="pager.next">Next</button></div></section></div>
<div class="page" data-page="mountpoints" hidden><div class="page-heading"><h2 data-admin-i18n="page.mountpoints.title">Mountpoints</h2><p data-admin-i18n="page.mountpoints.description">Create, edit and control shared mountpoints.</p></div>
<section><h3>Mountpoints</h3><div class="filter-bar"><label><span data-admin-i18n="mount.search">Search mountpoints</span><input id="mount-search" placeholder="mountpoint"></label><button id="mount-search-button" onclick="applyMountSearch()" data-admin-i18n="user.searchButton">Search</button><button id="mount-search-clear" onclick="clearMountSearch()" data-admin-i18n="user.clearSearch">Clear</button></div><p class="write-control"><strong id="mount-mode" data-admin-i18n="mount.new">New mountpoint</strong><button id="mount-cancel" onclick="resetMount()">Cancel</button><input id="mount-name" aria-label="Mountpoint" aria-describedby="mount-validation" maxlength="64" pattern="[A-Za-z0-9]{3,64}" placeholder="mountpoint"><input id="mount-owner" aria-label="Owner username" aria-describedby="mount-validation" placeholder="owner username (blank: admin)"><input id="mount-password" aria-label="NTRIP1 upload password" type="password" minlength="4" maxlength="64" placeholder="upload password (blank to keep)"><button id="mount-save" data-action-key="mount-save" onclick="saveMount()">Save mountpoint</button><small class="field-help" data-admin-i18n="mount.help">Mountpoints support NTRIP 1.0 and 2.0. Leave owner blank to bind the admin account.</small><small id="mount-validation" role="alert"></small><details id="mount-status" class="advanced-settings" hidden><summary data-admin-i18n="status.title">Mountpoint status and publication (edit only)</summary><div class="write-control"><label><input id="mount-enabled" type="checkbox" checked><span data-admin-i18n="field.enabled">enabled</span></label><label><input id="mount-advertise" type="checkbox" checked><span data-admin-i18n="field.advertise">advertise</span></label></div></details><details class="advanced-settings"><summary data-admin-i18n="advanced.title">Advanced settings (optional)</summary><div class="write-control"><input id="mount-region" aria-label="Region" placeholder="region"><input id="mount-latitude" aria-label="Latitude" aria-describedby="mount-validation" type="number" step="any" placeholder="latitude"><input id="mount-longitude" aria-label="Longitude" aria-describedby="mount-validation" type="number" step="any" placeholder="longitude"><input id="mount-radius" aria-label="Coverage radius (m)" aria-describedby="mount-validation" type="number" min="0" step="any" placeholder="coverage radius (m)"><input id="mount-str-fields" aria-label="STR fields JSON" aria-describedby="mount-validation" placeholder="STR fields JSON"><input id="mount-source-expectation" aria-label="Source expectation JSON" aria-describedby="mount-validation" placeholder="source expectation JSON"></div><small class="field-help" data-admin-i18n="advanced.help">Coordinates are optional. A live source can provide position from RTCM 1005. Source expectation blank means no format/MSM restriction.</small></details></p><table><thead><tr><th>Mountpoint</th><th>Owner</th><th>Auth</th><th>Enabled</th><th>Region</th><th>Radius</th><th>Caster</th><th>Status</th><th>Connected</th><th>IP address</th><th>Software / model</th><th>Action</th></tr></thead><tbody id="mountpoints"></tbody></table><div class="pager-bar"><button id="mount-page-prev" onclick="changeMountPage(-1)" data-admin-i18n="pager.prev">Previous</button><span id="mount-page-status"></span><button id="mount-page-next" onclick="changeMountPage(1)" data-admin-i18n="pager.next">Next</button></div></section>
</div>
<div class="page" data-page="near" hidden><div class="page-heading"><h2 data-admin-i18n="page.near.title">Sessions &amp; NEAR</h2><p data-admin-i18n="page.near.description">Live sessions and the cluster-wide virtual nearest-source mountpoint.</p></div>
<section><h3>NEAR virtual mountpoint</h3><p class="write-control"><input id="near-mountpoint" aria-label="Cluster NEAR mountpoint" placeholder="AUTO_NEAR"><button id="near-mountpoint-save" data-action-key="near-mountpoint-save" onclick="saveNearMountpoint()">Save cluster name</button></p><p><small data-admin-i18n="near.sharedHelp">This name is shared by every cluster node. NEAR is read-only and cannot receive base station uploads.</small></p><p id="near-mountpoint-status" role="status" aria-live="polite"></p></section><section><h3>NEAR clients</h3><table><thead><tr><th>Type</th><th>User</th><th>Mountpoint</th><th>Current base station</th><th>Caster</th></tr></thead><tbody id="near-clients"></tbody></table></section><section><h3>Sessions</h3><table><thead><tr><th>Type</th><th>User</th><th>Mountpoint</th><th>Caster</th><th>Source IP</th><th>Software / model</th><th>NTRIP</th><th>Connected</th><th>Action</th></tr></thead><tbody id="sessions"></tbody></table></section>
</div>
<div class="page" data-page="security" hidden><div class="page-heading"><h2 data-admin-i18n="page.security.title">Access Security</h2><p data-admin-i18n="page.security.description">API credentials and IP admission rules.</p></div>
<section id="api-tokens-section"><h3>API tokens</h3><p><input id="api-token-name" aria-label="Token name" placeholder="token name"><select id="api-token-scope" aria-label="Scope"><option value="read">read only</option><option value="write" selected>read + write</option></select><input id="api-token-expiry" aria-label="Expiry seconds" type="number" min="0" placeholder="expiry seconds (optional)"><button id="api-token-create" data-action-key="api-token-create" onclick="createApiToken()">Create token</button></p><pre id="api-token-secret"></pre><table><thead><tr><th>ID</th><th>Name</th><th>Owner</th><th>Scopes</th><th>Expires</th><th>Action</th></tr></thead><tbody id="api-tokens"></tbody></table></section><section><h3>Blacklist</h3><p class="write-control"><input id="bl-id" aria-label="Rule ID" placeholder="rule id"><input id="bl-cidr" aria-label="CIDR" placeholder="CIDR"><input id="bl-quota" aria-label="Quota" type="number" value="0" style="width:90px"><input id="bl-description" aria-label="Description" placeholder="description"><button id="blacklist-save" data-action-key="blacklist-save" onclick="addBlacklist()">Add rule</button></p><table><thead><tr><th>ID</th><th>CIDR</th><th>Quota</th><th>Enabled</th><th>Action</th></tr></thead><tbody id="blacklist"></tbody></table></section>
</div>
<div class="page" data-page="operations" hidden><div class="page-heading"><h2 data-admin-i18n="page.operations.title">Configuration &amp; Operations</h2><p data-admin-i18n="page.operations.description">Review shared configuration, inspect operations and run previewed batch actions.</p></div>
<section><h3>Configuration</h3><pre id="config-status">-</pre><textarea id="config-json" aria-label="Caster configuration JSON" spellcheck="false"></textarea><p class="write-control"><button id="config-preview" data-action-key="config-preview" onclick="previewConfig()">Preview changes</button><button id="config-apply" data-action-key="config-apply" onclick="saveConfig()" hidden>Apply config</button><button id="config-reload" data-action-key="config-reload" onclick="reloadConfig()">Reload config</button></p><pre id="config-diff" aria-live="polite"></pre><table><thead><tr><th>Generation</th><th>Revision</th><th>Online base station health</th></tr></thead><tbody id="config-revisions"></tbody></table></section><section><h3>Operation lookup</h3><p class="write-control"><input id="operation-id" aria-label="Operation ID" placeholder="operation id"><button onclick="loadOperation()">Load operation</button><button id="operation-cancel" data-action-key="operation-cancel" onclick="controlOperation('cancel')">Cancel operation</button><button id="operation-retry" data-action-key="operation-retry" onclick="controlOperation('retry')">Retry operation</button></p><pre id="operation">-</pre></section><section class="write-control"><h3>Batch operations</h3><select id="batch-action" aria-label="Batch action"><option value="users.disable">Disable users</option><option value="users.delete">Delete users</option><option value="mountpoints.disable">Disable mountpoints</option><option value="mountpoints.change_owner">Change mountpoint owner (mountpoint=owner)</option><option value="sessions.drop">Drop sessions</option></select><textarea id="batch-targets" aria-label="Batch targets" placeholder="one target per line; owner migration uses mountpoint=owner"></textarea><p><button id="batch-preview" data-action-key="batch-preview" onclick="previewBatchDisable()">Preview</button><button id="batch-disable-start" data-action-key="batch-start" onclick="startBatchDisable()" hidden>Start operation</button></p><pre id="batch-operation">-</pre></section>
</div>
<div class="page" data-page="upgrade" hidden><div class="page-heading"><h2 data-admin-i18n="page.upgrade.title">Rolling Upgrade</h2><p data-admin-i18n="page.upgrade.description">Preview, approve, monitor and roll back signed upgrades.</p></div>
<section><h3>Signed rolling upgrade</h3><p class="write-control"><textarea id="upgrade-json" aria-label="Signed upgrade JSON" spellcheck="false" placeholder="Signed upgrade request JSON"></textarea></p><p class="write-control"><button id="upgrade-preview" data-action-key="upgrade-preview" onclick="previewUpgrade()">Preview upgrade</button><button id="upgrade-start" data-action-key="upgrade-start" onclick="startUpgrade()" hidden>Start upgrade</button><input id="upgrade-id" aria-label="Upgrade ID" placeholder="upgrade id"><button onclick="loadUpgrade()">Load upgrade</button><button id="upgrade-approve" data-action-key="upgrade-approve" onclick="controlUpgrade('approve')">Approve</button><button id="upgrade-cancel" data-action-key="upgrade-cancel" onclick="controlUpgrade('cancel')">Cancel</button><button id="upgrade-rollback" data-action-key="upgrade-rollback" onclick="controlUpgrade('rollback')">Rollback</button></p><pre id="upgrade">-</pre></section>
</div>
<div class="page" data-page="pki" id="pki-page" hidden><div class="page-heading"><h2 data-admin-i18n="page.pki.title">PKI</h2><p data-admin-i18n="page.pki.description">Node enrollment, certificate status, NTRIP TLS import and Issuing CA rotation.</p></div></div>
<div class="page" data-page="audit" hidden><div class="page-heading"><h2 data-admin-i18n="page.audit.title">Audit</h2><p data-admin-i18n="page.audit.description">Recent administrator and cluster security actions.</p></div><section><h3 data-admin-i18n="section.audit">Audit</h3><p class="field-help">下表只显示最近 50 条；更早的记录在 <code>/var/log/rcaster/audit.jsonl</code> 里，可用 jq 或 grep 检索。</p><table><thead><tr><th>Timestamp</th><th>Actor</th><th>Action</th><th>Target</th><th>Result</th></tr></thead><tbody id="audit"></tbody></table></section></div>
</main></div>
<dialog id="confirm-dialog" aria-labelledby="confirm-title" aria-describedby="confirm-message"><h3 id="confirm-title">Confirm action</h3><p id="confirm-message"></p><pre id="confirm-impact"></pre><p><button id="confirm-cancel" onclick="finishConfirm(false)">Cancel</button><button id="confirm-accept" data-action-key="confirm-accept" onclick="finishConfirm(true)">Continue</button></p></dialog>
<script src="/admin/app.js" defer></script></body></html>"##;

const ADMIN_JS: &str = include_str!("admin_app.js");

fn header<'a>(headers: &'a [&'a str], name: &str) -> Option<&'a str> {
    headers.iter().find_map(|line| {
        line.split_once(':')
            .filter(|(header, _)| header.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim())
    })
}

fn parse_revision(value: &str) -> Option<u64> {
    value
        .trim_matches('"')
        .trim_start_matches("W/\"")
        .trim_end_matches('"')
        .parse()
        .ok()
}

fn endpoint_server_name(endpoint: &str) -> Option<String> {
    let authority = endpoint
        .strip_prefix("https://")
        .or_else(|| endpoint.strip_prefix("http://"))
        .unwrap_or(endpoint)
        .split('/')
        .next()?;
    if let Ok(address) = authority.parse::<std::net::SocketAddr>() {
        return Some(address.ip().to_string());
    }
    authority
        .rsplit_once(':')
        .map(|(host, _)| host.to_owned())
        .or_else(|| Some(authority.to_owned()))
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, sync::Arc, time::SystemTime};

    use crate::pki::{NodeRequestSpec, NodeRole, generate_node_request, generate_root_ca};
    use etcd_client::{Client, ConnectOptions};
    use rcaster_core::account::{AccountSnapshot, User, UserRole};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::oneshot,
    };

    use super::{
        Access, AdminState, UserOnlineState, WebSocketLimiter, handle_ntrip_tls_import,
        handle_pki_join_requests, now_timestamp, response, serve_admin_plain_reloadable,
        session_cookie, strip_path_segment, user_view,
    };
    use crate::{
        account_directory::AccountDirectory,
        admin_auth::{AdminAuthKind, AdminIdentity},
        connections::ConnectionController,
        health::HealthState,
        hub::MountpointHub,
        pki_enrollment::{
            JoinRequestInput, JoinRequestRecord, load_request, new_activation_secret,
            store_pending_request,
        },
        pki_http::PkiAdminState,
        web_security::{RequestScheme, scope_request_scheme},
    };

    #[test]
    fn user_view_reports_online_duration_and_ips() {
        let now = now_timestamp().parse::<u64>().expect("timestamp");
        let user = User {
            schema_version: 1,
            mod_revision: 1,
            user_id: "user-1".to_owned(),
            username: "surveyor".to_owned(),
            password_hash: "hash".to_owned(),
            auth_version: 1,
            enabled: true,
            ntrip_enabled: true,
            web_enabled: true,
            role: UserRole::User,
            created_at: now.to_string(),
            updated_at: now.to_string(),
        };
        let online = UserOnlineState {
            session_count: 2,
            started_at: Some(now.saturating_sub(90)),
            client_ips: BTreeSet::from(["203.0.113.9".to_owned()]),
        };
        let view = user_view(&user, Some(&online));
        assert_eq!(view["online"], true);
        assert_eq!(view["online_session_count"], 2);
        assert!(
            view["online_seconds"]
                .as_u64()
                .is_some_and(|value| value >= 90)
        );
        assert_eq!(view["online_ips"][0], "203.0.113.9");
    }

    #[test]
    fn websocket_limiter_caps_and_releases_connections() {
        let limiter = WebSocketLimiter::default();
        let slots = (0..4)
            .map(|_| limiter.acquire("admin", "C63").expect("websocket slot"))
            .collect::<Vec<_>>();
        assert!(limiter.acquire("admin", "C63").is_none());
        drop(slots.into_iter().next());
        assert!(limiter.acquire("admin", "C63").is_some());
    }

    #[test]
    fn path_segments_reject_empty_or_crossing_routes() {
        assert_eq!(
            strip_path_segment(
                "/admin/v1/streams/C63/monitor",
                "/admin/v1/streams/",
                "/monitor"
            ),
            Some("C63")
        );
        assert_eq!(
            strip_path_segment(
                "/admin/v1/streams/monitor",
                "/admin/v1/streams/",
                "/monitor"
            ),
            None
        );
        assert_eq!(
            strip_path_segment("/admin/v1/users//sessions", "/admin/v1/users/", "/sessions"),
            None
        );
    }

    #[tokio::test]
    async fn cancels_all_websockets_for_one_mountpoint() {
        let limiter = WebSocketLimiter::default();
        let mut first = limiter.acquire("one", "C63").expect("first");
        let mut second = limiter.acquire("two", "C63").expect("second");
        let other = limiter.acquire("three", "C64").expect("other");
        assert_eq!(limiter.cancel_mountpoint("C63"), 2);
        tokio::time::timeout(std::time::Duration::from_secs(1), first.cancelled())
            .await
            .expect("first cancel");
        tokio::time::timeout(std::time::Duration::from_secs(1), second.cancelled())
            .await
            .expect("second cancel");
        assert!(!*other.cancelled.borrow());
    }

    #[tokio::test]
    async fn serve_admin_plain_listener_without_tls() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("admin listener");
        let address = listener.local_addr().expect("admin address");
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let state = AdminState {
            cluster_id: "standalone".to_owned(),
            caster_id: "standalone".to_owned(),
            node_role: None,
            token: String::new(),
            ready: Arc::new(HealthState::default()),
            hub: Arc::new(MountpointHub::new(8).expect("hub")),
            runtime: None,
            relays: None,
            near_mountpoint: None,
            accounts: AccountDirectory::static_snapshot(AccountSnapshot::default()),
            relay_tls: None,
            upgrades: None,
            proxy_protocol: None,
            trusted_http_proxy: None,
            maintenance_state: None,
            listener_tls: None,
            config_revision_retention: 200,
            login_limiter: Default::default(),
            audit: Default::default(),
            websockets: Default::default(),
            connections: Arc::new(ConnectionController::default()),
            auth_limiter: Default::default(),
            pki_admin: None,
        };
        let server = tokio::spawn(serve_admin_plain_reloadable(listener, state, async move {
            let _ = shutdown_rx.await;
        }));

        let mut stream = TcpStream::connect(address).await.expect("connect admin");
        stream
            .write_all(b"GET /admin/ HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write request");
        let mut response = String::new();
        stream
            .read_to_string(&mut response)
            .await
            .expect("read response");
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert!(response.contains("RCaster Admin"));
        assert!(!response.contains("Strict-Transport-Security"));

        let _ = shutdown_tx.send(());
        server.await.expect("admin task").expect("admin result");
    }

    #[tokio::test]
    async fn plaintext_admin_response_omits_hsts_and_secure_cookie() {
        scope_request_scheme(RequestScheme::Http, async {
            let cookie = session_cookie("secret", 60);
            assert!(!cookie.contains("Secure"));
            let response =
                String::from_utf8(response(200, serde_json::json!({}))).expect("response");
            assert!(!response.contains("Strict-Transport-Security"));
        })
        .await;
    }

    #[tokio::test]
    async fn administrator_can_approve_a_pending_join_request() {
        let cluster = format!(
            "admin-pki-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        );
        let mut client = Client::connect(
            [std::env::var("RCASTER_ETCD_ENDPOINT")
                .unwrap_or_else(|_| "http://127.0.0.1:2379".to_owned())],
            Some(ConnectOptions::new()),
        )
        .await
        .expect("etcd");
        let spec = NodeRequestSpec {
            cluster_id: cluster.clone(),
            caster_id: "edge-01".to_owned(),
            role: NodeRole::Edge,
            hostnames: vec!["edge-01.example.test".to_owned()],
            ips: Vec::new(),
        };
        let node = generate_node_request(&spec).expect("CSR");
        let now = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_secs()
            .min(i64::MAX as u64) as i64;
        let (record, request_id) = JoinRequestRecord::pending(
            JoinRequestInput {
                cluster_id: cluster.clone(),
                caster_id: "edge-01".to_owned(),
                role: NodeRole::Edge,
                hostnames: spec.hostnames,
                ips: spec.ips,
                csr_pem: node.csr_pem,
                version: "0.1.0".to_owned(),
            },
            &new_activation_secret(),
            None,
            std::time::Duration::from_secs(1800),
            now,
        )
        .expect("pending");
        store_pending_request(&mut client, &record)
            .await
            .expect("store");
        let state = AdminState {
            cluster_id: cluster.clone(),
            caster_id: "core-01".to_owned(),
            node_role: Some("core"),
            token: String::new(),
            ready: Arc::new(HealthState::default()),
            hub: Arc::new(MountpointHub::new(8).expect("hub")),
            runtime: None,
            relays: None,
            near_mountpoint: None,
            accounts: AccountDirectory::static_snapshot(AccountSnapshot::default()),
            relay_tls: None,
            upgrades: None,
            proxy_protocol: None,
            trusted_http_proxy: None,
            maintenance_state: None,
            listener_tls: None,
            config_revision_retention: 200,
            login_limiter: Default::default(),
            audit: Default::default(),
            websockets: Default::default(),
            connections: Arc::new(ConnectionController::default()),
            auth_limiter: Default::default(),
            pki_admin: Some(PkiAdminState {
                client: client.clone(),
                cluster_id: cluster.clone(),
                public_tls_certificate: None,
                public_tls_private_key: None,
            }),
        };
        let access = Access::Admin(AdminIdentity {
            user_id: "admin-id".to_owned(),
            username: "admin".to_owned(),
            auth_version: 1,
            scopes: vec!["admin:write".to_owned()],
            expires_at: None,
            kind: AdminAuthKind::Session,
            session_id: Some("session".to_owned()),
            csrf_token: Some("csrf".to_owned()),
        });
        let response = handle_pki_join_requests(
            &state,
            &access,
            "POST",
            &format!("/admin/v1/pki/join-requests/{request_id}/approve"),
            "",
        )
        .await
        .expect("approve response");
        let response_text = String::from_utf8_lossy(&response);
        assert!(
            response_text.starts_with("HTTP/1.1 200 OK"),
            "{response_text}"
        );
        let stored = load_request(&mut client, &cluster, &request_id)
            .await
            .expect("load")
            .expect("request");
        assert_eq!(
            stored.record.state,
            crate::pki_enrollment::EnrollmentState::Approved
        );

        let duplicate_spec = NodeRequestSpec {
            cluster_id: cluster.clone(),
            caster_id: "edge-01".to_owned(),
            role: NodeRole::Edge,
            hostnames: vec!["edge-01.example.test".to_owned()],
            ips: Vec::new(),
        };
        let duplicate_node = generate_node_request(&duplicate_spec).expect("duplicate CSR");
        let (duplicate, duplicate_id) = JoinRequestRecord::pending(
            JoinRequestInput {
                cluster_id: cluster.clone(),
                caster_id: "edge-01".to_owned(),
                role: NodeRole::Edge,
                hostnames: duplicate_spec.hostnames,
                ips: duplicate_spec.ips,
                csr_pem: duplicate_node.csr_pem,
                version: "0.1.0".to_owned(),
            },
            &new_activation_secret(),
            None,
            std::time::Duration::from_secs(1800),
            now,
        )
        .expect("duplicate pending");
        store_pending_request(&mut client, &duplicate)
            .await
            .expect("store duplicate");
        let response = handle_pki_join_requests(
            &state,
            &access,
            "POST",
            &format!("/admin/v1/pki/join-requests/{duplicate_id}/approve"),
            "",
        )
        .await
        .expect("duplicate approve response");
        let response_text = String::from_utf8_lossy(&response);
        assert!(
            response_text.starts_with("HTTP/1.1 409 Conflict"),
            "{response_text}"
        );
        assert!(response_text.contains("IDENTITY_CONFLICT"));
        let duplicate = load_request(&mut client, &cluster, &duplicate_id)
            .await
            .expect("load duplicate")
            .expect("duplicate request");
        assert_eq!(
            duplicate.record.state,
            crate::pki_enrollment::EnrollmentState::Pending
        );
    }

    #[tokio::test]
    async fn ntrip_tls_import_rejects_self_signed_certificate() {
        let directory = std::env::temp_dir().join(format!(
            "rcaster-admin-ntrip-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&directory).expect("public TLS dir");
        let root = generate_root_ca("ntrip-import").expect("root");
        let client = Client::connect(
            [std::env::var("RCASTER_ETCD_ENDPOINT")
                .unwrap_or_else(|_| "http://127.0.0.1:2379".to_owned())],
            Some(ConnectOptions::new()),
        )
        .await
        .expect("etcd");
        let state = AdminState {
            cluster_id: "ntrip-import".to_owned(),
            caster_id: "core-01".to_owned(),
            node_role: Some("core"),
            token: String::new(),
            ready: Arc::new(HealthState::default()),
            hub: Arc::new(MountpointHub::new(8).expect("hub")),
            runtime: None,
            relays: None,
            near_mountpoint: None,
            accounts: AccountDirectory::static_snapshot(AccountSnapshot::default()),
            relay_tls: None,
            upgrades: None,
            proxy_protocol: None,
            trusted_http_proxy: None,
            maintenance_state: None,
            listener_tls: None,
            config_revision_retention: 200,
            login_limiter: Default::default(),
            audit: Default::default(),
            websockets: Default::default(),
            connections: Arc::new(ConnectionController::default()),
            auth_limiter: Default::default(),
            pki_admin: Some(PkiAdminState {
                client,
                cluster_id: "ntrip-import".to_owned(),
                public_tls_certificate: Some(directory.join("fullchain.pem")),
                public_tls_private_key: Some(directory.join("private-key.pem")),
            }),
        };
        let access = Access::Admin(AdminIdentity {
            user_id: "admin-id".to_owned(),
            username: "admin".to_owned(),
            auth_version: 1,
            scopes: vec!["cluster:pki".to_owned()],
            expires_at: None,
            kind: AdminAuthKind::Session,
            session_id: Some("session".to_owned()),
            csrf_token: Some("csrf".to_owned()),
        });
        let body = serde_json::json!({
            "certificate_pem": root.certificate_pem,
            "private_key_pem": root.private_key_pem,
            "expected_names": ["ntrip.example.test"],
        })
        .to_string();
        let response = scope_request_scheme(
            RequestScheme::Https,
            handle_ntrip_tls_import(&state, &access, "POST", &body),
        )
        .await
        .expect("NTRIP import response");
        let response = String::from_utf8_lossy(&response);
        assert!(
            response.starts_with("HTTP/1.1 400 Bad Request"),
            "{response}"
        );
        assert!(response.contains("NTRIP_TLS_INVALID"), "{response}");
        let _ = std::fs::remove_dir_all(directory);
    }
}
