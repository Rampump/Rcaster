use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use std::{collections::BTreeMap, future::Future, io, io::Write as _, sync::Arc, time::Duration};

use brotli::CompressorWriter;
use flate2::{Compression, write::GzEncoder};
use futures_util::{SinkExt, StreamExt};
use rcaster_core::str_record::StrRecord;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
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
    account_directory::AccountDirectory,
    admin_auth::LoginLimiter,
    audit::{AuditEvent, AuditLog},
    auth::AuthConcurrencyLimiter,
    cluster_runtime::SharedClusterRuntime,
    connections::ConnectionController,
    health::HealthState,
    hub::MountpointHub,
    proxy_protocol::{ProxyProtocolConfig, forwarded_client_ip, resolve_client_ip},
    public_auth::{
        self, PUBLIC_SESSION_COOKIE_HTTP, PUBLIC_SESSION_COOKIE_TLS, PUBLIC_SESSION_TTL_S,
        PublicAuthError, PublicIdentity, public_session_cookie,
    },
    relay::RelayManager,
    tls_reload::ReloadableTlsConfig,
    web_security::{
        RequestScheme, current_request_scheme, scope_request_scheme,
        websocket_origin_allowed_for_scheme,
    },
};

const MONITOR_TICKET_COOKIE: &str = "rcaster_monitor_ticket";

#[derive(Clone)]
pub struct PublicState {
    pub hub: Arc<MountpointHub>,
    pub runtime: Option<SharedClusterRuntime>,
    pub accounts: AccountDirectory,
    pub relays: Option<Arc<RelayManager>>,
    pub audit: AuditLog,
    pub websockets: PublicMonitorLimiter,
    pub login_limiter: LoginLimiter,
    pub monitor_starts: MonitorStartLimiter,
    pub map_tiles: Option<PublicMapTiles>,
    pub proxy_protocol: Option<ProxyProtocolConfig>,
    pub trusted_http_proxy: Option<ProxyProtocolConfig>,
    pub connections: Arc<ConnectionController>,
    pub auth_limiter: AuthConcurrencyLimiter,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PublicMapTiles {
    pub url_template: String,
    pub fallback_url_templates: Vec<String>,
    pub label_url_template: Option<String>,
    pub attribution: String,
    pub min_zoom: u8,
    pub max_zoom: u8,
    pub coordinate_system: PublicMapCoordinateSystem,
}

impl PublicMapTiles {
    pub fn openstreetmap() -> Self {
        Self {
            url_template: "https://tile.openstreetmap.de/{z}/{x}/{y}.png".to_owned(),
            fallback_url_templates: vec![
                "https://tile.openstreetmap.org/{z}/{x}/{y}.png".to_owned(),
                "https://basemaps.cartocdn.com/rastertiles/voyager/{z}/{x}/{y}.png".to_owned(),
                "https://a.tile.openstreetmap.fr/osmfr/{z}/{x}/{y}.png".to_owned(),
            ],
            label_url_template: None,
            attribution: "© OpenStreetMap contributors".to_owned(),
            min_zoom: 0,
            max_zoom: 19,
            coordinate_system: PublicMapCoordinateSystem::Wgs84,
        }
    }

    pub fn amap() -> Self {
        Self {
            // 卫星底图 + style=8 透明注记层：single 图源即可显示影像与地名。
            url_template: "https://webst01.is.autonavi.com/appmaptile?style=6&x={x}&y={y}&z={z}"
                .to_owned(),
            fallback_url_templates: Vec::new(),
            label_url_template: Some(
                "https://webst01.is.autonavi.com/appmaptile?style=8&x={x}&y={y}&z={z}".to_owned(),
            ),
            attribution: "© 高德地图".to_owned(),
            min_zoom: 0,
            max_zoom: 18,
            coordinate_system: PublicMapCoordinateSystem::Gcj02,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PublicMapOption {
    pub id: String,
    pub label: String,
    #[serde(flatten)]
    pub tiles: PublicMapTiles,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicMapCoordinateSystem {
    #[default]
    Wgs84,
    Gcj02,
}

#[derive(Clone, Default)]
pub struct MonitorStartLimiter {
    inner: Arc<Mutex<BTreeMap<String, MonitorStartState>>>,
    metrics: Option<Arc<HealthState>>,
}

#[derive(Clone, Copy)]
struct MonitorStartState {
    started: Instant,
    count: u8,
}

impl MonitorStartLimiter {
    pub fn track_metrics(&mut self, metrics: Arc<HealthState>) {
        self.metrics = Some(metrics);
    }

    fn allow(&self, key: &str) -> bool {
        let now = Instant::now();
        let mut states = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = states.entry(key.to_owned()).or_insert(MonitorStartState {
            started: now,
            count: 0,
        });
        if now.duration_since(state.started) >= Duration::from_secs(60) {
            state.started = now;
            state.count = 0;
        }
        if state.count >= 30 {
            if let Some(metrics) = &self.metrics {
                metrics.monitor_start_limited();
            }
            return false;
        }
        state.count += 1;
        true
    }
}

#[derive(Clone, Default)]
pub struct PublicMonitorLimiter {
    inner: Arc<PublicMonitorInner>,
    metrics: Option<Arc<HealthState>>,
}

#[derive(Default)]
struct PublicMonitorInner {
    total: AtomicUsize,
    users: Mutex<BTreeMap<String, usize>>,
    ips: Mutex<BTreeMap<String, usize>>,
    mounts: Mutex<BTreeMap<String, usize>>,
}

pub struct PublicMonitorSlot {
    limiter: PublicMonitorLimiter,
    user: String,
    ip: String,
    mountpoint: String,
}

impl PublicMonitorLimiter {
    pub fn track_metrics(&mut self, metrics: Arc<HealthState>) {
        self.metrics = Some(metrics);
    }

    pub fn acquire(&self, user: &str, ip: &str, mountpoint: &str) -> Option<PublicMonitorSlot> {
        let mut users = self
            .inner
            .users
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut ips = self
            .inner
            .ips
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut mounts = self
            .inner
            .mounts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.inner.total.load(Ordering::Acquire) >= 2000
            || users.get(user).copied().unwrap_or_default() >= 2
            || ips.get(ip).copied().unwrap_or_default() >= 4
            || mounts.get(mountpoint).copied().unwrap_or_default() >= 200
        {
            if let Some(metrics) = &self.metrics {
                metrics.monitor_busy();
            }
            return None;
        }
        self.inner.total.fetch_add(1, Ordering::AcqRel);
        if let Some(metrics) = &self.metrics {
            metrics.set_public_monitor_viewers(self.inner.total.load(Ordering::Acquire));
        }
        *users.entry(user.to_owned()).or_default() += 1;
        *ips.entry(ip.to_owned()).or_default() += 1;
        *mounts.entry(mountpoint.to_owned()).or_default() += 1;
        Some(PublicMonitorSlot {
            limiter: self.clone(),
            user: user.to_owned(),
            ip: ip.to_owned(),
            mountpoint: mountpoint.to_owned(),
        })
    }
}

impl Drop for PublicMonitorSlot {
    fn drop(&mut self) {
        self.limiter.inner.total.fetch_sub(1, Ordering::AcqRel);
        if let Some(metrics) = &self.limiter.metrics {
            metrics.set_public_monitor_viewers(self.limiter.inner.total.load(Ordering::Acquire));
        }
        let mut users = self
            .limiter
            .inner
            .users
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = users.get_mut(&self.user) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                users.remove(&self.user);
            }
        }
        let mut ips = self
            .limiter
            .inner
            .ips
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = ips.get_mut(&self.ip) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                ips.remove(&self.ip);
            }
        }
        let mut mounts = self
            .limiter
            .inner
            .mounts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = mounts.get_mut(&self.mountpoint) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                mounts.remove(&self.mountpoint);
            }
        }
    }
}

#[derive(Clone, Serialize)]
struct PublicRecord {
    #[serde(flatten)]
    record: StrRecord,
    region: Option<String>,
    coverage_radius_m: Option<f64>,
    source_generation: Option<u64>,
}

pub async fn serve_public<F>(
    listener: TcpListener,
    state: PublicState,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let connection_limiter = crate::session_limit::ConnectionLimiter::with_accept_rate(512, 256)
        .expect("valid public listener budget");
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
            let peer_ip = accepted.1.ip().to_string();
            let mut stream = accepted.0;
            let _ =
                scope_request_scheme(RequestScheme::Http, handle(&mut stream, &state, &peer_ip))
                    .await;
        });
    }
}

pub async fn serve_public_tls<F>(
    listener: TcpListener,
    certificate_pem: String,
    private_key_pem: String,
    state: PublicState,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let tls = ReloadableTlsConfig::from_pem(&certificate_pem, &private_key_pem)?;
    serve_public_tls_reloadable(listener, tls, state, shutdown).await
}

pub async fn serve_public_tls_reloadable<F>(
    listener: TcpListener,
    tls: ReloadableTlsConfig,
    state: PublicState,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let connection_limiter = crate::session_limit::ConnectionLimiter::with_accept_rate(512, 256)
        .expect("valid public listener budget");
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
            let Ok(peer_ip) =
                resolve_client_ip(&mut stream, peer.ip(), state.proxy_protocol.as_ref()).await
            else {
                return;
            };
            let acceptor = TlsAcceptor::from(acceptor);
            if let Ok(Ok(mut stream)) =
                timeout(Duration::from_secs(5), acceptor.accept(stream)).await
            {
                let _ = scope_request_scheme(
                    RequestScheme::Https,
                    handle(&mut stream, &state, &peer_ip.to_string()),
                )
                .await;
            }
        });
    }
}

async fn handle<S>(stream: &mut S, state: &PublicState, peer_ip: &str) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let request = match timeout(Duration::from_secs(5), read_public_request(stream)).await {
        Ok(Ok(request)) => request,
        Ok(Err(status)) => {
            return stream
                .write_all(&response(
                    status,
                    json!({"code":"BAD_REQUEST","message":"invalid or oversized public request"}),
                ))
                .await;
        }
        Err(_) => {
            return stream
                .write_all(&response(
                    408,
                    json!({"code":"REQUEST_TIMEOUT","message":"request timed out"}),
                ))
                .await;
        }
    };
    let request = String::from_utf8_lossy(&request);
    let (head, request_body) = request.split_once("\r\n\r\n").unwrap_or((&request, ""));
    let Some(first) = head.lines().next() else {
        return stream
            .write_all(&response(400, json!({"code":"BAD_REQUEST"})))
            .await;
    };
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let path = parts.next().unwrap_or_default();
    let headers = head.lines().skip(1).collect::<Vec<_>>();
    let peer_ip = peer_ip
        .parse::<std::net::IpAddr>()
        .map(|peer_ip| {
            forwarded_client_ip(
                peer_ip,
                header(&headers, "x-forwarded-for"),
                state.trusted_http_proxy.as_ref(),
            )
        })
        .unwrap_or_else(|_| std::net::IpAddr::from([127, 0, 0, 1]))
        .to_string();
    let peer_ip = peer_ip.as_str();
    let (path, query) = path.split_once('?').unwrap_or((path, ""));
    let query = parse_query(query);
    if method == "GET" && matches!(path, "/" | "/public/") {
        return stream
            .write_all(&html_response(
                PUBLIC_HTML,
                tile_origins(state.map_tiles.as_ref()),
            ))
            .await;
    }
    if method == "GET" && path == "/app.js" {
        return stream.write_all(&javascript_response(PUBLIC_JS)).await;
    }
    if method == "POST" && path == "/api/v1/auth/login" {
        let Ok(body) = serde_json::from_str::<Value>(request_body) else {
            return stream
                .write_all(&response(400, json!({"code":"BAD_REQUEST"})))
                .await;
        };
        let (Some(username), Some(password)) = (
            body.get("username").and_then(Value::as_str),
            body.get("password").and_then(Value::as_str),
        ) else {
            return stream
                .write_all(&response(400, json!({"code":"BAD_REQUEST"})))
                .await;
        };
        if !crate::admin_auth::valid_login_username(username) {
            return stream
                .write_all(&response(
                    400,
                    json!({"code":"BAD_REQUEST","message":"username is invalid"}),
                ))
                .await;
        }
        let ip_key = format!("ip:{peer_ip}");
        let user_key = format!("user:{username}");
        let mut retry_after = state
            .login_limiter
            .retry_after_cluster(state.runtime.as_ref(), &ip_key)
            .await;
        if retry_after.is_none() {
            retry_after = state
                .login_limiter
                .retry_after_cluster(state.runtime.as_ref(), &user_key)
                .await;
        }
        if let Some(retry_after) = retry_after {
            audit_public_login(state, peer_ip, username, "rate_limited");
            return stream
                .write_all(&response_with_headers(
                    429,
                    json!({"code":"RATE_LIMITED"}),
                    &[("Retry-After", retry_after.to_string())],
                ))
                .await;
        }
        let issued = match public_auth::login(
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
                audit_public_login(state, peer_ip, username, "success");
                issued
            }
            Err(PublicAuthError::Invalid) => {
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
                    audit_public_login(state, peer_ip, username, "locked");
                    return stream
                        .write_all(&response_with_headers(
                            429,
                            json!({"code":"RATE_LIMITED"}),
                            &[("Retry-After", retry_after.to_string())],
                        ))
                        .await;
                }
                audit_public_login(state, peer_ip, username, "failure");
                return stream
                    .write_all(&response(401, json!({"code":"UNAUTHENTICATED"})))
                    .await;
            }
            Err(_) => {
                audit_public_login(state, peer_ip, username, "unavailable");
                return stream
                    .write_all(&response(503, json!({"code":"UNAVAILABLE"})))
                    .await;
            }
        };
        let role = issued.identity.role;
        return stream
            .write_all(&response_with_headers(
                200,
                json!({
                    "user_id": issued.identity.user_id,
                    "username": issued.identity.username,
                    "role": role,
                    "capabilities": public_capabilities(&role),
                    "csrf_token": issued.identity.csrf_token,
                    "expires_at": issued.expires_at,
                }),
                &[("Set-Cookie", session_cookie(&issued.cookie_value))],
            ))
            .await;
    }
    let cookie_name = public_session_cookie(current_request_scheme());
    let cookie = header(&headers, "cookie").and_then(|value| {
        value.split(';').find_map(|part| {
            let (name, value) = part.trim().split_once('=')?;
            (name == cookie_name).then_some(value)
        })
    });
    let identity = match cookie {
        Some(cookie) => public_auth::authenticate(&state.accounts, cookie)
            .await
            .map(Some),
        None => Ok(None),
    };
    if method == "POST" && path == "/api/v1/auth/logout" {
        let Ok(Some(identity)) = identity else {
            return stream
                .write_all(&response(401, json!({"code":"UNAUTHENTICATED"})))
                .await;
        };
        if !csrf_valid(&headers, &identity.csrf_token) {
            return stream
                .write_all(&response(403, json!({"code":"CSRF_INVALID"})))
                .await;
        }
        let _ = public_auth::logout(&state.accounts, &identity).await;
        return stream
            .write_all(&response_with_headers(
                204,
                Value::Null,
                &[
                    (
                        "Set-Cookie",
                        session_cookie_named(PUBLIC_SESSION_COOKIE_HTTP, "", 0),
                    ),
                    (
                        "Set-Cookie",
                        session_cookie_named(PUBLIC_SESSION_COOKIE_TLS, "", 0),
                    ),
                ],
            ))
            .await;
    }
    if method == "GET" && path == "/api/v1/auth/session" {
        return match identity {
            Ok(Some(identity)) => {
                stream
                    .write_all(&response(
                        200,
                        json!({
                            "authenticated": true,
                            "user_id": identity.user_id,
                            "username": identity.username,
                            "role": identity.role,
                            "capabilities": public_capabilities(&identity.role),
                            "csrf_token": identity.csrf_token,
                        }),
                    ))
                    .await
            }
            Ok(None) | Err(PublicAuthError::Invalid) => {
                stream
                    .write_all(&response(
                        200,
                        json!({
                            "authenticated": false,
                            "role": "anonymous",
                            "capabilities": ["map", "stations"],
                        }),
                    ))
                    .await
            }
            Err(_) => {
                stream
                    .write_all(&response(503, json!({"code":"UNAVAILABLE"})))
                    .await
            }
        };
    }
    if method == "GET" && path == "/api/v1/auth/csrf" {
        return match identity {
            Ok(Some(identity)) => {
                stream
                    .write_all(&response(200, json!({"csrf_token": identity.csrf_token})))
                    .await
            }
            _ => {
                stream
                    .write_all(&response(401, json!({"code":"UNAUTHENTICATED"})))
                    .await
            }
        };
    }
    if method == "POST"
        && let Some(mountpoint) = monitor_mountpoint(path, "/ticket")
    {
        let Ok(Some(identity)) = identity else {
            return stream
                .write_all(&response(401, json!({"code":"UNAUTHENTICATED"})))
                .await;
        };
        if !csrf_valid(&headers, &identity.csrf_token) {
            return stream
                .write_all(&response(403, json!({"code":"CSRF_INVALID"})))
                .await;
        }
        if !state.monitor_starts.allow(&identity.user_id) {
            return stream
                .write_all(&response_with_headers(
                    429,
                    json!({"code":"MONITOR_RATE_LIMITED"}),
                    &[("Retry-After", "60".to_owned())],
                ))
                .await;
        }
        let records = public_records(state).await;
        let Some(record) = records.get(mountpoint) else {
            return stream
                .write_all(&response(404, json!({"code":"NOT_FOUND"})))
                .await;
        };
        return match public_auth::issue_ticket(
            &state.accounts,
            &identity,
            mountpoint,
            peer_ip,
            record.source_generation,
        )
        .await
        {
            Ok(ticket) => {
                let cookie = cookie_named(
                    MONITOR_TICKET_COOKIE,
                    &ticket,
                    &format!("/api/v1/monitors/{mountpoint}/ws"),
                    60,
                );
                stream
                    .write_all(&response_with_headers(
                        201,
                        json!({"expires_in": 60}),
                        &[("Set-Cookie", cookie)],
                    ))
                    .await
            }
            Err(_) => {
                stream
                    .write_all(&response(503, json!({"code":"UNAVAILABLE"})))
                    .await
            }
        };
    }
    if method == "GET"
        && let Some(mountpoint) = monitor_mountpoint(path, "/ws")
    {
        if !websocket_origin_allowed_for_scheme(&headers, current_request_scheme()) {
            return stream
                .write_all(&response(
                    403,
                    json!({"code":"FORBIDDEN","message":"WebSocket origin mismatch"}),
                ))
                .await;
        }
        let ticket = header(&headers, "cookie").and_then(|value| {
            value.split(';').find_map(|part| {
                let (name, value) = part.trim().split_once('=')?;
                (name == MONITOR_TICKET_COOKIE).then_some(value)
            })
        });
        let Some(ticket) = ticket else {
            return stream
                .write_all(&response(401, json!({"code":"TICKET_REQUIRED"})))
                .await;
        };
        let (identity, source_generation) =
            match public_auth::consume_ticket(&state.accounts, ticket, mountpoint, peer_ip).await {
                Ok(value) => value,
                Err(_) => {
                    return stream
                        .write_all(&response(401, json!({"code":"INVALID_TICKET"})))
                        .await;
                }
            };
        return serve_public_websocket(
            stream,
            state,
            &headers,
            mountpoint,
            identity,
            peer_ip,
            source_generation,
        )
        .await;
    }
    if method != "GET" {
        return stream
            .write_all(&response(405, json!({"code":"METHOD_NOT_ALLOWED"})))
            .await;
    }
    let records = public_records(state).await;
    if let Some(mountpoint) = path
        .strip_prefix("/api/v1/public/streams/")
        .and_then(|path| path.strip_suffix("/history"))
    {
        if !records.contains_key(mountpoint) {
            return stream
                .write_all(&response(404, json!({"code":"NOT_FOUND"})))
                .await;
        }
        let limit = query
            .get("limit")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(60)
            .clamp(1, 300);
        return stream
            .write_all(
                &public_cached_json(
                    &headers,
                    json!({
                        "mountpoint": mountpoint,
                        "points": state.hub.source_history(mountpoint, limit),
                    }),
                )
                .await,
            )
            .await;
    }
    let bbox = if path == "/api/v1/public/map/stations" {
        match query
            .get("bbox")
            .map(|value| parse_map_bbox(value))
            .transpose()
        {
            Ok(bbox) => bbox,
            Err(message) => {
                return stream
                    .write_all(&response(
                        400,
                        json!({"code":"BAD_REQUEST","message":message}),
                    ))
                    .await;
            }
        }
    } else {
        None
    };
    let body = match path {
        "/api/v1/public/str" => json!({
            "mountpoints": records.values().collect::<Vec<_>>(),
        }),
        "/api/v1/mountpoints" => mountpoints(&records, &query),
        "/api/v1/public/map/stations" => map_stations(&records, bbox),
        "/api/v1/public/map/config" => {
            let tiles = state
                .map_tiles
                .clone()
                .unwrap_or_else(PublicMapTiles::openstreetmap);
            let options = public_map_options(state.map_tiles.as_ref());
            let selected = options
                .iter()
                .find(|option| option.tiles == tiles)
                .map(|option| option.id.as_str())
                .unwrap_or("custom");
            json!({
                "tiles": tiles,
                "selected": selected,
                "map_options": options,
            })
        }
        _ => {
            return stream
                .write_all(&response(
                    404,
                    json!({"code":"NOT_FOUND","message":"unknown public route"}),
                ))
                .await;
        }
    };
    stream
        .write_all(&public_cached_json(&headers, body).await)
        .await
}

fn monitor_mountpoint<'a>(path: &'a str, suffix: &str) -> Option<&'a str> {
    path.strip_prefix("/api/v1/monitors/")?
        .strip_suffix(suffix)
        .filter(|mountpoint| !mountpoint.is_empty())
}

fn public_capabilities(role: &str) -> Vec<&'static str> {
    let mut capabilities = vec!["map", "stations"];
    if role == "user" || role == "admin" {
        capabilities.extend(["monitor", "account"]);
    }
    if role == "admin" {
        capabilities.extend([
            "admin",
            "sources",
            "accounts",
            "near",
            "security",
            "operations",
            "upgrade",
            "pki",
            "audit",
        ]);
    }
    capabilities
}

fn public_map_options(configured: Option<&PublicMapTiles>) -> Vec<PublicMapOption> {
    let osm = PublicMapTiles::openstreetmap();
    let amap = PublicMapTiles::amap();
    let mut options = vec![
        PublicMapOption {
            id: "osm".to_owned(),
            label: "OpenStreetMap".to_owned(),
            tiles: osm.clone(),
        },
        PublicMapOption {
            id: "amap".to_owned(),
            label: "AMap".to_owned(),
            tiles: amap.clone(),
        },
    ];
    if let Some(configured) = configured
        && configured != &osm
        && configured != &amap
    {
        options.insert(
            0,
            PublicMapOption {
                id: "custom".to_owned(),
                label: "Configured map".to_owned(),
                tiles: configured.clone(),
            },
        );
    }
    options
}

fn audit_public_login(state: &PublicState, peer_ip: &str, username: &str, result: &str) {
    state.audit.record(AuditEvent {
        timestamp: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        request_id: format!("public-{}", rand::random::<u64>()),
        actor: username.to_owned(),
        source_ip: Some(peer_ip.to_owned()),
        action: "auth.public_login".to_owned(),
        target: "public monitor session".to_owned(),
        result: result.to_owned(),
        details: json!({}),
    });
}

const PUBLIC_MAX_HEAD_BYTES: usize = 16 * 1024;
const PUBLIC_MAX_BODY_BYTES: usize = 64 * 1024;

async fn read_public_request<S>(stream: &mut S) -> Result<Vec<u8>, u16>
where
    S: AsyncRead + Unpin,
{
    timeout(Duration::from_secs(5), async {
        let mut request = Vec::new();
        let mut chunk = [0_u8; 4096];
        loop {
            let head_end = find_bytes(&request, b"\r\n\r\n");
            let total_length = if let Some(head_end) = head_end {
                if head_end > PUBLIC_MAX_HEAD_BYTES {
                    return Err(431);
                }
                let Ok(head) = std::str::from_utf8(&request[..head_end]) else {
                    return Err(400);
                };
                let mut content_length = 0;
                for line in head.lines().skip(1) {
                    let Some((name, value)) = line.split_once(':') else {
                        continue;
                    };
                    if name.eq_ignore_ascii_case("content-length") {
                        let Ok(length) = value.trim().parse::<usize>() else {
                            return Err(400);
                        };
                        content_length = content_length.max(length);
                    }
                }
                if content_length > PUBLIC_MAX_BODY_BYTES {
                    return Err(413);
                }
                head_end + 4 + content_length
            } else {
                PUBLIC_MAX_HEAD_BYTES
            };
            if request.len() >= total_length {
                request.truncate(total_length);
                return Ok(request);
            }
            let read = stream.read(&mut chunk).await.map_err(|_| 400_u16)?;
            if read == 0 {
                return Err(400);
            }
            request.extend_from_slice(&chunk[..read]);
            if request.len() > PUBLIC_MAX_HEAD_BYTES + PUBLIC_MAX_BODY_BYTES {
                return Err(413);
            }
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

async fn serve_public_websocket<S>(
    stream: &mut S,
    state: &PublicState,
    headers: &[&str],
    mountpoint: &str,
    identity: PublicIdentity,
    peer_ip: &str,
    source_generation: Option<u64>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if state.hub.source_profile(mountpoint).is_none()
        && let Some(relays) = &state.relays
        && relays.ensure(mountpoint).await.is_err()
    {
        return stream
            .write_all(&response(503, json!({"code":"UNAVAILABLE"})))
            .await;
    }
    let Some(_slot) = state
        .websockets
        .acquire(&identity.username, peer_ip, mountpoint)
    else {
        return stream
            .write_all(&response(
                429,
                json!({"code":"MONITOR_BUSY","message":"monitor limit reached"}),
            ))
            .await;
    };
    let Some(key) = header(headers, "sec-websocket-key") else {
        return stream
            .write_all(&response(400, json!({"code":"BAD_REQUEST"})))
            .await;
    };
    if header(headers, "sec-websocket-version") != Some("13") {
        return stream
            .write_all(&response(400, json!({"code":"BAD_REQUEST"})))
            .await;
    }
    let clear_ticket = format!(
        "{MONITOR_TICKET_COOKIE}=; Path=/api/v1/monitors/{mountpoint}/ws; HttpOnly; Secure; SameSite=Strict; Max-Age=0"
    );
    stream
        .write_all(
            format!(
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\nSet-Cookie: {clear_ticket}\r\n\r\n",
                derive_accept_key(key.as_bytes()),
            )
            .as_bytes(),
        )
        .await?;
    let config = WebSocketConfig::default()
        .max_message_size(Some(64 * 1024))
        .max_frame_size(Some(64 * 1024));
    let mut web_cancel = state.connections.connection();
    web_cancel.bind(format!("web-user:{}", identity.user_id));
    let mut websocket = WebSocketStream::from_raw_socket(stream, Role::Server, Some(config)).await;
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    websocket
        .send(Message::Text(
            json!({"type":"monitor_ready","schema_version":1,"mountpoint":mountpoint})
                .to_string()
                .into(),
        ))
        .await
        .map_err(io::Error::other)?;
    loop {
        tokio::select! {
            _ = web_cancel.cancelled() => {
                let _ = websocket
                    .send(Message::Text(
                        json!({"type":"monitor_closed","reason":"AUTH_CHANGED"})
                            .to_string()
                            .into(),
                    ))
                    .await;
                break;
            }
            _ = interval.tick() => {
                if !public_auth::still_authorized(&state.accounts, &identity).await {
                    let _ = websocket
                        .send(Message::Text(
                            json!({"type":"monitor_closed","reason":"AUTH_CHANGED"})
                                .to_string()
                                .into(),
                        ))
                        .await;
                    break;
                }
                let Some((current_generation, snapshot)) =
                    monitor_snapshot(state, mountpoint).await
                else {
                    let _ = websocket
                        .send(Message::Text(
                            json!({"type":"monitor_closed","reason":"SOURCE_CHANGED"})
                                .to_string()
                                .into(),
                        ))
                        .await;
                    break;
                };
                if source_generation.is_some() && current_generation != source_generation {
                    let _ = websocket
                        .send(Message::Text(
                            json!({"type":"monitor_closed","reason":"SOURCE_CHANGED"})
                                .to_string()
                                .into(),
                        ))
                        .await;
                    break;
                }
                if !matches!(
                    timeout(
                        Duration::from_secs(2),
                        websocket.send(Message::Text(
                            json!({
                                "type":"monitor_snapshot",
                                "schema_version":1,
                                "mountpoint":mountpoint,
                                "snapshot":snapshot,
                            })
                            .to_string()
                            .into(),
                        )),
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
    Ok(())
}

async fn monitor_snapshot(state: &PublicState, mountpoint: &str) -> Option<(Option<u64>, Value)> {
    let entry = public_record(state, mountpoint).await?;
    let source_generation = entry.source_generation;
    let health = state.hub.source_health(mountpoint);
    let profile = state.hub.source_profile(mountpoint);
    Some((
        source_generation,
        json!({
            "str": entry,
            "subscribers": state.hub.subscriber_count(mountpoint).unwrap_or_default(),
            "profile": profile.map(|profile| json!({
                "satellite_count": profile.satellite_count,
                "satellite_ids": profile.satellite_ids.iter().copied().collect::<Vec<_>>(),
                "signal_count": profile.signal_count,
                "signal_ids": profile.signal_ids.iter().copied().collect::<Vec<_>>(),
                "msm_versions": profile.msm_versions.iter().copied().collect::<Vec<_>>(),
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
            })),
            "bitrate_bps": health.and_then(|health| health.bitrate_bps),
            "last_packet_age_seconds": health.and_then(|health| health.last_packet_age_seconds),
            "stream_health_warning": health.is_some_and(|health| health.warning_codes != 0),
            "valid_frame_ratio": health.and_then(|health| health.valid_frame_ratio),
            "crc_error_ratio": health.and_then(|health| health.crc_error_ratio),
        }),
    ))
}

async fn public_record(state: &PublicState, mountpoint: &str) -> Option<PublicRecord> {
    let accounts = state.accounts.snapshot();
    let configured = accounts
        .mountpoint(mountpoint)
        .filter(|mountpoint| mountpoint.enabled && mountpoint.advertise)?;
    let (mut record, source_generation) = if let Some(runtime) = &state.runtime {
        if let Some(route) = runtime.source_route(mountpoint).await {
            (route.str_record, Some(route.source_generation))
        } else {
            (
                state.hub.source_record(mountpoint)?,
                state.hub.source_generation(mountpoint),
            )
        }
    } else {
        (
            state.hub.source_record(mountpoint)?,
            state.hub.source_generation(mountpoint),
        )
    };
    apply_configured_position(&mut record, Some(configured));
    Some(PublicRecord {
        record,
        region: configured.region.clone(),
        coverage_radius_m: configured.coverage_radius_m,
        source_generation,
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

async fn public_records(state: &PublicState) -> BTreeMap<String, PublicRecord> {
    let accounts = state.accounts.snapshot();
    let mut records = state
        .hub
        .sourcetable_records()
        .into_iter()
        .map(|mut record| {
            let configured = accounts.mountpoint(&record.mountpoint);
            let region = configured.and_then(|mountpoint| mountpoint.region.clone());
            let coverage_radius_m = configured.and_then(|mountpoint| mountpoint.coverage_radius_m);
            let source_generation = state.hub.source_generation(&record.mountpoint);
            apply_configured_position(&mut record, configured);
            (
                record.mountpoint.clone(),
                PublicRecord {
                    record,
                    region,
                    coverage_radius_m,
                    source_generation,
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    if let Some(runtime) = &state.runtime {
        for mut record in runtime.sourcetable_records().await {
            let source_generation = runtime
                .source_route(&record.mountpoint)
                .await
                .map(|route| route.source_generation);
            let configured = accounts.mountpoint(&record.mountpoint);
            let region = configured.and_then(|mountpoint| mountpoint.region.clone());
            let coverage_radius_m = configured.and_then(|mountpoint| mountpoint.coverage_radius_m);
            apply_configured_position(&mut record, configured);
            records
                .entry(record.mountpoint.clone())
                .and_modify(|entry| {
                    entry.record = record.clone();
                    entry.region = region.clone();
                    entry.coverage_radius_m = coverage_radius_m;
                    entry.source_generation = source_generation;
                })
                .or_insert(PublicRecord {
                    record,
                    region,
                    coverage_radius_m,
                    source_generation,
                });
        }
    }
    records.retain(|name, _| {
        accounts
            .mountpoint(name)
            .is_some_and(|mountpoint| mountpoint.enabled && mountpoint.advertise)
    });
    records
}

fn apply_configured_position(
    record: &mut StrRecord,
    configured: Option<&rcaster_core::account::Mountpoint>,
) {
    let missing = record
        .latitude
        .parse::<f64>()
        .ok()
        .zip(record.longitude.parse::<f64>().ok())
        .is_none_or(|(latitude, longitude)| latitude == 0.0 && longitude == 0.0);
    if missing
        && let Some((latitude, longitude)) =
            configured.and_then(|mountpoint| mountpoint.latitude.zip(mountpoint.longitude))
    {
        record.latitude = format!("{latitude:.7}");
        record.longitude = format!("{longitude:.7}");
    }
}

fn mountpoints(
    records: &BTreeMap<String, PublicRecord>,
    query: &BTreeMap<String, String>,
) -> Value {
    let limit = query
        .get("limit")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(100)
        .clamp(1, 500);
    let cursor = query.get("cursor").map(String::as_str);
    let region = query.get("region").map(String::as_str);
    let filtered = records
        .values()
        .filter(|record| cursor.is_none_or(|cursor| record.record.mountpoint.as_str() > cursor))
        .filter(|record| region.is_none_or(|region| record.region.as_deref() == Some(region)))
        .cloned()
        .collect::<Vec<_>>();
    let next_cursor =
        (filtered.len() > limit).then(|| filtered[limit - 1].record.mountpoint.clone());
    json!({
        "mountpoints": filtered.into_iter().take(limit).collect::<Vec<_>>(),
        "next_cursor": next_cursor,
    })
}

fn map_stations(records: &BTreeMap<String, PublicRecord>, bbox: Option<MapBbox>) -> Value {
    let features = records
        .values()
        .filter_map(|entry| {
            let record = &entry.record;
            let latitude = record.latitude.parse::<f64>().ok()?;
            let longitude = record.longitude.parse::<f64>().ok()?;
            if !(-90.0..=90.0).contains(&latitude)
                || !(-180.0..=180.0).contains(&longitude)
                || latitude == 0.0 && longitude == 0.0
                || bbox.is_some_and(|(min_lon, min_lat, max_lon, max_lat)| {
                    longitude < min_lon
                        || longitude > max_lon
                        || latitude < min_lat
                        || latitude > max_lat
                })
            {
                return None;
            }
            Some(json!({
                "type": "Feature",
                "geometry": {
                    "type": "Point",
                    "coordinates": [longitude, latitude],
                },
                "properties": {
                    "mountpoint": record.mountpoint,
                    "identifier": record.identifier,
                    "format": record.format,
                    "network": record.network,
                    "region": entry.region,
                    "coverage_m": entry.coverage_radius_m,
                },
            }))
        })
        .collect::<Vec<_>>();
    json!({"type": "FeatureCollection", "features": features})
}

type MapBbox = (f64, f64, f64, f64);

fn parse_map_bbox(value: &str) -> Result<MapBbox, &'static str> {
    let values = value
        .split(',')
        .map(str::parse::<f64>)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "bbox must contain four decimal coordinates")?;
    let [min_lon, min_lat, max_lon, max_lat] = values.as_slice() else {
        return Err("bbox must contain four decimal coordinates");
    };
    if !(-180.0..=180.0).contains(min_lon)
        || !(-180.0..=180.0).contains(max_lon)
        || !(-90.0..=90.0).contains(min_lat)
        || !(-90.0..=90.0).contains(max_lat)
        || min_lon > max_lon
        || min_lat > max_lat
    {
        return Err("bbox coordinates are invalid or reversed");
    }
    Ok((*min_lon, *min_lat, *max_lon, *max_lat))
}

fn parse_query(query: &str) -> BTreeMap<String, String> {
    query
        .split('&')
        .filter_map(|part| part.split_once('='))
        .map(|(name, value)| (percent_decode(name), percent_decode(value)))
        .collect()
}

fn percent_decode(value: &str) -> String {
    let input = value.as_bytes();
    let mut output = Vec::with_capacity(input.len());
    let mut index = 0;
    while index < input.len() {
        match input[index] {
            b'+' => {
                output.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < input.len() => {
                if let (Some(high), Some(low)) =
                    (hex_value(input[index + 1]), hex_value(input[index + 2]))
                {
                    output.push((high << 4) | low);
                    index += 3;
                } else {
                    output.push(input[index]);
                    index += 1;
                }
            }
            byte => {
                output.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&output).into_owned()
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn header<'a>(headers: &'a [&'a str], name: &str) -> Option<&'a str> {
    headers.iter().find_map(|line| {
        line.split_once(':')
            .filter(|(header, _)| header.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim())
    })
}

fn csrf_valid(headers: &[&str], expected: &str) -> bool {
    header(headers, "x-csrf-token").is_some_and(|supplied| {
        supplied.len() == expected.len()
            && subtle::ConstantTimeEq::ct_eq(supplied.as_bytes(), expected.as_bytes()).into()
    })
}

fn response(status: u16, body: Value) -> Vec<u8> {
    response_with_headers(status, body, &[])
}

fn response_with_headers(status: u16, body: Value, extra: &[(&str, String)]) -> Vec<u8> {
    response_text_with_headers(status, body.to_string(), extra)
}

async fn public_cached_json(headers: &[&str], body: Value) -> Vec<u8> {
    let body = Arc::<str>::from(body.to_string());
    let digest = format!("{:x}", Sha256::digest(body.as_bytes()));
    let encoding = if body.len() >= 128 {
        if accepts_encoding(headers, "br") {
            Some("br")
        } else if accepts_encoding(headers, "gzip") {
            Some("gzip")
        } else {
            None
        }
    } else {
        None
    };
    let etag = match encoding {
        Some(encoding) => format!("\"{digest}-{encoding}\""),
        None => format!("\"{digest}\""),
    };
    let mut extra = vec![
        ("ETag", etag.clone()),
        ("Cache-Control", "public, max-age=5".to_owned()),
        ("Vary", "Accept-Encoding".to_owned()),
    ];
    let not_modified = header(headers, "if-none-match").is_some_and(|value| {
        value
            .split(',')
            .map(str::trim)
            .any(|candidate| candidate == "*" || candidate == etag)
    });
    if not_modified {
        return response_bytes_with_headers(304, Vec::new(), &extra);
    }
    if let Some(encoding) = encoding {
        let compressed_body = Arc::clone(&body);
        let compressed = tokio::task::spawn_blocking(move || match encoding {
            "br" => brotli_json(&compressed_body),
            _ => gzip_json(&compressed_body),
        })
        .await
        .ok()
        .and_then(Result::ok);
        if let Some(compressed) = compressed {
            extra.push(("Content-Encoding", encoding.to_owned()));
            return response_bytes_with_headers(200, compressed, &extra);
        }
    }
    response_bytes_with_headers(200, body.as_bytes().to_vec(), &extra)
}

fn response_text_with_headers(status: u16, body: String, extra: &[(&str, String)]) -> Vec<u8> {
    response_bytes_with_headers(status, body.into_bytes(), extra)
}

fn hsts_header() -> &'static str {
    match current_request_scheme() {
        RequestScheme::Https => "Strict-Transport-Security: max-age=31536000\r\n",
        RequestScheme::Http => "",
    }
}

fn session_cookie(value: &str) -> String {
    session_cookie_named(
        public_session_cookie(current_request_scheme()),
        value,
        PUBLIC_SESSION_TTL_S,
    )
}

fn session_cookie_named(name: &str, value: &str, max_age: i64) -> String {
    cookie_named(name, value, "/api/v1", max_age)
}

fn cookie_named(name: &str, value: &str, path: &str, max_age: i64) -> String {
    let secure = match current_request_scheme() {
        RequestScheme::Https => "; Secure",
        RequestScheme::Http => "",
    };
    format!("{name}={value}; Path={path}; HttpOnly{secure}; SameSite=Strict; Max-Age={max_age}")
}

fn response_bytes_with_headers(
    status: u16,
    mut body: Vec<u8>,
    extra: &[(&str, String)],
) -> Vec<u8> {
    let reason = match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        304 => "Not Modified",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        413 => "Payload Too Large",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        503 => "Service Unavailable",
        _ => "Error",
    };
    if matches!(status, 204 | 304) {
        body.clear();
    }
    let mut head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    if !extra
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("cache-control"))
    {
        head.push_str("Cache-Control: no-cache\r\n");
    }
    head.push_str("X-Content-Type-Options: nosniff\r\n");
    head.push_str(hsts_header());
    head.push_str("Referrer-Policy: no-referrer\r\nConnection: close\r\n");
    for (name, value) in extra {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    let mut response = head.into_bytes();
    response.extend_from_slice(&body);
    response
}

fn accepts_encoding(headers: &[&str], expected: &str) -> bool {
    header(headers, "accept-encoding").is_some_and(|value| {
        value.split(',').any(|part| {
            let mut fields = part.trim().split(';');
            let encoding = fields.next().unwrap_or_default().trim();
            let enabled = fields.all(|field| {
                field
                    .trim()
                    .strip_prefix("q=")
                    .and_then(|quality| quality.parse::<f32>().ok())
                    .is_none_or(|quality| quality > 0.0)
            });
            encoding.eq_ignore_ascii_case(expected) && enabled
        })
    })
}

fn gzip_json(body: &str) -> io::Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(body.as_bytes())?;
    encoder.finish()
}

fn brotli_json(body: &str) -> io::Result<Vec<u8>> {
    let mut encoder = CompressorWriter::new(Vec::new(), 4096, 5, 22);
    encoder.write_all(body.as_bytes())?;
    Ok(encoder.into_inner())
}

fn html_response(body: &str, tile_origins: Vec<String>) -> Vec<u8> {
    let body = body.replace("__RCASTER_VERSION__", env!("CARGO_PKG_VERSION"));
    let image_sources = if tile_origins.is_empty() {
        "'self' data: blob:".to_owned()
    } else {
        format!("'self' data: blob: {}", tile_origins.join(" "))
    };
    let connect_sources = if tile_origins.is_empty() {
        "'self' ws: wss:".to_owned()
    } else {
        format!("'self' ws: wss: {}", tile_origins.join(" "))
    };
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nCache-Control: no-store\r\nContent-Security-Policy: default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'unsafe-inline'; img-src {image_sources}; connect-src {connect_sources}\r\nX-Content-Type-Options: nosniff\r\n{hsts}Referrer-Policy: strict-origin-when-cross-origin\r\nConnection: close\r\n\r\n{body}",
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

fn tile_origin(tiles: &PublicMapTiles) -> Option<String> {
    url_origin(&tiles.url_template)
}

fn url_origin(url: &str) -> Option<String> {
    let rest = url.strip_prefix("https://")?;
    let end = rest.find(['/', '?']).unwrap_or(rest.len());
    (end > 0).then(|| format!("https://{}", &rest[..end]))
}

fn tile_origins(configured: Option<&PublicMapTiles>) -> Vec<String> {
    let mut origins = Vec::new();
    for option in public_map_options(configured) {
        if let Some(origin) = tile_origin(&option.tiles) {
            origins.push(origin);
        }
        origins.extend(
            option
                .tiles
                .fallback_url_templates
                .iter()
                .filter_map(|url| url_origin(url)),
        );
        if let Some(origin) = option
            .tiles
            .label_url_template
            .as_deref()
            .and_then(url_origin)
        {
            origins.push(origin);
        }
    }
    origins.sort();
    origins.dedup();
    origins
}

const PUBLIC_HTML: &str = r##"<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>RCaster</title>
<style>
*{box-sizing:border-box}[hidden]{display:none!important}html,body{width:100%;height:100%;margin:0}body{font:15px system-ui;background:#edf2f6;color:#17202a;overflow:hidden}
.portal-header{height:64px;display:flex;align-items:center;gap:16px;padding:0 20px;background:#17202a;color:#fff}.portal-brand{font-weight:750;letter-spacing:.2px;white-space:nowrap}.portal-brand-subtitle{font-weight:450;color:#cbd5e1}.portal-spacer{flex:1}.portal-user{display:flex;align-items:center;gap:12px;min-width:0}.portal-user-name{max-width:180px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.portal-user button,.login-card button{border:0;border-radius:7px;padding:9px 15px;background:#e2e8f0;color:#0f172a;font-weight:650}.portal-user button:hover,.login-card button:hover{background:#fff}.portal-language{border:1px solid #475569;border-radius:7px;padding:8px 9px;background:#0f172a;color:#fff}
.portal-shell{height:calc(100vh - 64px);display:flex}.portal-sidebar{width:240px;flex:none;background:#fff;border-right:1px solid #d9dee5;padding:18px;display:flex;flex-direction:column;overflow:auto}.portal-sidebar nav{display:flex;flex-direction:column;gap:5px}.portal-sidebar a{display:block;color:#334155;text-decoration:none;padding:10px 12px;border-radius:7px}.portal-sidebar a:hover,.portal-sidebar a[aria-current="page"]{background:#e2e8f0;color:#0f172a;font-weight:650}.nav-section{margin:7px 12px 2px;color:#64748b;font-size:11px;font-weight:700;letter-spacing:.09em;text-transform:uppercase}.portal-admin-nav{display:flex;flex-direction:column;gap:5px;border-top:1px solid #e2e8f0;margin-top:14px;padding-top:10px}.portal-sidebar-footer{margin-top:auto;padding-top:18px;border-top:1px solid #e2e8f0;color:#64748b;font-size:13px}.portal-sidebar-footer button{width:100%;margin-top:10px}
.portal-brand-meta{display:flex;flex-direction:column;gap:5px;margin-top:10px;font-size:12px}.portal-sidebar .portal-brand-meta a{display:inline;padding:0;color:#2563eb;text-decoration:none}.portal-sidebar .portal-brand-meta a:hover{background:none;text-decoration:underline}
.portal-content{flex:1;min-width:0;overflow:auto;padding:18px}.portal-page[hidden]{display:none}.portal-page>section{background:#fff;border:1px solid #d9dee5;border-radius:9px;padding:16px;margin-bottom:14px;overflow-x:auto}
.map-page{height:100%;display:flex;flex-direction:column;min-height:420px}
.map-controls{position:absolute;right:12px;bottom:12px;display:flex;flex-direction:column;gap:6px;z-index:5}
.map-controls button{width:34px;height:34px;padding:0;border-radius:8px;border:1px solid #cbd5e1;background:#ffffffdb;font-size:16px;line-height:1;cursor:pointer;display:flex;align-items:center;justify-content:center}
.map-controls button:hover{background:#fff}
.map-controls button:focus-visible{outline:2px solid #2563eb;outline-offset:1px}
.map-controls #map-reset{width:auto;padding:0 8px;font-size:12px}
#portal-toasts{position:fixed;right:16px;bottom:16px;z-index:60;display:flex;flex-direction:column;gap:8px;max-width:min(420px,calc(100vw - 32px));pointer-events:none}
.portal-toast{padding:10px 14px;border-radius:8px;font-size:14px;line-height:1.45;box-shadow:0 10px 30px #0f172a26;background:#17202a;color:#fff;pointer-events:auto}
.portal-toast.error{background:#b91c1c}
@media(max-width:700px){#portal-toasts{left:10px;right:10px;bottom:10px;max-width:none}}.map-toolbar{display:flex;align-items:center;gap:14px;margin-bottom:12px}.map-toolbar h1{font-size:24px;margin:0}.map-toolbar p{margin:0;color:#64748b}.map-provider-picker{display:flex;align-items:center;gap:7px;margin-left:auto;color:#475569;font-size:12px}.map-provider-picker select{border:1px solid #cbd5e1;border-radius:7px;padding:7px 28px 7px 9px;background:#fff;color:#17202a}#map-shell{position:relative;flex:1;min-height:420px;overflow:hidden;border:1px solid #cbd5e1;border-radius:10px;background:#e8eef3}#tile-layer{position:absolute;inset:0;overflow:hidden;background:#e8eef3}#tile-layer img{position:absolute;width:256px;height:256px;user-select:none;pointer-events:none}#map{position:absolute;inset:0;width:100%;height:100%;border:0;background:transparent;cursor:grab;touch-action:none}#map circle:focus{outline:3px solid #f59e0b;outline-offset:3px}#map-attribution{position:absolute;right:5px;bottom:4px;z-index:3;padding:2px 6px;background:#ffffffd9;font-size:11px;color:#374151}#map-attribution:empty{display:none}
input{width:min(360px,100%);padding:9px;margin:4px 0;border:1px solid #cbd5e1;border-radius:6px}table{border-collapse:collapse;width:100%;min-width:620px}td,th{text-align:left;padding:8px;border-bottom:1px solid #e5e7eb}pre{white-space:pre-wrap;overflow:auto;max-width:100%}#skyplot{max-width:420px;width:100%;display:block}canvas{width:100%;height:220px;background:#f9fafb;border:1px solid #e5e7eb}
#admin-frame{width:100%;height:calc(100vh - 102px);border:0;border-radius:8px;background:#f3f5f7}.login-card{width:min(420px,calc(100vw - 32px));border:0;border-radius:12px;padding:22px;box-shadow:0 24px 80px #0f172a55}.login-card::backdrop{background:#0f172a99}.login-card h2{margin-top:0}.login-card label{display:block;margin:10px 0}.login-card button{width:100%;margin-top:10px;background:#17202a;color:#fff}.login-close{position:absolute;right:12px;top:8px;background:transparent!important;color:#475569!important;width:auto!important;font-size:22px}.map-empty-state{position:absolute;left:50%;top:50%;z-index:2;transform:translate(-50%,-50%);width:min(360px,calc(100% - 32px));padding:18px 20px;border:1px solid #cbd5e1;border-radius:10px;background:#fffffff2;box-shadow:0 12px 36px #0f172a1f;text-align:center;pointer-events:none}.map-empty-state strong{display:block;margin-bottom:5px;font-size:17px}.map-empty-state span{color:#64748b;font-size:13px}
#status,#session-status{color:#64748b;font-size:13px}#data-freshness[data-stale="true"]{color:#b91c1c!important}
.mobile-menu{display:none;background:transparent!important;color:#fff!important;padding:6px 10px!important}.login-error{color:#b91c1c;font-size:13px;margin:8px 0 0;min-height:1px}
@media(max-width:700px){.portal-header{height:60px;padding:0 10px;gap:8px}.portal-brand-subtitle{display:none}.portal-user{gap:8px}.portal-user-name{max-width:72px}.portal-user button{padding:8px 12px}.portal-language{padding:7px}.portal-shell{height:calc(100vh - 60px);display:block}.portal-sidebar{position:fixed;z-index:20;inset:60px max(32px,12vw) 0 0;width:auto;box-shadow:8px 0 30px #0f172a33}.portal-content{padding:10px}.mobile-menu{display:block}.map-toolbar{flex-wrap:wrap}.map-provider-picker{margin-left:0}.map-page{min-height:calc(100vh - 80px)}#map-shell{min-height:calc(100vh - 156px)}#admin-frame{height:calc(100vh - 88px)}}
</style></head>
<body>
<header class="portal-header"><button class="mobile-menu" id="portal-menu" onclick="togglePortalSidebar()" aria-label="Open navigation">☰</button><strong class="portal-brand">Rcaster <span class="portal-brand-subtitle">(2RTK NTRIP Caster)</span></strong><div class="portal-spacer"></div><div class="portal-user"><select id="portal-language" class="portal-language" aria-label="Language"><option value="zh-CN">中文</option><option value="en">English</option></select><span id="portal-user-name" class="portal-user-name"></span><button id="portal-login-button" onclick="openPortalLogin()" data-i18n="auth.login">Login</button><button id="portal-logout-button" hidden onclick="logout()" data-i18n="auth.logout">Logout</button></div></header>
<div class="portal-shell">
<aside id="portal-sidebar" class="portal-sidebar" hidden>
<nav aria-label="Portal pages"><p class="nav-section" data-i18n="nav.public">Public</p><a href="#/map" data-capability="map" data-i18n="nav.map">Map</a><a href="#/stations" data-capability="stations" data-i18n="nav.stations">Stations</a><a href="#/monitor" data-capability="monitor" data-i18n="nav.monitor">Monitor</a>
<div id="portal-admin-nav" class="portal-admin-nav" hidden><p class="nav-section" data-i18n="nav.administration">Administration</p><a href="#/admin/overview" data-capability="admin" data-i18n="nav.overview">Overview</a><a href="#/admin/sources" data-capability="sources" data-i18n="nav.sources">Sources</a><a href="#/admin/users" data-capability="accounts" data-i18n="nav.users">Users</a><a href="#/admin/mountpoints" data-capability="accounts" data-i18n="nav.mountpoints">Mountpoints</a><a href="#/admin/near" data-capability="near" data-i18n="nav.near">Sessions &amp; NEAR</a><a href="#/admin/security" data-capability="security" data-i18n="nav.security">Access Security</a><a href="#/admin/operations" data-capability="operations" data-i18n="nav.operations">Configuration &amp; Operations</a><a href="#/admin/upgrade" data-capability="upgrade" data-i18n="nav.upgrade">Rolling Upgrade</a><a href="#/admin/pki" data-capability="pki" data-i18n="nav.pki">PKI</a><a href="#/admin/audit" data-capability="audit" data-i18n="nav.audit">Audit</a></div>
</nav>
<div class="portal-sidebar-footer"><p id="session-status" role="status" aria-live="polite" data-i18n="session.anonymous">Anonymous directory is read-only.</p><p id="status" role="status" aria-live="polite"></p><div class="portal-brand-meta"><span>版本 __RCASTER_VERSION__</span><a href="https://2RTK.com" target="_blank" rel="noopener noreferrer">2RTK.com</a><a href="mailto:i@jia.im">i@jia.im</a></div></div>
</aside>
<main id="portal-content" class="portal-content">
<div id="portal-map-page" class="portal-page map-page"><div class="map-toolbar"><h1 data-i18n="map.onlineStations">Online stations</h1><p id="data-freshness" role="status" aria-live="polite"></p><div class="map-provider-picker"><span data-i18n="map.provider">Map</span><select id="map-provider" aria-label="Map provider" data-i18n-aria="map.provider"><option value="">Loading maps...</option></select></div></div><div id="map-shell"><div id="tile-layer" aria-hidden="true"></div><svg id="map" viewBox="0 0 1000 600" role="img" aria-label="Station map. Drag to pan; pinch or use the mouse wheel to zoom." data-i18n-aria="map.aria"></svg><div id="map-empty-state" class="map-empty-state"><strong data-i18n="map.emptyTitle">No online stations right now</strong><span data-i18n="map.emptyDescription">Stations appear here automatically after a source connects.</span></div><div id="map-controls" class="map-controls"><button type="button" id="map-zoom-in" aria-label="放大" data-i18n-aria="map.zoomIn">+</button><button type="button" id="map-zoom-out" aria-label="缩小" data-i18n-aria="map.zoomOut">−</button><button type="button" id="map-reset" aria-label="复位视野" data-i18n-aria="map.reset">复位</button></div><div id="map-attribution"></div></div></div>
<div id="portal-stations-page" class="portal-page" hidden><section><h2 data-i18n="stations.title">Mountpoints</h2><table><thead><tr><th data-i18n="table.mountpoint">Mountpoint</th><th data-i18n="table.format">Format</th><th data-i18n="table.region">Region</th><th data-i18n="table.action">Action</th></tr></thead><tbody id="mounts"></tbody></table></section></div>
<div id="portal-monitor-page" class="portal-page" hidden><section><h2 data-i18n="monitor.title">Live monitor</h2><button id="monitor-retry" hidden onclick="retryMonitor()" data-i18n="monitor.retry">Retry monitor</button><div id="satellites" data-i18n="monitor.noSource">No active source.</div><svg id="skyplot" viewBox="0 0 300 300" role="img" aria-label="Satellite skyplot" data-i18n-aria="monitor.skyplotAria"></svg><pre id="monitor" data-i18n="monitor.signInPrompt">Sign in and select Monitor.</pre><canvas id="chart" width="1000" height="220"></canvas></section></div>
<div id="portal-admin-page" class="portal-page" hidden><iframe id="admin-frame" title="RCaster administration"></iframe></div>
</main>
</div>
<dialog id="portal-login-dialog" class="login-card" onkeydown="if(event.key==='Enter')portalLogin()"><button class="login-close" aria-label="Close" data-i18n-aria="auth.close" onclick="closePortalLogin()">×</button><h2 data-i18n="auth.signIn">Sign in</h2><label><span data-i18n="auth.username">Username</span> <input id="username" autocomplete="username"></label><label><span data-i18n="auth.password">Password</span> <input id="password" type="password" autocomplete="current-password"></label><p id="portal-login-error" class="login-error" role="alert"></p><button onclick="portalLogin()" data-i18n="auth.signIn">Sign in</button></dialog>
<script src="/app.js" defer></script></body></html>"##;

const PUBLIC_JS: &str = include_str!("public_app.js");

#[cfg(test)]
mod tests {
    use super::{
        MonitorStartLimiter, PublicMapTiles, PublicMonitorLimiter, monitor_mountpoint, tile_origin,
    };

    #[test]
    fn public_monitor_limiter_enforces_user_and_ip_limits() {
        let limiter = PublicMonitorLimiter::default();
        let first = limiter
            .acquire("viewer", "192.0.2.1", "C63")
            .expect("first");
        let second = limiter
            .acquire("viewer", "192.0.2.1", "C63")
            .expect("second");
        assert!(limiter.acquire("viewer", "192.0.2.1", "C63").is_none());
        drop(first);
        let replacement = limiter
            .acquire("viewer", "192.0.2.1", "C63")
            .expect("replacement");
        let other = limiter.acquire("other", "192.0.2.1", "C63").expect("other");
        let third = limiter.acquire("third", "192.0.2.1", "C63").expect("third");
        assert!(limiter.acquire("fourth", "192.0.2.1", "C63").is_none());
        drop((second, replacement, other, third));
    }

    #[test]
    fn monitor_start_limiter_allows_thirty_starts_per_minute() {
        let limiter = MonitorStartLimiter::default();
        for _ in 0..30 {
            assert!(limiter.allow("user"));
        }
        assert!(!limiter.allow("user"));
        assert!(limiter.allow("other"));
    }

    #[test]
    fn default_public_map_uses_openstreetmap() {
        let tiles = PublicMapTiles::openstreetmap();
        assert_eq!(
            tiles.url_template,
            "https://tile.openstreetmap.de/{z}/{x}/{y}.png"
        );
        assert_eq!(
            tiles.fallback_url_templates,
            vec![
                "https://tile.openstreetmap.org/{z}/{x}/{y}.png",
                "https://basemaps.cartocdn.com/rastertiles/voyager/{z}/{x}/{y}.png",
                "https://a.tile.openstreetmap.fr/osmfr/{z}/{x}/{y}.png",
            ]
        );
        assert_eq!(tiles.attribution, "© OpenStreetMap contributors");
        assert_eq!(
            tiles.coordinate_system,
            super::PublicMapCoordinateSystem::Wgs84
        );
        assert!(tiles.min_zoom <= tiles.max_zoom);
    }

    #[test]
    fn amap_map_uses_satellite_tiles_with_a_transparent_label_overlay() {
        let tiles = PublicMapTiles::amap();
        assert!(tiles.url_template.contains("webst01.is.autonavi.com"));
        assert!(tiles.url_template.contains("style=6"));
        assert_eq!(
            tiles.label_url_template.as_deref(),
            Some("https://webst01.is.autonavi.com/appmaptile?style=8&x={x}&y={y}&z={z}")
        );
        assert_eq!(
            tiles.coordinate_system,
            super::PublicMapCoordinateSystem::Gcj02
        );
    }

    #[test]
    fn tile_origin_is_limited_to_the_configured_https_host() {
        let tiles = PublicMapTiles {
            url_template: "https://tiles.example.test/{z}/{x}/{y}.png".to_owned(),
            fallback_url_templates: vec![],
            label_url_template: None,
            attribution: "Example".to_owned(),
            min_zoom: 0,
            max_zoom: 18,
            coordinate_system: super::PublicMapCoordinateSystem::Wgs84,
        };
        assert_eq!(
            tile_origin(&tiles).as_deref(),
            Some("https://tiles.example.test")
        );
    }

    #[test]
    fn monitor_routes_reject_empty_mountpoint_segments() {
        assert_eq!(
            monitor_mountpoint("/api/v1/monitors/C63/ticket", "/ticket"),
            Some("C63")
        );
        assert_eq!(
            monitor_mountpoint("/api/v1/monitors/ticket", "/ticket"),
            None
        );
        assert_eq!(monitor_mountpoint("/api/v1/monitors//ws", "/ws"), None);
    }
}
