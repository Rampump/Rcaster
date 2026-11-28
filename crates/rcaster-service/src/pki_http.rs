use std::{future::Future, io, net::SocketAddr, path::PathBuf, time::Duration};

use etcd_client::Client;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};
use tokio_rustls::TlsAcceptor;

use crate::{
    pki::{CaMaterial, NodeRequestSpec, NodeRole, PkiError, issue_node_certificate},
    pki_bootstrap::{BootstrapTokenError, BootstrapTokenStore},
    pki_enrollment::{
        EnrollmentError, EnrollmentState, JoinRequestInput, JoinRequestRecord, load_request,
        replace_request, store_pending_request,
    },
    tls_reload::ReloadableTlsConfig,
};

const MAX_REQUEST_BYTES: usize = 128 * 1024;

#[derive(Clone)]
pub struct EnrollmentHttpState {
    pub client: Client,
    pub cluster_id: String,
    pub pending_ttl: Duration,
    pub service_token_file: PathBuf,
}

#[derive(Clone)]
pub struct PkiAdminState {
    pub client: Client,
    pub cluster_id: String,
    pub public_tls_certificate: Option<PathBuf>,
    pub public_tls_private_key: Option<PathBuf>,
}

#[derive(Clone)]
pub struct BootstrapEnrollmentState {
    pub cluster_id: String,
    pub issuing: CaMaterial,
    pub service_token_file: PathBuf,
    pub tokens: BootstrapTokenStore,
}

#[derive(Deserialize)]
struct SubmitEnrollment {
    cluster_id: String,
    caster_id: String,
    role: NodeRole,
    hostnames: Vec<String>,
    ips: Vec<std::net::IpAddr>,
    csr_pem: String,
    version: String,
    activation_secret: String,
    #[serde(default)]
    bootstrap_token: Option<String>,
}

pub async fn serve_bootstrap_enrollment_tls<F>(
    listener: TcpListener,
    tls: ReloadableTlsConfig,
    state: BootstrapEnrollmentState,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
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
        let acceptor = TlsAcceptor::from(tls.current());
        let state = state.clone();
        tokio::spawn(async move {
            let (stream, peer) = accepted;
            let Ok(Ok(mut stream)) = timeout(Duration::from_secs(5), acceptor.accept(stream)).await
            else {
                return;
            };
            let Ok(Ok(response)) = timeout(
                Duration::from_secs(10),
                handle_bootstrap(&mut stream, &state, peer),
            )
            .await
            else {
                return;
            };
            let _ = stream.write_all(&response).await;
        });
    }
}

pub async fn serve_enrollment_tls<F>(
    listener: TcpListener,
    tls: ReloadableTlsConfig,
    state: EnrollmentHttpState,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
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
        let acceptor = TlsAcceptor::from(tls.current());
        let state = state.clone();
        tokio::spawn(async move {
            let (stream, peer) = accepted;
            let Ok(Ok(mut stream)) = timeout(Duration::from_secs(5), acceptor.accept(stream)).await
            else {
                return;
            };
            let Ok(Ok(response)) =
                timeout(Duration::from_secs(10), handle(&mut stream, &state, peer)).await
            else {
                return;
            };
            let _ = stream.write_all(&response).await;
        });
    }
}

async fn handle<S>(
    stream: &mut S,
    state: &EnrollmentHttpState,
    peer: SocketAddr,
) -> io::Result<Vec<u8>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let request = match read_request(stream).await {
        Ok(request) => request,
        Err(status) => return Ok(response(status, json!({"code":"BAD_REQUEST"}))),
    };
    let text = String::from_utf8_lossy(&request);
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let mut lines = head.lines();
    let Some(line) = lines.next() else {
        return Ok(response(400, json!({"code":"BAD_REQUEST"})));
    };
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let path = parts.next().unwrap_or_default();
    let headers = lines.collect::<Vec<_>>();
    if method == "POST" && path == "/cluster/v1/enrollment/requests" {
        let Ok(payload) = serde_json::from_str::<SubmitEnrollment>(body) else {
            return Ok(response(400, json!({"code":"BAD_REQUEST"})));
        };
        if payload.cluster_id != state.cluster_id {
            return Ok(response(403, json!({"code":"WRONG_CLUSTER"})));
        }
        let input = JoinRequestInput {
            cluster_id: payload.cluster_id,
            caster_id: payload.caster_id,
            role: payload.role,
            hostnames: payload.hostnames,
            ips: payload.ips,
            csr_pem: payload.csr_pem,
            version: payload.version,
        };
        let (record, request_id) = match JoinRequestRecord::pending(
            input,
            &payload.activation_secret,
            Some(peer.ip().to_string()),
            state.pending_ttl,
            unix_timestamp_s(),
        ) {
            Ok(record) => record,
            Err(error) => return Ok(error_response(error)),
        };
        let mut client = state.client.clone();
        if let Err(error) = store_pending_request(&mut client, &record).await {
            return Ok(error_response(error));
        }
        return Ok(response(
            202,
            json!({
                "request_id": request_id,
                "state": record.state,
                "expires_at": record.expires_at_unix_s,
                "public_key_fingerprint": record.public_key_fingerprint,
            }),
        ));
    }
    if let Some(request_id) = path
        .strip_prefix("/cluster/v1/enrollment/requests/")
        .and_then(|value| value.strip_suffix("/activate"))
        && method == "POST"
    {
        return activate_request(state, request_id, &headers).await;
    }
    if let Some(request_id) = path.strip_prefix("/cluster/v1/enrollment/requests/")
        && method == "GET"
    {
        return poll_request(state, request_id, &headers).await;
    }
    Ok(response(404, json!({"code":"NOT_FOUND"})))
}

async fn handle_bootstrap<S>(
    stream: &mut S,
    state: &BootstrapEnrollmentState,
    peer: SocketAddr,
) -> io::Result<Vec<u8>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let request = match read_request(stream).await {
        Ok(request) => request,
        Err(status) => return Ok(response(status, json!({"code":"BAD_REQUEST"}))),
    };
    let text = String::from_utf8_lossy(&request);
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let Some(line) = head.lines().next() else {
        return Ok(response(400, json!({"code":"BAD_REQUEST"})));
    };
    let mut parts = line.split_whitespace();
    if parts.next() != Some("POST") || parts.next() != Some("/cluster/v1/enrollment/requests") {
        return Ok(response(404, json!({"code":"NOT_FOUND"})));
    }
    let Ok(payload) = serde_json::from_str::<SubmitEnrollment>(body) else {
        return Ok(response(400, json!({"code":"BAD_REQUEST"})));
    };
    if payload.cluster_id != state.cluster_id {
        return Ok(response(403, json!({"code":"WRONG_CLUSTER"})));
    }
    let Some(token) = payload.bootstrap_token.as_deref() else {
        return Ok(response(403, json!({"code":"BOOTSTRAP_TOKEN_REQUIRED"})));
    };
    if let Err(error) = state.tokens.consume(
        &state.cluster_id,
        &payload.caster_id,
        token,
        unix_timestamp_s(),
    ) {
        return Ok(bootstrap_error(error));
    }
    let spec = NodeRequestSpec {
        cluster_id: payload.cluster_id,
        caster_id: payload.caster_id,
        role: payload.role,
        hostnames: payload.hostnames,
        ips: payload.ips,
    };
    let certificate = match issue_node_certificate(&payload.csr_pem, &state.issuing, &spec) {
        Ok(certificate) => certificate,
        Err(error) => return Ok(error_response(EnrollmentError::Pki(error))),
    };
    let service_token = match std::fs::read_to_string(&state.service_token_file) {
        Ok(token) => token.trim().to_owned(),
        Err(error) => {
            return Ok(response(
                503,
                json!({"code":"SERVICE_TOKEN_UNAVAILABLE","message":error.to_string()}),
            ));
        }
    };
    Ok(response(
        201,
        json!({
            "state": "active",
            "cluster_id": spec.cluster_id,
            "caster_id": spec.caster_id,
            "source_ip": peer.ip().to_string(),
            "certificate_pem": certificate.certificate_pem,
            "chain_pem": certificate.chain_pem,
            "certificate_fingerprint": certificate.certificate_fingerprint,
            "serial_number": certificate.serial_number,
            "service_token": service_token,
        }),
    ))
}

async fn poll_request(
    state: &EnrollmentHttpState,
    request_id: &str,
    headers: &[&str],
) -> io::Result<Vec<u8>> {
    let Some(secret) = header(headers, "x-rcaster-activation") else {
        return Ok(response(403, json!({"code":"ACTIVATION_REQUIRED"})));
    };
    let mut client = state.client.clone();
    let stored = match load_request(&mut client, &state.cluster_id, request_id).await {
        Ok(Some(stored)) => stored,
        Ok(None) => return Ok(response(404, json!({"code":"NOT_FOUND"}))),
        Err(error) => return Ok(error_response(error)),
    };
    if let Err(error) = stored.record.verify_activation(secret) {
        return Ok(error_response(error));
    }
    let mut payload = json!({
        "request_id": stored.record.request_id,
        "state": stored.record.state,
        "expires_at": stored.record.expires_at_unix_s,
        "certificate_fingerprint": stored.record.certificate_fingerprint,
        "serial_number": stored.record.serial_number,
    });
    if matches!(
        stored.record.state,
        EnrollmentState::Issued | EnrollmentState::Active
    ) {
        payload["certificate_pem"] = json!(stored.record.certificate_pem);
        payload["chain_pem"] = json!(stored.record.chain_pem);
        payload["service_token"] = json!(
            std::fs::read_to_string(&state.service_token_file)
                .map_err(|error| std::io::Error::other(error.to_string()))?
                .trim()
        );
    }
    Ok(response(200, payload))
}

async fn activate_request(
    state: &EnrollmentHttpState,
    request_id: &str,
    headers: &[&str],
) -> io::Result<Vec<u8>> {
    let Some(secret) = header(headers, "x-rcaster-activation") else {
        return Ok(response(403, json!({"code":"ACTIVATION_REQUIRED"})));
    };
    let mut client = state.client.clone();
    let mut stored = match load_request(&mut client, &state.cluster_id, request_id).await {
        Ok(Some(stored)) => stored,
        Ok(None) => return Ok(response(404, json!({"code":"NOT_FOUND"}))),
        Err(error) => return Ok(error_response(error)),
    };
    if let Err(error) = stored.record.verify_activation(secret) {
        return Ok(error_response(error));
    }
    if let Err(error) = stored.record.activate(unix_timestamp_s()) {
        return Ok(error_response(error));
    }
    if replace_request(&mut client, &stored).await.is_err() {
        return Ok(response(409, json!({"code":"REQUEST_CHANGED"})));
    }
    Ok(response(
        200,
        json!({"request_id": request_id, "state": EnrollmentState::Active}),
    ))
}

fn error_response(error: EnrollmentError) -> Vec<u8> {
    let (status, code) = match error {
        EnrollmentError::ActivationMismatch => (403, "ACTIVATION_INVALID"),
        EnrollmentError::Expired => (409, "REQUEST_EXPIRED"),
        EnrollmentError::InvalidTransition { .. } => (409, "INVALID_STATE"),
        EnrollmentError::Pki(PkiError::InvalidInput(_)) => (400, "CSR_INVALID"),
        EnrollmentError::Pki(_) => (400, "PKI_ERROR"),
        EnrollmentError::InvalidInput(_) => (400, "BAD_REQUEST"),
        EnrollmentError::Store(_) => (503, "STORE_UNAVAILABLE"),
    };
    response(status, json!({"code": code, "message": error.to_string()}))
}

fn bootstrap_error(error: BootstrapTokenError) -> Vec<u8> {
    let (status, code) = match error {
        BootstrapTokenError::InvalidToken => (403, "BOOTSTRAP_TOKEN_INVALID"),
        BootstrapTokenError::Used => (409, "BOOTSTRAP_TOKEN_USED"),
        BootstrapTokenError::Expired => (409, "BOOTSTRAP_TOKEN_EXPIRED"),
        BootstrapTokenError::Invalid(_) => (400, "BOOTSTRAP_TOKEN_INVALID"),
        BootstrapTokenError::Io(_) | BootstrapTokenError::Json(_) => {
            (503, "BOOTSTRAP_STORE_UNAVAILABLE")
        }
    };
    response(status, json!({"code": code, "message": error.to_string()}))
}

fn response(status: u16, body: Value) -> Vec<u8> {
    let reason = match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        413 => "Payload Too Large",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let body = body.to_string();
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nStrict-Transport-Security: max-age=31536000\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

async fn read_request<S>(stream: &mut S) -> Result<Vec<u8>, u16>
where
    S: AsyncRead + Unpin,
{
    let mut request = Vec::new();
    let mut chunk = [0_u8; 4096];
    loop {
        let read = stream.read(&mut chunk).await.map_err(|_| 400_u16)?;
        if read == 0 {
            return Err(400);
        }
        request.extend_from_slice(&chunk[..read]);
        if request.len() > MAX_REQUEST_BYTES {
            return Err(413);
        }
        if let Some(head_end) = find_bytes(&request, b"\r\n\r\n") {
            let head = std::str::from_utf8(&request[..head_end]).map_err(|_| 400_u16)?;
            let length = head
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or_default();
            if length > MAX_REQUEST_BYTES {
                return Err(413);
            }
            let total = head_end + 4 + length;
            if total > MAX_REQUEST_BYTES {
                return Err(413);
            }
            if request.len() >= total {
                request.truncate(total);
                return Ok(request);
            }
        }
    }
}

fn header<'a>(headers: &'a [&'a str], name: &str) -> Option<&'a str> {
    headers.iter().find_map(|line| {
        let (header, value) = line.split_once(':')?;
        header
            .trim()
            .eq_ignore_ascii_case(name)
            .then(|| value.trim())
    })
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn unix_timestamp_s() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .min(i64::MAX as u64) as i64
}

#[cfg(test)]
mod tests {
    use std::{
        net::SocketAddr,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };

    use crate::pki::{
        NodeRequestSpec, NodeRole, generate_issuing_ca, generate_node_request, generate_root_ca,
    };
    use crate::pki_bootstrap::BootstrapTokenStore;
    use etcd_client::{Client, ConnectOptions};
    use serde_json::{Value, json};
    use tokio::io::AsyncWriteExt;

    use super::{BootstrapEnrollmentState, EnrollmentHttpState, handle, handle_bootstrap};
    use crate::{
        pki_enrollment::{EnrollmentState, load_request, new_activation_secret, replace_request},
        pki_issuer::issue_approved_requests,
    };

    #[tokio::test]
    async fn enrollment_http_submits_polls_and_activates() {
        let cluster = unique("http-enrollment");
        let root = generate_root_ca(&cluster).expect("root");
        let issuing = generate_issuing_ca(&root, &cluster, 1).expect("issuing");
        let spec = NodeRequestSpec {
            cluster_id: cluster.clone(),
            caster_id: "edge-01".to_owned(),
            role: NodeRole::Edge,
            hostnames: vec!["edge-01.example.test".to_owned()],
            ips: Vec::new(),
        };
        let node = generate_node_request(&spec).expect("CSR");
        let secret = new_activation_secret();
        let service_token_file = std::env::temp_dir().join(format!(
            "rcaster-enrollment-service-token-{}-{}",
            std::process::id(),
            unique("token")
        ));
        std::fs::write(&service_token_file, "service-token\n").expect("service token");
        let state = EnrollmentHttpState {
            client: connect().await,
            cluster_id: cluster.clone(),
            pending_ttl: Duration::from_secs(1800),
            service_token_file: service_token_file.clone(),
        };
        let submit = json!({
            "cluster_id": cluster,
            "caster_id": "edge-01",
            "role": "edge",
            "hostnames": ["edge-01.example.test"],
            "ips": [],
            "csr_pem": node.csr_pem,
            "version": "0.1.0",
            "activation_secret": secret,
        })
        .to_string();
        let response = request(
            &state,
            "POST",
            "/cluster/v1/enrollment/requests",
            "",
            &submit,
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 202 Accepted"), "{response}");
        let body: Value = response_body(&response);
        let request_id = body["request_id"].as_str().expect("request id").to_owned();

        let mut client = state.client.clone();
        let stored = load_request(&mut client, &state.cluster_id, &request_id)
            .await
            .expect("load")
            .expect("request");
        let mut approved = stored;
        approved.record.approve("admin", unix()).expect("approve");
        replace_request(&mut client, &approved)
            .await
            .expect("approve store");
        issue_approved_requests(&mut client, &state.cluster_id, &issuing)
            .await
            .expect("issue");

        let poll = request(
            &state,
            "GET",
            &format!("/cluster/v1/enrollment/requests/{request_id}"),
            &format!("X-Rcaster-Activation: {secret}\r\n"),
            "",
        )
        .await;
        assert!(poll.starts_with("HTTP/1.1 200 OK"), "{poll}");
        let poll: Value = response_body(&poll);
        assert_eq!(poll["state"], "issued");
        assert!(poll["certificate_pem"].as_str().is_some());

        let activate = request(
            &state,
            "POST",
            &format!("/cluster/v1/enrollment/requests/{request_id}/activate"),
            &format!("X-Rcaster-Activation: {secret}\r\n"),
            "",
        )
        .await;
        assert!(activate.starts_with("HTTP/1.1 200 OK"), "{activate}");
        let active = load_request(&mut client, &state.cluster_id, &request_id)
            .await
            .expect("load active")
            .expect("active");
        assert_eq!(active.record.state, EnrollmentState::Active);
        let _ = std::fs::remove_file(service_token_file);
    }

    #[tokio::test]
    async fn bootstrap_http_issues_a_core_certificate_once() {
        let cluster = unique("bootstrap-http");
        let root = generate_root_ca(&cluster).expect("root");
        let issuing = generate_issuing_ca(&root, &cluster, 1).expect("issuing");
        let token_store_path = std::env::temp_dir().join(unique("bootstrap-store"));
        let (tokens, plaintext) = BootstrapTokenStore::create(
            &token_store_path,
            &cluster,
            &["core-02".to_owned()],
            unix() + 3600,
        )
        .expect("token store");
        let service_token_file = std::env::temp_dir().join(unique("bootstrap-service-token"));
        std::fs::write(&service_token_file, "service-token\n").expect("service token");
        let spec = NodeRequestSpec {
            cluster_id: cluster.clone(),
            caster_id: "core-02".to_owned(),
            role: NodeRole::Core,
            hostnames: vec!["core-02.example.test".to_owned()],
            ips: Vec::new(),
        };
        let node = generate_node_request(&spec).expect("CSR");
        let state = BootstrapEnrollmentState {
            cluster_id: cluster.clone(),
            issuing,
            service_token_file: service_token_file.clone(),
            tokens: tokens.clone(),
        };
        let body = json!({
            "cluster_id": cluster,
            "caster_id": "core-02",
            "role": "core",
            "hostnames": ["core-02.example.test"],
            "ips": [],
            "csr_pem": node.csr_pem,
            "version": "0.1.0",
            "activation_secret": new_activation_secret(),
            "bootstrap_token": plaintext[0].1,
        })
        .to_string();
        let (mut client, mut server) = tokio::io::duplex(256 * 1024);
        let request = format!(
            "POST /cluster/v1/enrollment/requests HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        client
            .write_all(request.as_bytes())
            .await
            .expect("write request");
        let response = handle_bootstrap(
            &mut server,
            &state,
            "198.51.100.20:12345".parse().expect("peer"),
        )
        .await
        .expect("bootstrap response");
        let response = String::from_utf8(response).expect("UTF-8");
        assert!(response.starts_with("HTTP/1.1 201 Created"), "{response}");
        let body = response_body(&response);
        assert_eq!(body["state"], "active");
        assert_eq!(body["service_token"], "service-token");
        assert!(body["certificate_pem"].as_str().is_some());
        assert!(tokens.all_used());
        let _ = std::fs::remove_file(token_store_path);
        let _ = std::fs::remove_file(service_token_file);
    }

    async fn request(
        state: &EnrollmentHttpState,
        method: &str,
        path: &str,
        headers: &str,
        body: &str,
    ) -> String {
        let (mut client, mut server) = tokio::io::duplex(256 * 1024);
        client
            .write_all(
                format!(
                    "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .expect("write request");
        let response = handle(
            &mut server,
            state,
            "127.0.0.1:12345".parse::<SocketAddr>().expect("peer"),
        )
        .await
        .expect("handle");
        String::from_utf8(response).expect("UTF-8 response")
    }

    fn response_body(response: &str) -> Value {
        let (_, body) = response.split_once("\r\n\r\n").expect("response body");
        serde_json::from_str(body).expect("JSON body")
    }

    async fn connect() -> Client {
        let endpoint = std::env::var("RCASTER_ETCD_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:2379".to_owned());
        Client::connect([endpoint], Some(ConnectOptions::new()))
            .await
            .expect("etcd")
    }

    fn unique(prefix: &str) -> String {
        format!(
            "{prefix}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        )
    }

    fn unix() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs()
            .min(i64::MAX as u64) as i64
    }
}
