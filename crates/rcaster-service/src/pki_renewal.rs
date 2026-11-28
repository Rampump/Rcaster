use std::{future::Future, io, time::Duration};

use rustls::pki_types::CertificateDer;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};
use tokio_rustls::TlsAcceptor;

use crate::{
    pki::{CaMaterial, NodeRequestSpec, issue_node_certificate, node_identity_from_der},
    tls_reload::ReloadableTlsConfig,
};

#[derive(Clone)]
pub struct RenewalState {
    pub cluster_id: String,
    pub issuing: CaMaterial,
    /// 用于登记续期后节点当前在用的 serial（吊销按此取号）。未接入 etcd 时为 None。
    pub client: Option<etcd_client::Client>,
}

pub async fn serve_renewal_tls<F>(
    listener: TcpListener,
    tls: ReloadableTlsConfig,
    state: RenewalState,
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
            let (stream, _) = accepted;
            let Ok(Ok(mut stream)) = timeout(Duration::from_secs(5), acceptor.accept(stream)).await
            else {
                return;
            };
            let Some(peer_certificate) = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certificates| certificates.first())
                .cloned()
            else {
                return;
            };
            let Ok(Ok(response)) = timeout(
                Duration::from_secs(10),
                handle(&mut stream, &state, peer_certificate),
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
    state: &RenewalState,
    peer_certificate: CertificateDer<'static>,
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
    if parts.next() != Some("POST") || parts.next() != Some("/cluster/v1/pki/renew") {
        return Ok(response(404, json!({"code":"NOT_FOUND"})));
    }
    let identity = match node_identity_from_der(peer_certificate.as_ref()) {
        Ok(identity) => identity,
        Err(error) => {
            return Ok(response(
                403,
                json!({"code":"IDENTITY_INVALID","message":error.to_string()}),
            ));
        }
    };
    if identity.cluster_id != state.cluster_id {
        return Ok(response(403, json!({"code":"WRONG_CLUSTER"})));
    }
    let now = unix_timestamp_s();
    if identity.not_after_unix <= now {
        return Ok(response(403, json!({"code":"CERTIFICATE_EXPIRED"})));
    }
    let Ok(body) = serde_json::from_str::<Value>(body) else {
        return Ok(response(400, json!({"code":"BAD_REQUEST"})));
    };
    let Some(csr_pem) = body.get("csr_pem").and_then(Value::as_str) else {
        return Ok(response(400, json!({"code":"BAD_REQUEST"})));
    };
    let caster_id = identity.caster_id.clone();
    let spec = NodeRequestSpec {
        cluster_id: identity.cluster_id,
        caster_id: identity.caster_id,
        role: identity.role,
        hostnames: identity.hostnames,
        ips: identity.ips,
    };
    let certificate = match issue_node_certificate(csr_pem, &state.issuing, &spec) {
        Ok(certificate) => certificate,
        Err(error) => {
            return Ok(response(
                400,
                json!({"code":"CSR_INVALID","message":error.to_string()}),
            ));
        }
    };
    if let Some(client) = state.client.clone() {
        let mut registry = client;
        if let Err(error) = crate::pki_revocation::record_node_certificate(
            &mut registry,
            &state.cluster_id,
            &caster_id,
            &certificate.serial_number,
            &certificate.certificate_fingerprint,
            now,
        )
        .await
        {
            // 登记失败不影响签发，但必须留下痕迹：否则该节点的吊销会退回到旧 serial。
            eprintln!("rcaster: failed to record renewed certificate for {caster_id}: {error}");
        }
    }
    Ok(response(
        200,
        json!({
            "certificate_pem": certificate.certificate_pem,
            "chain_pem": certificate.chain_pem,
            "certificate_fingerprint": certificate.certificate_fingerprint,
            "serial_number": certificate.serial_number,
        }),
    ))
}

fn response(status: u16, body: Value) -> Vec<u8> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        413 => "Payload Too Large",
        _ => "Error",
    };
    let body = body.to_string();
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n{body}",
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
        if request.len() > 128 * 1024 {
            return Err(413);
        }
        if let Some(head_end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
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
            let total = head_end + 4 + length;
            if total > 128 * 1024 {
                return Err(413);
            }
            if request.len() >= total {
                request.truncate(total);
                return Ok(request);
            }
        }
    }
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
    use rustls::pki_types::{CertificateDer, pem::PemObject};
    use serde_json::Value;
    use tokio::io::AsyncWriteExt;

    use super::{RenewalState, handle};
    use crate::pki::{
        NodeRequestSpec, NodeRole, generate_issuing_ca, generate_node_request, generate_root_ca,
        issue_node_certificate, verify_node_certificate,
    };

    #[tokio::test]
    async fn renews_a_node_certificate_from_its_mtls_identity() {
        let root = generate_root_ca("renewal").expect("root");
        let issuing = generate_issuing_ca(&root, "renewal", 1).expect("issuing");
        let spec = NodeRequestSpec {
            cluster_id: "renewal".to_owned(),
            caster_id: "edge-01".to_owned(),
            role: NodeRole::Edge,
            hostnames: vec!["edge-01.example.test".to_owned()],
            ips: Vec::new(),
        };
        let current_request = generate_node_request(&spec).expect("current CSR");
        let current =
            issue_node_certificate(&current_request.csr_pem, &issuing, &spec).expect("current");
        let peer_certificate = CertificateDer::pem_slice_iter(current.certificate_pem.as_bytes())
            .next()
            .expect("certificate PEM")
            .expect("certificate DER");
        let renewal_request = generate_node_request(&spec).expect("renewal CSR");
        let body = serde_json::json!({"csr_pem": renewal_request.csr_pem}).to_string();
        let (mut client, mut server) = tokio::io::duplex(128 * 1024);
        client
            .write_all(
                format!(
                    "POST /cluster/v1/pki/renew HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .expect("write request");
        let state = RenewalState {
            cluster_id: "renewal".to_owned(),
            issuing,
            client: None,
        };
        let response = handle(&mut server, &state, peer_certificate)
            .await
            .expect("renewal response");
        let response = String::from_utf8(response).expect("UTF-8");
        assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
        let (_, body) = response.split_once("\r\n\r\n").expect("body");
        let body: Value = serde_json::from_str(body).expect("JSON");
        let renewed = crate::pki::NodeCertificate {
            certificate_pem: body["certificate_pem"].as_str().expect("cert").to_owned(),
            chain_pem: body["chain_pem"].as_str().expect("chain").to_owned(),
            certificate_fingerprint: String::new(),
            serial_number: String::new(),
        };
        verify_node_certificate(&renewed, &state.issuing.chain_pem, &spec).expect("renewed cert");
    }
}
