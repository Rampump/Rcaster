use std::{
    net::IpAddr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use etcd_client::{Client, ConnectOptions};
use rcaster_service::pki::{
    NodeRequestSpec, NodeRole, generate_issuing_ca, generate_node_request, generate_root_ca,
};
use rcaster_service::pki_enrollment::{
    EnrollmentError, EnrollmentState, JoinRequestInput, JoinRequestRecord, list_requests,
    load_request, new_activation_secret, replace_request, store_pending_request,
};
use rcaster_service::pki_issuer::issue_approved_requests;

fn request_input() -> JoinRequestInput {
    let spec = NodeRequestSpec {
        cluster_id: "prod".to_owned(),
        caster_id: "edge-01".to_owned(),
        role: NodeRole::Edge,
        hostnames: vec!["edge-01.example.test".to_owned()],
        ips: vec!["192.0.2.10".parse::<IpAddr>().expect("IP")],
    };
    let request = generate_node_request(&spec).expect("CSR");
    JoinRequestInput {
        cluster_id: "prod".to_owned(),
        caster_id: "edge-01".to_owned(),
        role: NodeRole::Edge,
        hostnames: spec.hostnames,
        ips: spec.ips,
        csr_pem: request.csr_pem,
        version: "0.1.0".to_owned(),
    }
}

#[test]
fn pending_request_stores_only_a_secret_hash() {
    let secret = new_activation_secret();
    let (record, request_id) = JoinRequestRecord::pending(
        request_input(),
        &secret,
        Some("198.51.100.10".to_owned()),
        Duration::from_secs(1800),
        100,
    )
    .expect("pending request");

    assert_eq!(record.request_id, request_id);
    assert_eq!(record.state, EnrollmentState::Pending);
    assert_ne!(record.activation_hash, secret);
    assert_eq!(record.activation_hash.len(), 64);
    assert!(record.verify_activation(&secret).is_ok());
    assert!(matches!(
        record.verify_activation("wrong-secret"),
        Err(EnrollmentError::ActivationMismatch)
    ));
    let json = serde_json::to_string(&record).expect("serialize");
    assert!(!json.contains(&secret));
    assert!(!json.contains("PRIVATE KEY"));
}

#[test]
fn enforces_approval_issue_and_activation_order() {
    let secret = new_activation_secret();
    let (mut record, _) = JoinRequestRecord::pending(
        request_input(),
        &secret,
        None,
        Duration::from_secs(1800),
        100,
    )
    .expect("pending");

    assert!(matches!(
        record.activate(101),
        Err(EnrollmentError::InvalidTransition {
            from: EnrollmentState::Pending,
            ..
        })
    ));
    record.approve("admin", 101).expect("approve");
    record
        .mark_issued(
            "certificate".to_owned(),
            "chain".to_owned(),
            "fingerprint".to_owned(),
            "01".to_owned(),
        )
        .expect("issue");
    record.activate(102).expect("activate");
    assert_eq!(record.state, EnrollmentState::Active);
}

#[test]
fn expired_requests_cannot_be_approved() {
    let secret = new_activation_secret();
    let (mut record, _) =
        JoinRequestRecord::pending(request_input(), &secret, None, Duration::from_secs(10), 100)
            .expect("pending");

    assert!(matches!(
        record.approve("admin", 110),
        Err(EnrollmentError::Expired)
    ));
    assert!(record.expire_if_needed(110));
    assert_eq!(record.state, EnrollmentState::Expired);
}

#[tokio::test]
async fn stores_lists_and_updates_requests_with_revision_cas() {
    let cluster = format!(
        "enrollment-store-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    );
    let mut input = request_input();
    input.cluster_id = cluster.clone();
    let (record, request_id) = JoinRequestRecord::pending(
        input,
        &new_activation_secret(),
        None,
        Duration::from_secs(1800),
        100,
    )
    .expect("pending");
    let mut client = connect().await;
    store_pending_request(&mut client, &record)
        .await
        .expect("store");

    let stored = load_request(&mut client, &cluster, &request_id)
        .await
        .expect("load")
        .expect("stored request");
    assert_eq!(stored.record.state, EnrollmentState::Pending);
    let mut approved = stored.clone();
    approved.record.approve("admin", 101).expect("approve");
    let approved = replace_request(&mut client, &approved)
        .await
        .expect("replace");
    assert!(matches!(
        replace_request(&mut client, &stored).await,
        Err(EnrollmentError::Store(_)) | Err(EnrollmentError::InvalidInput(_))
    ));
    assert_eq!(approved.record.state, EnrollmentState::Approved);
    let requests = list_requests(&mut client, &cluster).await.expect("list");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].record.request_id, request_id);
}

#[tokio::test]
async fn active_issuer_signs_approved_requests() {
    let cluster = format!(
        "enrollment-issue-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    );
    let root = generate_root_ca(&cluster).expect("root");
    let issuing = generate_issuing_ca(&root, &cluster, 1).expect("issuing");
    let mut input = request_input();
    input.cluster_id = cluster.clone();
    let (record, request_id) = JoinRequestRecord::pending(
        input,
        &new_activation_secret(),
        None,
        Duration::from_secs(1800),
        100,
    )
    .expect("pending");
    let mut client = connect().await;
    store_pending_request(&mut client, &record)
        .await
        .expect("store");
    let stored = load_request(&mut client, &cluster, &request_id)
        .await
        .expect("load")
        .expect("stored");
    let mut approved = stored;
    approved.record.approve("admin", 101).expect("approve");
    replace_request(&mut client, &approved)
        .await
        .expect("approve store");

    assert_eq!(
        issue_approved_requests(&mut client, &cluster, &issuing)
            .await
            .expect("issue"),
        1
    );
    let issued = load_request(&mut client, &cluster, &request_id)
        .await
        .expect("load issued")
        .expect("issued");
    assert_eq!(issued.record.state, EnrollmentState::Issued);
    assert!(issued.record.certificate_pem.is_some());
    assert!(issued.record.serial_number.is_some());
}

async fn connect() -> Client {
    let endpoint = std::env::var("RCASTER_ETCD_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:2379".to_owned());
    Client::connect([endpoint], Some(ConnectOptions::new()))
        .await
        .expect("etcd")
}
