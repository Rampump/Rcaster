use std::net::IpAddr;

use rcaster_service::pki::{
    NodeRequestSpec, NodeRole, RevokedCertificate, generate_crl, generate_issuing_ca,
    generate_node_request, generate_root_ca, issue_node_certificate, renew_node_certificate,
    verify_node_certificate,
};
use x509_parser::prelude::FromDer;

#[test]
fn generates_and_verifies_a_unified_node_identity() {
    let root = generate_root_ca("prod").expect("root CA");
    let issuing = generate_issuing_ca(&root, "prod", 1).expect("issuing CA");
    let request = NodeRequestSpec {
        cluster_id: "prod".to_owned(),
        caster_id: "edge-01".to_owned(),
        role: NodeRole::Edge,
        hostnames: vec!["edge-01.example.test".to_owned()],
        ips: vec!["192.0.2.10".parse::<IpAddr>().expect("IP address")],
    };
    let private = generate_node_request(&request).expect("node request");
    assert!(
        private
            .private_key_pem
            .starts_with("-----BEGIN PRIVATE KEY-----")
    );
    assert!(
        private
            .csr_pem
            .starts_with("-----BEGIN CERTIFICATE REQUEST-----")
    );

    let issued =
        issue_node_certificate(&private.csr_pem, &issuing, &request).expect("issue certificate");
    let identity =
        verify_node_certificate(&issued, &issuing.chain_pem, &request).expect("verify certificate");

    assert_eq!(identity.cluster_id, "prod");
    assert_eq!(identity.caster_id, "edge-01");
    assert_eq!(identity.role, NodeRole::Edge);
    assert!(
        identity
            .hostnames
            .iter()
            .any(|name| name == "edge-01.example.test")
    );
    assert!(
        identity
            .ips
            .iter()
            .any(|ip| *ip == "192.0.2.10".parse::<IpAddr>().expect("IP address"))
    );
    assert_eq!(identity.certificate_fingerprint.len(), 64);
    assert!(issued.chain_pem.contains("BEGIN CERTIFICATE"));
}

#[test]
fn verifies_a_node_chain_that_still_contains_an_old_issuing_ca() {
    let root = generate_root_ca("prod").expect("root CA");
    let issuing = generate_issuing_ca(&root, "prod", 1).expect("issuing CA");
    let stale_issuing = generate_issuing_ca(&root, "prod", 2).expect("stale issuing CA");
    let request = NodeRequestSpec {
        cluster_id: "prod".to_owned(),
        caster_id: "core-01".to_owned(),
        role: NodeRole::Core,
        hostnames: vec!["core-01.example.test".to_owned()],
        ips: Vec::new(),
    };
    let private = generate_node_request(&request).expect("node request");
    let issued =
        issue_node_certificate(&private.csr_pem, &issuing, &request).expect("issue certificate");
    let overlap_chain = format!(
        "{}{}{}{}",
        issued.certificate_pem,
        issuing.certificate_pem,
        stale_issuing.certificate_pem,
        root.certificate_pem
    );

    verify_node_certificate(&issued, &overlap_chain, &request)
        .expect("verify through the matching issuer instead of a positional CA");
}

#[test]
fn rejects_a_chain_with_the_same_issuer_name_but_a_different_key() {
    let root = generate_root_ca("prod").expect("root CA");
    let other_root = generate_root_ca("other").expect("other root CA");
    let issuing = generate_issuing_ca(&root, "prod", 1).expect("issuing CA");
    let wrong_issuing = generate_issuing_ca(&other_root, "prod", 1).expect("wrong issuing CA");
    let request = NodeRequestSpec {
        cluster_id: "prod".to_owned(),
        caster_id: "core-01".to_owned(),
        role: NodeRole::Core,
        hostnames: vec!["core-01.example.test".to_owned()],
        ips: Vec::new(),
    };
    let private = generate_node_request(&request).expect("node request");
    let issued =
        issue_node_certificate(&private.csr_pem, &issuing, &request).expect("issue certificate");

    assert!(verify_node_certificate(&issued, &wrong_issuing.chain_pem, &request).is_err());
}

#[test]
fn rejects_identity_mismatch_and_missing_san() {
    let root = generate_root_ca("prod").expect("root CA");
    let issuing = generate_issuing_ca(&root, "prod", 1).expect("issuing CA");
    let request = NodeRequestSpec {
        cluster_id: "prod".to_owned(),
        caster_id: "core-01".to_owned(),
        role: NodeRole::Core,
        hostnames: vec!["core-01.example.test".to_owned()],
        ips: Vec::new(),
    };
    let private = generate_node_request(&request).expect("node request");
    let issued =
        issue_node_certificate(&private.csr_pem, &issuing, &request).expect("issue certificate");

    let mut mismatch = request.clone();
    mismatch.caster_id = "core-02".to_owned();
    assert!(verify_node_certificate(&issued, &issuing.chain_pem, &mismatch).is_err());

    let mut missing_san = request;
    missing_san
        .hostnames
        .push("missing.example.test".to_owned());
    assert!(verify_node_certificate(&issued, &issuing.chain_pem, &missing_san).is_err());
}

#[test]
fn renews_a_certificate_with_a_new_key_and_generates_a_signed_crl() {
    let root = generate_root_ca("prod").expect("root");
    let issuing = generate_issuing_ca(&root, "prod", 1).expect("issuing");
    let request = NodeRequestSpec {
        cluster_id: "prod".to_owned(),
        caster_id: "core-01".to_owned(),
        role: NodeRole::Core,
        hostnames: vec!["core-01.example.test".to_owned()],
        ips: Vec::new(),
    };
    let first = generate_node_request(&request).expect("first request");
    let first_certificate =
        issue_node_certificate(&first.csr_pem, &issuing, &request).expect("first certificate");
    let renewed = generate_node_request(&request).expect("renew request");
    let renewed_certificate =
        renew_node_certificate(&first_certificate, &renewed.csr_pem, &issuing, &request)
            .expect("renew certificate");
    let identity = verify_node_certificate(&renewed_certificate, &issuing.chain_pem, &request)
        .expect("renewed identity");
    assert_ne!(
        first_certificate.certificate_fingerprint,
        renewed_certificate.certificate_fingerprint
    );

    let serial = parse_serial(&identity.serial_number);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64;
    let crl = generate_crl(
        &issuing,
        &[RevokedCertificate {
            serial_number: serial,
            revoked_at_unix: now,
            reason: "key_compromise".to_owned(),
        }],
        now,
        now + 86_400,
    )
    .expect("CRL");
    assert!(crl.starts_with("-----BEGIN X509 CRL-----"));
    let (_, pem) = x509_parser::pem::parse_x509_pem(crl.as_bytes()).expect("CRL PEM");
    let (_, parsed) =
        x509_parser::revocation_list::CertificateRevocationList::from_der(&pem.contents)
            .expect("parse CRL");
    assert_eq!(parsed.iter_revoked_certificates().count(), 1);
}

fn parse_serial(value: &str) -> Vec<u8> {
    let compact = value.trim().replace(':', "");
    (0..compact.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&compact[index..index + 2], 16).expect("serial byte"))
        .collect()
}
