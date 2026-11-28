use rcaster_service::{
    ntrip_tls::{
        NtripTlsError, validate_ntrip_tls_material, validate_ntrip_tls_material_with_roots,
    },
    pki::{
        NodeRequestSpec, NodeRole, generate_issuing_ca, generate_node_request, generate_root_ca,
        issue_node_certificate,
    },
};
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};

#[test]
fn validates_a_trusted_public_style_chain_and_name() {
    let root = generate_root_ca("public-test").expect("root");
    let issuing = generate_issuing_ca(&root, "public-test", 1).expect("issuing");
    let spec = NodeRequestSpec {
        cluster_id: "public-test".to_owned(),
        caster_id: "ntrip-01".to_owned(),
        role: NodeRole::Core,
        hostnames: vec!["ntrip.example.test".to_owned()],
        ips: Vec::new(),
    };
    let request = generate_node_request(&spec).expect("node request");
    let issued = issue_node_certificate(&request.csr_pem, &issuing, &spec).expect("issued");
    let root_der = CertificateDer::pem_slice_iter(root.certificate_pem.as_bytes())
        .next()
        .expect("root PEM")
        .expect("root DER");
    let mut roots = RootCertStore::empty();
    roots.add(root_der).expect("trust root");

    let material = validate_ntrip_tls_material_with_roots(
        &issued.chain_pem,
        &request.private_key_pem,
        &["ntrip.example.test".to_owned()],
        roots,
    )
    .expect("trusted NTRIP TLS material");
    assert_eq!(material.names, vec!["ntrip.example.test"]);
    assert_eq!(material.certificate_fingerprint.len(), 64);
}

#[test]
fn rejects_untrusted_self_signed_material() {
    let root = generate_root_ca("private-test").expect("root");
    let issuing = generate_issuing_ca(&root, "private-test", 1).expect("issuing");
    let spec = NodeRequestSpec {
        cluster_id: "private-test".to_owned(),
        caster_id: "ntrip-01".to_owned(),
        role: NodeRole::Core,
        hostnames: vec!["ntrip.example.test".to_owned()],
        ips: Vec::new(),
    };
    let request = generate_node_request(&spec).expect("node request");
    let issued = issue_node_certificate(&request.csr_pem, &issuing, &spec).expect("issued");
    let error = validate_ntrip_tls_material(
        &issued.chain_pem,
        &request.private_key_pem,
        &["ntrip.example.test".to_owned()],
    )
    .expect_err("private root must not be publicly trusted");
    assert!(matches!(error, NtripTlsError::Untrusted(_)));
}
