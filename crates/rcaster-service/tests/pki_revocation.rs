use std::time::{SystemTime, UNIX_EPOCH};

use etcd_client::{Client, ConnectOptions};
use rcaster_service::{
    pki::{generate_issuing_ca, generate_root_ca},
    pki_revocation::{
        list_revocations, load_crl, publish_crl, publish_crl_bundle, revoke_node, sync_crl_files,
    },
};

#[tokio::test]
async fn revocation_is_stored_and_published_in_a_signed_crl() {
    let cluster = format!(
        "revocation-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    );
    let root = generate_root_ca(&cluster).expect("root");
    let issuing = generate_issuing_ca(&root, &cluster, 1).expect("issuing");
    let mut client = connect().await;
    let record = revoke_node(
        &mut client,
        &cluster,
        "edge-01",
        "01:02:03:04",
        "key_compromise",
        100,
    )
    .await
    .expect("revoke");
    assert_eq!(record.serial_number, "01020304");
    assert_eq!(
        list_revocations(&mut client, &cluster)
            .await
            .expect("list")
            .len(),
        1
    );
    let crl = publish_crl(&mut client, &cluster, &issuing, 200, 86_600)
        .await
        .expect("publish CRL");
    assert!(crl.starts_with("-----BEGIN X509 CRL-----"));
    assert_eq!(
        load_crl(&mut client, &cluster)
            .await
            .expect("load CRL")
            .as_deref(),
        Some(crl.as_str())
    );
    let path = std::env::temp_dir().join(format!(
        "rcaster-crl-{}-{}.pem",
        std::process::id(),
        cluster
    ));
    sync_crl_files(&crl, std::slice::from_ref(&path)).expect("sync CRL");
    assert_eq!(std::fs::read_to_string(&path).expect("read CRL"), crl);
    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn overlap_bundle_contains_one_crl_per_issuing_ca() {
    let cluster = format!(
        "revocation-bundle-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    );
    let root = generate_root_ca(&cluster).expect("root");
    let first = generate_issuing_ca(&root, &cluster, 1).expect("first issuing");
    let second = generate_issuing_ca(&root, &cluster, 2).expect("second issuing");
    let mut client = connect().await;
    let crl = publish_crl_bundle(&mut client, &cluster, &[first, second], 200, 86_600)
        .await
        .expect("publish CRL bundle");
    assert_eq!(crl.matches("-----BEGIN X509 CRL-----").count(), 2);
}

async fn connect() -> Client {
    let endpoint = std::env::var("RCASTER_ETCD_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:2379".to_owned());
    Client::connect([endpoint], Some(ConnectOptions::new()))
        .await
        .expect("etcd")
}
