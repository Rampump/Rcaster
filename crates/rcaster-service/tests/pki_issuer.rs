use std::time::{SystemTime, UNIX_EPOCH};

use etcd_client::{Client, ConnectOptions};
use rcaster_service::pki_issuer::IssuerLease;

#[tokio::test]
async fn only_one_active_issuer_exists_and_failover_acquires_the_lease() {
    let cluster = format!(
        "issuer-test-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    );
    let first =
        IssuerLease::try_acquire(connect().await, &cluster, "core-01", "fingerprint-01", 1, 3)
            .await
            .expect("first election")
            .expect("first issuer");
    assert!(first.is_active().await.expect("first active"));

    assert!(
        IssuerLease::try_acquire(connect().await, &cluster, "core-02", "fingerprint-02", 1, 3,)
            .await
            .expect("second election")
            .is_none()
    );

    first.release().await.expect("release first");
    let second =
        IssuerLease::try_acquire(connect().await, &cluster, "core-02", "fingerprint-02", 1, 3)
            .await
            .expect("failover election")
            .expect("second issuer");
    assert!(second.is_active().await.expect("second active"));
    let active = IssuerLease::read_active(&mut connect().await, &cluster)
        .await
        .expect("read active")
        .expect("active record");
    assert_eq!(active.caster_id, "core-02");
    second.release().await.expect("release second");
}

async fn connect() -> Client {
    let endpoint = std::env::var("RCASTER_ETCD_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:2379".to_owned());
    Client::connect([endpoint], Some(ConnectOptions::new()))
        .await
        .expect("etcd")
}
