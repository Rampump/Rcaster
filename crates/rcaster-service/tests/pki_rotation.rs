use std::time::{SystemTime, UNIX_EPOCH};

use etcd_client::{Client, ConnectOptions};
use rcaster_service::pki_rotation::{
    RotationPhase, begin_rotation, load_rotation_state, transition_rotation,
};

#[tokio::test]
async fn rotation_state_enforces_offline_ordered_phases() {
    let cluster = format!(
        "rotation-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    );
    let mut client = connect().await;
    let state = begin_rotation(&mut client, &cluster, 2, 1, "admin", 100)
        .await
        .expect("begin rotation");
    assert_eq!(state.phase, RotationPhase::Prepared);
    assert!(
        transition_rotation(
            &mut client,
            &cluster,
            RotationPhase::Issuing,
            "admin",
            "skip",
            101,
        )
        .await
        .is_err()
    );
    for (index, phase) in [
        RotationPhase::Signed,
        RotationPhase::Distributed,
        RotationPhase::TrustPublished,
        RotationPhase::Issuing,
        RotationPhase::Draining,
        RotationPhase::Idle,
    ]
    .into_iter()
    .enumerate()
    {
        let state = transition_rotation(
            &mut client,
            &cluster,
            phase,
            "admin",
            "test transition",
            101 + index as i64,
        )
        .await
        .expect("transition");
        assert_eq!(state.phase, phase);
    }
    assert_eq!(
        load_rotation_state(&mut client, &cluster)
            .await
            .expect("load")
            .expect("state")
            .phase,
        RotationPhase::Idle
    );
}

async fn connect() -> Client {
    let endpoint = std::env::var("RCASTER_ETCD_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:2379".to_owned());
    Client::connect([endpoint], Some(ConnectOptions::new()))
        .await
        .expect("etcd")
}
