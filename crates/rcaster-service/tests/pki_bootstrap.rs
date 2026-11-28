use std::{
    fs,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use rcaster_service::pki_bootstrap::{BootstrapTokenError, BootstrapTokenStore, write_token_file};

#[test]
fn bootstrap_tokens_are_hashed_single_use_and_bound_to_core_identity() {
    let path = temp_path("store");
    let (store, plaintext) = BootstrapTokenStore::create(
        &path,
        "prod",
        &["core-02".to_owned(), "core-03".to_owned()],
        now() + 3600,
    )
    .expect("token store");
    let state = fs::read_to_string(&path).expect("token file");
    for (_, token) in &plaintext {
        assert!(!state.contains(token));
    }

    store
        .consume("prod", "core-02", &plaintext[0].1, now())
        .expect("consume core-02 token");
    assert!(matches!(
        store.consume("prod", "core-02", &plaintext[0].1, now()),
        Err(BootstrapTokenError::Used)
    ));
    assert!(matches!(
        store.consume("prod", "core-03", &plaintext[0].1, now()),
        Err(BootstrapTokenError::InvalidToken)
    ));
    store
        .consume("prod", "core-03", &plaintext[1].1, now())
        .expect("consume core-03 token");
    assert!(store.all_used());
    let _ = fs::remove_file(path);
}

#[test]
fn writes_one_time_token_files() {
    let path = temp_path("token");
    write_token_file(&path, "secret-token").expect("write token");
    assert_eq!(
        fs::read_to_string(&path).expect("read token"),
        "secret-token\n"
    );
    let _ = fs::remove_file(path);
}

fn temp_path(prefix: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "rcaster-bootstrap-{prefix}-{}-{}",
        std::process::id(),
        now()
    ))
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs()
        .min(i64::MAX as u64) as i64
}
