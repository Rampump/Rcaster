use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use rcaster_service::pki_material::CertificateMaterialManager;

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

struct TempDirectory {
    path: PathBuf,
}

impl TempDirectory {
    fn new() -> Self {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "rcaster-pki-material-{}-{unique}-{}",
            std::process::id(),
            NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).expect("temp directory");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[test]
fn stages_activates_and_rolls_back_complete_certificate_versions() {
    let directory = TempDirectory::new();
    let manager =
        CertificateMaterialManager::new(directory.path().join("node")).expect("material manager");

    let first = manager
        .stage("v1", b"cert-one", b"key-one", b"chain-one")
        .expect("stage first");
    assert_eq!(first.previous, None);
    manager.activate(&first).expect("activate first");
    let current = manager.current().expect("first current");
    assert_eq!(current.id, "v1");
    assert_eq!(
        fs::read(current.directory.join("node.crt")).expect("first cert"),
        b"cert-one"
    );

    let second = manager
        .stage("v2", b"cert-two", b"key-two", b"chain-two")
        .expect("stage second");
    assert_eq!(
        second.previous.as_ref().map(|value| value.id.as_str()),
        Some("v1")
    );
    manager.activate(&second).expect("activate second");
    let current = manager.current().expect("second current");
    assert_eq!(current.id, "v2");
    assert_eq!(
        fs::read(current.directory.join("node.key")).expect("second key"),
        b"key-two"
    );

    manager.rollback(&second).expect("rollback second");
    let current = manager.current().expect("rolled back current");
    assert_eq!(current.id, "v1");
}

#[test]
fn rejects_unsafe_version_ids() {
    let directory = TempDirectory::new();
    let manager =
        CertificateMaterialManager::new(directory.path().join("node")).expect("material manager");

    for id in ["", "../escape", "a/b", "a\\b"] {
        assert!(
            manager.stage(id, b"cert", b"key", b"chain").is_err(),
            "{id}"
        );
    }
}

#[cfg(unix)]
#[test]
fn current_is_a_symlink_on_unix() {
    use std::{fs::symlink_metadata, os::unix::fs::PermissionsExt};

    let directory = TempDirectory::new();
    let root = directory.path().join("node");
    let manager = CertificateMaterialManager::new(&root).expect("material manager");
    let staged = manager
        .stage("v1", b"cert", b"key", b"chain")
        .expect("stage");
    manager.activate(&staged).expect("activate");

    let current = root.join("CURRENT");
    assert!(
        symlink_metadata(&current)
            .expect("current metadata")
            .file_type()
            .is_symlink()
    );
    assert_eq!(
        fs::metadata(root.join("CURRENT").join("node.key"))
            .expect("current key")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
}

#[cfg(unix)]
#[test]
fn stable_current_path_follows_version_switches() {
    let directory = TempDirectory::new();
    let root = directory.path().join("node");
    let manager = CertificateMaterialManager::new(&root).expect("material manager");
    let first = manager
        .stage("v1", b"cert-one", b"key-one", b"chain-one")
        .expect("stage first");
    manager.activate(&first).expect("activate first");

    let stable = manager.current_stable_dir().expect("stable current");
    assert_eq!(
        fs::read(stable.join("node.crt")).expect("first cert"),
        b"cert-one"
    );

    let second = manager
        .stage("v2", b"cert-two", b"key-two", b"chain-two")
        .expect("stage second");
    manager.activate(&second).expect("activate second");
    assert_eq!(
        fs::read(stable.join("node.crt")).expect("second cert"),
        b"cert-two"
    );
}

#[cfg(windows)]
#[test]
fn current_uses_a_pointer_file_on_windows() {
    let directory = TempDirectory::new();
    let root = directory.path().join("node");
    let manager = CertificateMaterialManager::new(&root).expect("material manager");
    let staged = manager
        .stage("v1", b"cert", b"key", b"chain")
        .expect("stage");
    manager.activate(&staged).expect("activate");

    assert_eq!(
        fs::read_to_string(root.join("CURRENT")).expect("current pointer"),
        "v1\n"
    );
}
