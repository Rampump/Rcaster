use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use rcaster_app::config::{ConfigError, PkiRole, StandaloneConfig};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

struct TempDirectory {
    path: PathBuf,
}

impl TempDirectory {
    fn new() -> Self {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "rcaster-pki-config-{}-{suffix}-{}",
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

fn write_config(directory: &TempDirectory, config: &str) -> PathBuf {
    let path = directory.path().join("caster.json");
    fs::write(&path, config).expect("write config");
    path
}

fn edge_config() -> &'static str {
    r#"{
        "bind": "127.0.0.1:2101",
        "account_db": "accounts.redb",
        "client_auth_require_tls": false,
        "source_auth_require_tls": false,
        "pki": {
            "role": "edge",
            "cluster_id": "prod",
            "caster_id": "edge-01",
            "identity_dir": "/var/lib/rcaster/pki/node",
            "trust_bundle": "/var/lib/rcaster/pki/trust/trust-bundle.pem",
            "root_pin_file": "/etc/rcaster/pki/pin-root.txt",
            "hostnames": ["edge-01.example.test"],
            "ips": ["192.0.2.10"],
            "issuer": {"enabled": false},
            "enrollment": {
                "urls": ["https://core-01.example.test:7443"],
                "require_approval": true,
                "pending_ttl_s": 1800
            },
            "renew": {"lead_days": 30, "jitter_s": 3600}
        }
    }"#
}

#[test]
fn loads_top_level_pki_configuration() {
    let directory = TempDirectory::new();
    let path = write_config(&directory, edge_config());

    let config = StandaloneConfig::load(&path).expect("load pki config");
    let pki = config.pki.expect("pki config");

    assert_eq!(pki.role, PkiRole::Edge);
    assert_eq!(pki.cluster_id, "prod");
    assert_eq!(pki.caster_id, "edge-01");
    assert_eq!(pki.identity_dir, PathBuf::from("/var/lib/rcaster/pki/node"));
    assert_eq!(
        pki.trust_bundle,
        PathBuf::from("/var/lib/rcaster/pki/trust/trust-bundle.pem")
    );
    assert_eq!(
        pki.enrollment.urls,
        vec!["https://core-01.example.test:7443"]
    );
    assert_eq!(pki.renew.lead_days, 30);
    assert_eq!(pki.renew.jitter_s, 3600);
}

#[test]
fn rejects_edge_issuer_enablement() {
    let directory = TempDirectory::new();
    let config = edge_config().replace(
        r#""issuer": {"enabled": false}"#,
        r#""issuer": {"enabled": true}"#,
    );
    let path = write_config(&directory, &config);

    assert!(matches!(
        StandaloneConfig::load(&path),
        Err(ConfigError::InvalidPki)
    ));
}

#[test]
fn rejects_nested_cluster_pki_configuration() {
    let directory = TempDirectory::new();
    let path = write_config(
        &directory,
        r#"{
            "bind": "127.0.0.1:2101",
            "account_db": "accounts.redb",
            "client_auth_require_tls": false,
            "source_auth_require_tls": false,
            "cluster": {
                "etcd_endpoints": ["http://127.0.0.1:2379"],
                "cluster_id": "prod",
                "caster_id": "edge-01",
                "runtime_epoch": "boot-1",
                "relay_endpoint": "127.0.0.1:12102",
                "pki": {"role": "edge"}
            }
        }"#,
    );

    assert!(StandaloneConfig::load(&path).is_err());
}

#[test]
fn rejects_pki_identity_path_under_etc() {
    let directory = TempDirectory::new();
    let config = edge_config().replace("/var/lib/rcaster/pki/node", "/etc/rcaster/pki/node");
    let path = write_config(&directory, &config);

    assert!(matches!(
        StandaloneConfig::load(&path),
        Err(ConfigError::InsecurePkiStatePath)
    ));
}

#[test]
fn rejects_legacy_cluster_identity_mismatch() {
    let directory = TempDirectory::new();
    let path = write_config(
        &directory,
        r#"{
            "bind": "127.0.0.1:2101",
            "account_db": "accounts.redb",
            "client_auth_require_tls": false,
            "source_auth_require_tls": false,
            "cluster": {
                "etcd_endpoints": ["http://127.0.0.1:2379"],
                "cluster_id": "old-cluster",
                "caster_id": "edge-01",
                "runtime_epoch": "boot-1",
                "relay_endpoint": "127.0.0.1:12102"
            },
            "pki": {
                "role": "edge",
                "cluster_id": "prod",
                "caster_id": "edge-01",
                "identity_dir": "/var/lib/rcaster/pki/node",
                "trust_bundle": "/var/lib/rcaster/pki/trust/trust-bundle.pem",
                "root_pin_file": "/etc/rcaster/pki/pin-root.txt",
                "hostnames": ["edge-01.example.test"],
                "ips": ["192.0.2.10"],
                "issuer": {"enabled": false},
                "enrollment": {
                    "urls": ["https://core-01.example.test:7443"]
                }
            }
        }"#,
    );

    assert!(matches!(
        StandaloneConfig::load(&path),
        Err(ConfigError::PkiIdentityMismatch)
    ));
}
