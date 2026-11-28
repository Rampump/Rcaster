use std::{
    fs,
    path::{Path, PathBuf},
    process::Stdio,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use rcaster_app::config::StandaloneConfig;
use tokio::process::Command;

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
            "rcaster-pki-cli-{}-{unique}-{}",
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

#[tokio::test]
async fn pki_init_creates_initial_identity_and_status_verifies_it() {
    let directory = TempDirectory::new();
    let root_export = directory.path().join("root");
    let state_dir = directory.path().join("state");
    let pin = directory.path().join("pin-root.txt");
    let bootstrap_tokens = directory.path().join("bootstrap-tokens");
    let config = directory.path().join("caster.json");
    let output = Command::new(env!("CARGO_BIN_EXE_rcaster"))
        .arg("pki")
        .arg("init")
        .arg("--profile")
        .arg("single")
        .arg("--cluster-id")
        .arg("prod")
        .arg("--caster-id")
        .arg("core-01")
        .arg("--hostname")
        .arg("core-01.example.test")
        .arg("--ip")
        .arg("192.0.2.11")
        .arg("--state-dir")
        .arg(&state_dir)
        .arg("--root-export")
        .arg(&root_export)
        .arg("--pin-out")
        .arg(&pin)
        .arg("--config-out")
        .arg(&config)
        .arg("--bootstrap-core")
        .arg("core-02")
        .arg("--bootstrap-token-out")
        .arg(&bootstrap_tokens)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .expect("run pki init");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(root_export.join("root-ca.key").is_file());
    assert!(root_export.join("root-ca.crt").is_file());
    assert!(state_dir.join("issuing-ca/1.key").is_file());
    assert!(state_dir.join("trust/trust-bundle.pem").is_file());
    assert!(state_dir.join("service-token").is_file());
    assert!(bootstrap_tokens.join("core-02.token").is_file());
    assert!(pin.is_file());
    StandaloneConfig::load(&config).expect("generated config");

    let verify = Command::new(env!("CARGO_BIN_EXE_rcaster"))
        .arg("pki")
        .arg("root")
        .arg("verify")
        .arg("--path")
        .arg(&root_export)
        .output()
        .await
        .expect("run root verify");
    assert!(
        verify.status.success(),
        "{}",
        String::from_utf8_lossy(&verify.stderr)
    );
    assert!(String::from_utf8_lossy(&verify.stdout).contains("\"verified\": true"));
    let original_issuing =
        fs::read_to_string(state_dir.join("issuing-ca/1.crt")).expect("original issuing CA");

    let issuing_out = directory.path().join("issuing-2");
    let signed = Command::new(env!("CARGO_BIN_EXE_rcaster"))
        .arg("pki")
        .arg("offline")
        .arg("sign-issuing")
        .arg("--root-key")
        .arg(root_export.join("root-ca.key"))
        .arg("--root-cert")
        .arg(root_export.join("root-ca.crt"))
        .arg("--cluster-id")
        .arg("prod")
        .arg("--generation")
        .arg("2")
        .arg("--out-dir")
        .arg(&issuing_out)
        .output()
        .await
        .expect("run offline signer");
    assert!(
        signed.status.success(),
        "{}",
        String::from_utf8_lossy(&signed.stderr)
    );
    assert!(issuing_out.join("issuing-ca-2.crt").is_file());
    assert!(issuing_out.join("issuing-ca-2.key").is_file());

    let rotation = Command::new(env!("CARGO_BIN_EXE_rcaster"))
        .arg("pki")
        .arg("rotation")
        .arg("install")
        .arg("--config")
        .arg(&config)
        .arg("--generation")
        .arg("2")
        .arg("--certificate")
        .arg(issuing_out.join("issuing-ca-2.crt"))
        .arg("--private-key")
        .arg(issuing_out.join("issuing-ca-2.key"))
        .arg("--activate")
        .output()
        .await
        .expect("install rotation CA");
    assert!(
        rotation.status.success(),
        "{}",
        String::from_utf8_lossy(&rotation.stderr)
    );
    assert!(state_dir.join("issuing-ca/2.crt").is_file());
    assert!(state_dir.join("issuing-ca/2.key").is_file());
    let finalize = Command::new(env!("CARGO_BIN_EXE_rcaster"))
        .arg("pki")
        .arg("rotation")
        .arg("finalize")
        .arg("--config")
        .arg(&config)
        .arg("--generation")
        .arg("2")
        .output()
        .await
        .expect("finalize rotation CA");
    assert!(
        finalize.status.success(),
        "{}",
        String::from_utf8_lossy(&finalize.stderr)
    );
    let final_bundle =
        fs::read_to_string(state_dir.join("trust/trust-bundle.pem")).expect("final trust bundle");
    assert!(!final_bundle.contains(original_issuing.trim()));
    assert!(
        final_bundle.contains(
            fs::read_to_string(state_dir.join("issuing-ca/2.crt"))
                .expect("new issuing CA")
                .trim()
        )
    );

    let rejected = Command::new(env!("CARGO_BIN_EXE_rcaster"))
        .arg("pki")
        .arg("ntrip")
        .arg("import")
        .arg("--certificate")
        .arg(root_export.join("root-ca.crt"))
        .arg("--private-key")
        .arg(root_export.join("root-ca.key"))
        .arg("--expected-name")
        .arg("core-01.example.test")
        .arg("--certificate-out")
        .arg(directory.path().join("ntrip.crt"))
        .arg("--private-key-out")
        .arg(directory.path().join("ntrip.key"))
        .output()
        .await
        .expect("run NTRIP import");
    assert!(!rejected.status.success());
    assert!(
        String::from_utf8_lossy(&rejected.stderr).contains("not publicly trusted")
            || String::from_utf8_lossy(&rejected.stderr).contains("self-signed")
    );

    let status = Command::new(env!("CARGO_BIN_EXE_rcaster"))
        .arg("pki")
        .arg("status")
        .arg("--config")
        .arg(&config)
        .output()
        .await
        .expect("run pki status");
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    let status = String::from_utf8_lossy(&status.stdout);
    assert!(status.contains("\"caster_id\": \"core-01\""), "{status}");
    assert!(status.contains("\"role\": \"core\""), "{status}");
}
