use std::{
    error, fs,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::Duration,
};

use crate::config::{PkiRole, StandaloneConfig};
use rand::RngCore;
use rcaster_service::{
    ntrip_tls::validate_ntrip_tls_material,
    pki::{
        NodeCertificate, NodeRequestSpec, NodeRole, generate_node_request,
        trust_bundle_matches_pin, verify_node_certificate, verify_self_signed_ca,
    },
    pki_material::CertificateMaterialManager,
};
#[cfg(feature = "issuer")]
use rcaster_service::{
    pki::{generate_issuing_ca, generate_root_ca, issue_node_certificate},
    pki_bootstrap::{BootstrapTokenStore, write_token_file},
    pki_http::{BootstrapEnrollmentState, serve_bootstrap_enrollment_tls},
    tls_reload::ReloadableTlsConfig,
};
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use serde_json::json;

type CliResult<T> = Result<T, Box<dyn error::Error + Send + Sync>>;

pub async fn run(args: &[String]) -> CliResult<()> {
    match args.first().map(String::as_str) {
        #[cfg(feature = "issuer")]
        Some("init") => init(&args[1..]),
        Some("enroll") => enroll(&args[1..]),
        Some("renew") => renew(&args[1..]),
        #[cfg(feature = "issuer")]
        Some("bootstrap-server") => bootstrap_server(&args[1..]).await,
        Some("status") => status(&args[1..]),
        Some("ntrip") => ntrip(&args[1..]),
        #[cfg(feature = "issuer")]
        Some("offline") => offline(&args[1..]),
        #[cfg(feature = "issuer")]
        Some("rotation") => rotation(&args[1..]),
        Some("root") => root_command(&args[1..]),
        Some("etcd-flags") => etcd_flags(&args[1..]),
        Some("--help" | "-h" | "help") | None => {
            print_usage();
            Ok(())
        }
        Some(command) => Err(format!("unknown pki command {command}").into()),
    }
}

#[cfg(feature = "issuer")]
fn init(args: &[String]) -> CliResult<()> {
    let profile = optional_value(args, "--profile").unwrap_or_else(|| "single".to_owned());
    if !matches!(profile.as_str(), "single" | "ha3") {
        return Err("--profile must be single or ha3".into());
    }
    let cluster_id = required_value(args, "--cluster-id")?;
    let caster_id = required_value(args, "--caster-id")?;
    let hostnames = repeated_values(args, "--hostname");
    let ips = repeated_values(args, "--ip")
        .into_iter()
        .map(|ip| ip.parse())
        .collect::<Result<Vec<_>, _>>()?;
    let state_dir = optional_value(args, "--state-dir")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/var/lib/rcaster/pki"));
    let root_export = required_value(args, "--root-export").map(PathBuf::from)?;
    let pin_out = optional_value(args, "--pin-out")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/etc/rcaster/pki/pin-root.txt"));
    let config_out = optional_value(args, "--config-out").map(PathBuf::from);
    let public_cert = optional_value(args, "--public-cert").map(PathBuf::from);
    let public_key = optional_value(args, "--public-key").map(PathBuf::from);
    let bootstrap_cores = repeated_values(args, "--bootstrap-core");
    let bootstrap_token_out = optional_value(args, "--bootstrap-token-out")
        .map(PathBuf::from)
        .unwrap_or_else(|| state_dir.join("bootstrap-tokens"));
    if public_cert.is_some() != public_key.is_some() {
        return Err("--public-cert and --public-key must be provided together".into());
    }

    let root = generate_root_ca(&cluster_id)?;
    let issuing = generate_issuing_ca(&root, &cluster_id, 1)?;
    let spec = NodeRequestSpec {
        cluster_id: cluster_id.clone(),
        caster_id: caster_id.clone(),
        role: NodeRole::Core,
        hostnames,
        ips,
    };
    let request = generate_node_request(&spec)?;
    let introduced = issue_node_certificate(&request.csr_pem, &issuing, &spec)?;

    let root_key = root_export.join("root-ca.key");
    let root_certificate = root_export.join("root-ca.crt");
    write_private(&root_key, root.private_key_pem.as_bytes())?;
    write_public(&root_certificate, root.certificate_pem.as_bytes())?;
    write_public(
        &root_export.join("metadata.json"),
        &serde_json::to_vec_pretty(&json!({
            "cluster_id": cluster_id.clone(),
            "profile": profile.clone(),
            "root_ca_fingerprint": root.certificate_fingerprint.clone(),
            "root_ca_certificate": "root-ca.crt",
            "root_ca_private_key": "root-ca.key"
        }))?,
    )?;

    let issuing_dir = state_dir.join("issuing-ca");
    fs::create_dir_all(&issuing_dir)?;
    let issuing_certificate = issuing_dir.join("1.crt");
    let issuing_key = issuing_dir.join("1.key");
    write_public(&issuing_certificate, issuing.certificate_pem.as_bytes())?;
    write_private(&issuing_key, issuing.private_key_pem.as_bytes())?;

    let trust_dir = state_dir.join("trust");
    fs::create_dir_all(&trust_dir)?;
    let trust_bundle = trust_dir.join("trust-bundle.pem");
    write_public(&trust_bundle, issuing.chain_pem.as_bytes())?;
    write_public(
        &pin_out,
        format!("sha256:{}\n", root.certificate_fingerprint).as_bytes(),
    )?;
    let service_token = state_dir.join("service-token");
    let mut service_token_bytes = [0_u8; 32];
    rand::rng().fill_bytes(&mut service_token_bytes);
    write_private(
        &service_token,
        format!("{}\n", hex(&service_token_bytes)).as_bytes(),
    )?;
    write_private(
        &root_export.join("service-token"),
        format!("{}\n", hex(&service_token_bytes)).as_bytes(),
    )?;
    let mut bootstrap_token_store = None;
    if !bootstrap_cores.is_empty() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
            .min(i64::MAX as u64) as i64;
        let store_path = state_dir.join("bootstrap-tokens.json");
        let (_, tokens) = BootstrapTokenStore::create(
            &store_path,
            &cluster_id,
            &bootstrap_cores,
            now.saturating_add(1800),
        )?;
        fs::create_dir_all(&bootstrap_token_out)?;
        for (caster_id, token) in tokens {
            write_token_file(
                &bootstrap_token_out.join(format!("{caster_id}.token")),
                &token,
            )?;
        }
        bootstrap_token_store = Some(store_path);
    }

    let node_root = state_dir.join("node");
    let manager = CertificateMaterialManager::new(&node_root)?;
    let staged = manager.stage(
        "initial",
        introduced.certificate_pem.as_bytes(),
        request.private_key_pem.as_bytes(),
        introduced.chain_pem.as_bytes(),
    )?;
    manager.activate(&staged)?;

    let public_paths =
        if let (Some(source_certificate), Some(source_key)) = (public_cert, public_key) {
            let public_dir = state_dir.join("public");
            fs::create_dir_all(&public_dir)?;
            let certificate = public_dir.join("fullchain.pem");
            let key = public_dir.join("private-key.pem");
            write_public(&certificate, &fs::read(source_certificate)?)?;
            write_private(&key, &fs::read(source_key)?)?;
            Some((certificate, key))
        } else {
            None
        };

    if let Some(path) = config_out {
        let config = configuration_skeleton(&spec, &state_dir, &pin_out, public_paths.as_ref());
        write_public(&path, &serde_json::to_vec_pretty(&config)?)?;
    }

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "cluster_id": cluster_id,
            "caster_id": caster_id,
            "profile": profile,
            "root_ca_fingerprint": root.certificate_fingerprint,
            "issuing_ca_fingerprint": issuing.certificate_fingerprint,
            "node_certificate_fingerprint": introduced.certificate_fingerprint,
            "identity_dir": node_root,
            "trust_bundle": trust_bundle,
            "bootstrap_token_store": bootstrap_token_store,
            "bootstrap_token_directory": (!bootstrap_cores.is_empty()).then_some(bootstrap_token_out),
            "root_private_key_present": false
        }))?
    );
    Ok(())
}

fn status(args: &[String]) -> CliResult<()> {
    let config_path = required_value(args, "--config")?;
    let config = StandaloneConfig::load(&config_path)?;
    let pki = config.pki.ok_or("configuration does not contain pki")?;
    let manager = CertificateMaterialManager::new(&pki.identity_dir)?;
    let current = manager.current()?;
    let certificate_pem = fs::read_to_string(current.directory.join("node.crt"))?;
    let chain_pem = fs::read_to_string(current.directory.join("node-chain.pem"))?;
    let certificate = NodeCertificate {
        certificate_fingerprint: String::new(),
        certificate_pem,
        chain_pem: chain_pem.clone(),
        serial_number: String::new(),
    };
    let expected = NodeRequestSpec {
        cluster_id: pki.cluster_id,
        caster_id: pki.caster_id,
        role: match pki.role {
            PkiRole::Core => NodeRole::Core,
            PkiRole::Edge => NodeRole::Edge,
        },
        hostnames: pki.hostnames,
        ips: pki
            .ips
            .into_iter()
            .map(|ip| ip.parse())
            .collect::<Result<Vec<_>, _>>()?,
    };
    let identity = verify_node_certificate(&certificate, &chain_pem, &expected)?;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "version": current.id,
            "identity": identity,
            "issuer_key_present": pki.issuer.key_file.as_ref().is_some_and(|path| path.is_file()),
            "trust_bundle": pki.trust_bundle,
            "root_pin_file": pki.root_pin_file,
            "service_token_file": pki.service_token_file
        }))?
    );
    Ok(())
}

fn enroll(args: &[String]) -> CliResult<()> {
    let config_path = required_value(args, "--config")?;
    let config = StandaloneConfig::load(&config_path)?;
    enroll_from_config(&config)
}

pub fn enroll_from_config(config: &StandaloneConfig) -> CliResult<()> {
    let pki = config
        .pki
        .clone()
        .ok_or("configuration does not contain pki")?;
    if pki.role != PkiRole::Edge && pki.enrollment.urls.is_empty() {
        return Err("pki.enrollment.urls is required".into());
    }
    let trust_bundle = fs::read_to_string(&pki.trust_bundle)?;
    let pin = fs::read_to_string(&pki.root_pin_file)?;
    if !trust_bundle_matches_pin(&trust_bundle, &pin)? {
        return Err("internal root pin does not match trust bundle".into());
    }
    let mut roots = RootCertStore::empty();
    let certificates = CertificateDer::pem_slice_iter(trust_bundle.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| format!("invalid trust bundle: {error}"))?;
    let (added, ignored) = roots.add_parsable_certificates(certificates);
    if added == 0 || ignored != 0 {
        return Err("trust bundle does not contain a valid root".into());
    }
    let _ = rustls::crypto::ring::default_provider().install_default();
    let agent = ureq::AgentBuilder::new()
        .tls_config(Arc::new(
            ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth(),
        ))
        .build();
    let role = match pki.role {
        PkiRole::Core => NodeRole::Core,
        PkiRole::Edge => NodeRole::Edge,
    };
    let spec = NodeRequestSpec {
        cluster_id: pki.cluster_id.clone(),
        caster_id: pki.caster_id.clone(),
        role,
        hostnames: pki.hostnames.clone(),
        ips: pki
            .ips
            .iter()
            .map(|ip| ip.parse())
            .collect::<Result<Vec<_>, _>>()?,
    };
    let node = generate_node_request(&spec)?;
    let bootstrap_token = pki
        .bootstrap_token_file
        .as_ref()
        .map(fs::read_to_string)
        .transpose()?
        .map(|token| token.trim().to_owned());
    let activation_secret = hex(&{
        let mut bytes = [0_u8; 32];
        rand::rng().fill_bytes(&mut bytes);
        bytes
    });
    let body = serde_json::to_string(&serde_json::json!({
        "cluster_id": pki.cluster_id,
        "caster_id": pki.caster_id,
        "role": role,
        "hostnames": pki.hostnames,
        "ips": pki.ips,
        "csr_pem": node.csr_pem.clone(),
        "version": env!("CARGO_PKG_VERSION"),
        "activation_secret": activation_secret.clone(),
        "bootstrap_token": bootstrap_token,
    }))?;
    let mut submitted = None;
    let mut last_error = None;
    for base in &pki.enrollment.urls {
        match agent
            .post(&format!(
                "{}/cluster/v1/enrollment/requests",
                base.trim_end_matches('/')
            ))
            .set("Content-Type", "application/json")
            .send_string(&body)
        {
            Ok(response) => {
                let value: serde_json::Value = serde_json::from_str(&response.into_string()?)?;
                submitted = Some((base.clone(), value));
                break;
            }
            Err(error) => last_error = Some(error.to_string()),
        }
    }
    let Some((base, submitted)) = submitted else {
        return Err(format!(
            "enrollment request failed: {}",
            last_error.unwrap_or_else(|| "no enrollment URL available".to_owned())
        )
        .into());
    };
    if submitted.get("certificate_pem").is_some() {
        let certificate_pem = submitted
            .get("certificate_pem")
            .and_then(serde_json::Value::as_str)
            .ok_or("bootstrap response is missing certificate_pem")?;
        let chain_pem = submitted
            .get("chain_pem")
            .and_then(serde_json::Value::as_str)
            .ok_or("bootstrap response is missing chain_pem")?;
        let service_token = submitted
            .get("service_token")
            .and_then(serde_json::Value::as_str)
            .ok_or("bootstrap response is missing service_token")?;
        write_private(
            &pki.service_token_file,
            format!("{service_token}\n").as_bytes(),
        )?;
        let manager = CertificateMaterialManager::new(&pki.identity_dir)?;
        let version = format!("bootstrap-{}", random_suffix());
        let staged = manager.stage(
            &version,
            certificate_pem.as_bytes(),
            node.private_key_pem.as_bytes(),
            chain_pem.as_bytes(),
        )?;
        manager.activate(&staged)?;
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "cluster_id": spec.cluster_id,
                "caster_id": spec.caster_id,
                "state": "active",
                "identity_dir": pki.identity_dir,
                "version": version,
                "service_token_file": pki.service_token_file
            }))?
        );
        return Ok(());
    }
    let request_id = submitted
        .get("request_id")
        .and_then(serde_json::Value::as_str)
        .ok_or("enrollment response is missing request_id")?;
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "request_id": request_id,
            "state": submitted.get("state"),
            "public_key_fingerprint": submitted.get("public_key_fingerprint"),
            "message": "waiting for administrator approval"
        }))?
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(300);
    let issued = loop {
        if std::time::Instant::now() >= deadline {
            return Err("enrollment approval timed out".into());
        }
        let url = format!(
            "{}/cluster/v1/enrollment/requests/{request_id}",
            base.trim_end_matches('/')
        );
        let response = agent
            .get(&url)
            .set("X-Rcaster-Activation", &activation_secret)
            .call()
            .map_err(|error| format!("enrollment poll failed: {error}"))?;
        let value: serde_json::Value = serde_json::from_str(&response.into_string()?)?;
        match value.get("state").and_then(serde_json::Value::as_str) {
            Some("issued") | Some("active") => break value,
            Some("rejected") | Some("expired") => {
                return Err(format!("enrollment ended in state {value}").into());
            }
            Some("pending") | Some("approved") => thread::sleep(Duration::from_secs(2)),
            other => return Err(format!("unexpected enrollment state {other:?}").into()),
        }
    };
    let certificate_pem = issued
        .get("certificate_pem")
        .and_then(serde_json::Value::as_str)
        .ok_or("issued enrollment response is missing certificate_pem")?;
    let chain_pem = issued
        .get("chain_pem")
        .and_then(serde_json::Value::as_str)
        .ok_or("issued enrollment response is missing chain_pem")?;
    let service_token = issued
        .get("service_token")
        .and_then(serde_json::Value::as_str)
        .ok_or("issued enrollment response is missing service_token")?;
    write_private(
        &pki.service_token_file,
        format!("{service_token}\n").as_bytes(),
    )?;

    let manager = CertificateMaterialManager::new(&pki.identity_dir)?;
    let version = format!("enrollment-{}", random_suffix());
    let staged = manager.stage(
        &version,
        certificate_pem.as_bytes(),
        node.private_key_pem.as_bytes(),
        chain_pem.as_bytes(),
    )?;
    manager.activate(&staged)?;
    let activate_url = format!(
        "{}/cluster/v1/enrollment/requests/{request_id}/activate",
        base.trim_end_matches('/')
    );
    let activated = agent
        .post(&activate_url)
        .set("X-Rcaster-Activation", &activation_secret)
        .send_string("");
    if let Err(error) = activated {
        manager.rollback(&staged)?;
        return Err(format!("enrollment activation failed: {error}").into());
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "cluster_id": spec.cluster_id,
            "caster_id": spec.caster_id,
            "state": "active",
            "identity_dir": pki.identity_dir,
            "version": version,
            "service_token_file": pki.service_token_file
        }))?
    );
    Ok(())
}

#[cfg(feature = "issuer")]
async fn bootstrap_server(args: &[String]) -> CliResult<()> {
    let config_path = required_value(args, "--config")?;
    let config = StandaloneConfig::load(&config_path)?;
    let pki = config
        .pki
        .clone()
        .ok_or("configuration does not contain pki")?;
    if pki.role != PkiRole::Core {
        return Err("bootstrap server requires pki.role=core".into());
    }
    let pki_paths = config
        .pki_runtime_paths()?
        .ok_or("node identity is unavailable")?;
    let bind = optional_value(args, "--bind")
        .or(pki.enrollment.bind.clone())
        .unwrap_or_else(|| "0.0.0.0:7443".to_owned());
    let bootstrap_token_store = pki
        .identity_dir
        .parent()
        .ok_or("identity_dir has no parent")?
        .join("bootstrap-tokens.json");
    let tokens = BootstrapTokenStore::load(&bootstrap_token_store)?;
    let certificate_file = pki
        .issuer
        .certificate_file
        .as_ref()
        .ok_or("issuer certificate_file is required")?;
    let key_file = pki
        .issuer
        .key_file
        .as_ref()
        .ok_or("issuer key_file is required")?;
    let issuing = rcaster_service::pki::load_ca_material(
        fs::read_to_string(certificate_file)?,
        fs::read_to_string(key_file)?,
        fs::read_to_string(&pki_paths.trust_bundle)?,
    )?;
    let listener = tokio::net::TcpListener::bind(&bind).await?;
    let address = listener.local_addr()?;
    let tls = ReloadableTlsConfig::from_files(
        pki_paths.certificate,
        pki_paths.private_key,
        None,
        Duration::from_secs(10),
    )?;
    println!("bootstrap enrollment listening on {address}");
    serve_bootstrap_enrollment_tls(
        listener,
        tls,
        BootstrapEnrollmentState {
            cluster_id: pki.cluster_id,
            issuing,
            service_token_file: pki.service_token_file,
            tokens,
        },
        async {
            let _ = tokio::signal::ctrl_c().await;
        },
    )
    .await?;
    Ok(())
}

fn ntrip(args: &[String]) -> CliResult<()> {
    let Some("import") = args.first().map(String::as_str) else {
        return Err("usage: rcaster pki ntrip import --certificate <pem> --private-key <pem> --expected-name <name> --certificate-out <pem> --private-key-out <pem>".into());
    };
    let certificate = required_value(&args[1..], "--certificate")?;
    let private_key = required_value(&args[1..], "--private-key")?;
    let expected_names = repeated_values(&args[1..], "--expected-name");
    let certificate_out = required_value(&args[1..], "--certificate-out").map(PathBuf::from)?;
    let private_key_out = required_value(&args[1..], "--private-key-out").map(PathBuf::from)?;
    let certificate_pem = fs::read_to_string(&certificate)?;
    let private_key_pem = fs::read_to_string(&private_key)?;
    let material =
        validate_ntrip_tls_material(&certificate_pem, &private_key_pem, &expected_names)?;
    write_public(&certificate_out, certificate_pem.as_bytes())?;
    write_private(&private_key_out, private_key_pem.as_bytes())?;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "certificate_fingerprint": material.certificate_fingerprint,
            "names": material.names,
            "not_after_unix": material.not_after_unix,
            "certificate_file": certificate_out,
            "private_key_file": private_key_out,
        }))?
    );
    Ok(())
}

#[cfg(feature = "issuer")]
fn offline(args: &[String]) -> CliResult<()> {
    let Some("sign-issuing") = args.first().map(String::as_str) else {
        return Err("usage: rcaster pki offline sign-issuing --root-key <pem> --root-cert <pem> --cluster-id <id> --generation <n> --out-dir <dir>".into());
    };
    let root_key = required_value(&args[1..], "--root-key")?;
    let root_cert = required_value(&args[1..], "--root-cert")?;
    let cluster_id = required_value(&args[1..], "--cluster-id")?;
    let generation = required_value(&args[1..], "--generation")?.parse::<u32>()?;
    let out_dir = required_value(&args[1..], "--out-dir").map(PathBuf::from)?;
    let root_certificate = fs::read_to_string(root_cert)?;
    let root = rcaster_service::pki::load_ca_material(
        root_certificate.clone(),
        fs::read_to_string(root_key)?,
        root_certificate,
    )?;
    let issuing = generate_issuing_ca(&root, &cluster_id, generation)?;
    fs::create_dir_all(&out_dir)?;
    let certificate_path = out_dir.join(format!("issuing-ca-{generation}.crt"));
    let private_key_path = out_dir.join(format!("issuing-ca-{generation}.key"));
    let chain_path = out_dir.join(format!("trust-bundle-{generation}.pem"));
    write_public(&certificate_path, issuing.certificate_pem.as_bytes())?;
    write_private(&private_key_path, issuing.private_key_pem.as_bytes())?;
    write_public(&chain_path, issuing.chain_pem.as_bytes())?;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "generation": generation,
            "fingerprint": issuing.certificate_fingerprint,
            "certificate_file": certificate_path,
            "private_key_file": private_key_path,
            "chain_file": chain_path,
        }))?
    );
    Ok(())
}

fn renew(args: &[String]) -> CliResult<()> {
    let config_path = required_value(args, "--config")?;
    let config = StandaloneConfig::load(&config_path)?;
    renew_from_config_with_force(&config, args.iter().any(|value| value == "--force"))
}

pub fn renew_from_config(config: &StandaloneConfig) -> CliResult<()> {
    renew_from_config_with_force(config, false)
}

fn renew_from_config_with_force(config: &StandaloneConfig, force: bool) -> CliResult<()> {
    let pki = config
        .pki
        .clone()
        .ok_or("configuration does not contain pki")?;
    if pki.renew.urls.is_empty() {
        return Err("pki.renew.urls is required".into());
    }
    let manager = CertificateMaterialManager::new(&pki.identity_dir)?;
    let current = manager.current()?;
    let certificate_pem = fs::read_to_string(current.directory.join("node.crt"))?;
    let chain_pem = fs::read_to_string(current.directory.join("node-chain.pem"))?;
    let private_key_pem = fs::read_to_string(current.directory.join("node.key"))?;
    let role = match pki.role {
        PkiRole::Core => NodeRole::Core,
        PkiRole::Edge => NodeRole::Edge,
    };
    let spec = NodeRequestSpec {
        cluster_id: pki.cluster_id.clone(),
        caster_id: pki.caster_id.clone(),
        role,
        hostnames: pki.hostnames.clone(),
        ips: pki
            .ips
            .iter()
            .map(|ip| ip.parse())
            .collect::<Result<Vec<_>, _>>()?,
    };
    let current_certificate = NodeCertificate {
        certificate_fingerprint: String::new(),
        certificate_pem: certificate_pem.clone(),
        chain_pem: chain_pem.clone(),
        serial_number: String::new(),
    };
    let identity = verify_node_certificate(&current_certificate, &chain_pem, &spec)?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .min(i64::MAX as u64) as i64;
    let renew_at = identity
        .not_after_unix
        .saturating_sub(i64::from(pki.renew.lead_days) * 86_400);
    if now < renew_at && !force {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "renewed": false,
                "not_after_unix": identity.not_after_unix,
                "renew_at_unix": renew_at,
            }))?
        );
        return Ok(());
    }
    let request = generate_node_request(&spec)?;
    let trust_bundle = fs::read_to_string(&pki.trust_bundle)?;
    let mut roots = RootCertStore::empty();
    let (added, ignored) = roots.add_parsable_certificates(
        CertificateDer::pem_slice_iter(trust_bundle.as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| format!("invalid trust bundle: {error}"))?,
    );
    if added == 0 || ignored != 0 {
        return Err("trust bundle does not contain a valid root".into());
    }
    let client_certificates = CertificateDer::pem_slice_iter(chain_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| format!("invalid node certificate chain: {error}"))?;
    let client_key = PrivateKeyDer::from_pem_slice(private_key_pem.as_bytes())
        .map_err(|error| format!("invalid node private key: {error}"))?;
    let _ = rustls::crypto::ring::default_provider().install_default();
    let agent = ureq::AgentBuilder::new()
        .tls_config(Arc::new(
            ClientConfig::builder()
                .with_root_certificates(roots)
                .with_client_auth_cert(client_certificates, client_key)
                .map_err(|error| format!("invalid renewal TLS identity: {error}"))?,
        ))
        .build();
    let body = json!({"csr_pem": request.csr_pem}).to_string();
    let mut renewed = None;
    let mut last_error = None;
    for base in &pki.renew.urls {
        match agent
            .post(&format!(
                "{}/cluster/v1/pki/renew",
                base.trim_end_matches('/')
            ))
            .set("Content-Type", "application/json")
            .send_string(&body)
        {
            Ok(response) => {
                renewed = Some(serde_json::from_str::<serde_json::Value>(
                    &response.into_string()?,
                )?);
                break;
            }
            Err(error) => last_error = Some(error.to_string()),
        }
    }
    let renewed = renewed.ok_or_else(|| {
        format!(
            "certificate renewal failed: {}",
            last_error.unwrap_or_else(|| "no renewal URL available".to_owned())
        )
    })?;
    let new_certificate = renewed
        .get("certificate_pem")
        .and_then(serde_json::Value::as_str)
        .ok_or("renewal response is missing certificate_pem")?;
    let new_chain = renewed
        .get("chain_pem")
        .and_then(serde_json::Value::as_str)
        .ok_or("renewal response is missing chain_pem")?;
    let version = format!("renewal-{}", random_suffix());
    let staged = manager.stage(
        &version,
        new_certificate.as_bytes(),
        request.private_key_pem.as_bytes(),
        new_chain.as_bytes(),
    )?;
    manager.activate(&staged)?;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "renewed": true,
            "version": version,
            "not_after_unix": identity.not_after_unix,
            "certificate_fingerprint": renewed.get("certificate_fingerprint"),
        }))?
    );
    Ok(())
}

#[cfg(feature = "issuer")]
fn rotation(args: &[String]) -> CliResult<()> {
    if args.first().map(String::as_str) == Some("finalize") {
        return rotation_finalize(&args[1..]);
    }
    let Some("install") = args.first().map(String::as_str) else {
        return Err("usage: rcaster pki rotation install --config <caster.json> --generation <n> --certificate <pem> --private-key <pem> [--activate]\n       rcaster pki rotation finalize --config <caster.json> --generation <n>".into());
    };
    let config_path = required_value(&args[1..], "--config")?;
    let generation = required_value(&args[1..], "--generation")?.parse::<u32>()?;
    let certificate_path = required_value(&args[1..], "--certificate").map(PathBuf::from)?;
    let private_key_path = required_value(&args[1..], "--private-key").map(PathBuf::from)?;
    let activate = args.iter().any(|value| value == "--activate");
    let config = StandaloneConfig::load(&config_path)?;
    let pki = config
        .pki
        .clone()
        .ok_or("configuration does not contain pki")?;
    let current_bundle = fs::read_to_string(&pki.trust_bundle)?;
    let certificate_pem = fs::read_to_string(certificate_path)?;
    if !rcaster_service::pki::verify_certificate_signed_by_trust_bundle(
        &certificate_pem,
        &current_bundle,
    )? {
        return Err("new Issuing CA certificate is not signed by the current trust bundle".into());
    }
    let root_certificate =
        rcaster_service::pki::root_certificate_from_trust_bundle(&current_bundle)?;
    let chain_pem = format!("{certificate_pem}{root_certificate}");
    let issuing = rcaster_service::pki::load_ca_material(
        certificate_pem.clone(),
        fs::read_to_string(private_key_path)?,
        chain_pem.clone(),
    )?;
    let state_dir = pki
        .identity_dir
        .parent()
        .ok_or("identity_dir has no parent")?;
    let generation_certificate = state_dir
        .join("issuing-ca")
        .join(format!("{generation}.crt"));
    let generation_key = state_dir
        .join("issuing-ca")
        .join(format!("{generation}.key"));
    write_public(&generation_certificate, certificate_pem.as_bytes())?;
    write_private(&generation_key, issuing.private_key_pem.as_bytes())?;
    let combined = rcaster_service::pki::combine_trust_bundles(&current_bundle, &chain_pem)?;
    write_public(&pki.trust_bundle, combined.as_bytes())?;
    if activate {
        if let Some(path) = &pki.issuer.certificate_file {
            write_public(path, certificate_pem.as_bytes())?;
        }
        if let Some(path) = &pki.issuer.key_file {
            write_private(path, issuing.private_key_pem.as_bytes())?;
        }
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "generation": generation,
            "fingerprint": issuing.certificate_fingerprint,
            "certificate_file": generation_certificate,
            "private_key_file": generation_key,
            "trust_bundle": pki.trust_bundle,
            "activated": activate,
        }))?
    );
    Ok(())
}

#[cfg(feature = "issuer")]
fn rotation_finalize(args: &[String]) -> CliResult<()> {
    let config_path = required_value(args, "--config")?;
    let generation = required_value(args, "--generation")?.parse::<u32>()?;
    let config = StandaloneConfig::load(&config_path)?;
    let pki = config.pki.ok_or("configuration does not contain pki")?;
    let state_dir = pki
        .identity_dir
        .parent()
        .ok_or("identity_dir has no parent")?;
    let certificate_path = state_dir
        .join("issuing-ca")
        .join(format!("{generation}.crt"));
    let certificate = fs::read_to_string(&certificate_path)?;
    let current_bundle = fs::read_to_string(&pki.trust_bundle)?;
    let root = rcaster_service::pki::root_certificate_from_trust_bundle(&current_bundle)?;
    let final_bundle = format!("{}\n{root}", certificate.trim_end());
    write_public(&pki.trust_bundle, final_bundle.as_bytes())?;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "generation": generation,
            "trust_bundle": pki.trust_bundle,
            "retained_certificate": certificate_path,
        }))?
    );
    Ok(())
}

fn root_command(args: &[String]) -> CliResult<()> {
    match args.first().map(String::as_str) {
        Some("verify") => {
            let directory = required_value(&args[1..], "--path").map(PathBuf::from)?;
            let certificate = fs::read_to_string(directory.join("root-ca.crt"))?;
            let private_key = fs::read_to_string(directory.join("root-ca.key"))?;
            let fingerprint = verify_self_signed_ca(&certificate, &private_key)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "fingerprint": format!("sha256:{fingerprint}"),
                    "verified": true
                }))?
            );
            Ok(())
        }
        _ => Err("usage: rcaster pki root verify --path <directory>".into()),
    }
}

fn etcd_flags(args: &[String]) -> CliResult<()> {
    let identity_dir = optional_value(args, "--identity-dir")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/var/lib/rcaster/pki/node"));
    let trust_bundle = optional_value(args, "--trust-bundle")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/var/lib/rcaster/pki/trust/trust-bundle.pem"));
    println!(
        "--cert-file={0}/CURRENT/node.crt\n--key-file={0}/CURRENT/node.key\n--client-cert-auth\n--trusted-ca-file={1}\n--peer-cert-file={0}/CURRENT/node.crt\n--peer-key-file={0}/CURRENT/node.key\n--peer-client-cert-auth\n--peer-trusted-ca-file={1}",
        identity_dir.display(),
        trust_bundle.display()
    );
    Ok(())
}

#[cfg(feature = "issuer")]
fn configuration_skeleton(
    spec: &NodeRequestSpec,
    state_dir: &Path,
    pin_out: &Path,
    public: Option<&(PathBuf, PathBuf)>,
) -> serde_json::Value {
    let mut config = json!({
        "bind": "0.0.0.0:2101",
        "admin_plain_bind": "0.0.0.0:5758",
        "public_plain_bind": "0.0.0.0:8443",
        "client_auth_require_tls": false,
        "source_auth_require_tls": false,
        "account_db": "/var/lib/rcaster/accounts.redb",
        "audit_log": "/var/log/rcaster/audit.jsonl",
        "pki": {
            "role": "core",
            "cluster_id": spec.cluster_id,
            "caster_id": spec.caster_id,
            "identity_dir": state_dir.join("node"),
            "trust_bundle": state_dir.join("trust/trust-bundle.pem"),
            "root_pin_file": pin_out,
            "service_token_file": state_dir.join("service-token"),
            "hostnames": spec.hostnames,
            "ips": spec.ips.iter().map(ToString::to_string).collect::<Vec<_>>(),
            "issuer": {
                "enabled": true,
                "generation": 1,
                "certificate_file": state_dir.join("issuing-ca/1.crt"),
                "key_file": state_dir.join("issuing-ca/1.key")
            },
            "enrollment": {
                "bind": "0.0.0.0:7443",
                "urls": spec.hostnames.iter().map(|host| format!("https://{host}:7443")).collect::<Vec<_>>(),
                "require_approval": true,
                "pending_ttl_s": 1800
            },
            "renew": {
                "bind": "0.0.0.0:7444",
                "urls": spec.hostnames.iter().map(|host| format!("https://{host}:7444")).collect::<Vec<_>>(),
                "lead_days": 30,
                "jitter_s": 3600
            }
        }
    });
    if let Some((certificate, private_key)) = public {
        config["tls_bind"] = json!("0.0.0.0:2102");
        config["tls_certificate"] = json!(certificate);
        config["tls_private_key"] = json!(private_key);
        config["tls_expected_names"] = json!(
            spec.hostnames
                .iter()
                .cloned()
                .chain(spec.ips.iter().map(ToString::to_string))
                .collect::<Vec<_>>()
        );
    }
    config
}

fn required_value(args: &[String], name: &str) -> CliResult<String> {
    optional_value(args, name).ok_or_else(|| format!("missing {name}").into())
}

fn optional_value(args: &[String], name: &str) -> Option<String> {
    args.windows(2)
        .find(|pair| pair[0] == name)
        .map(|pair| pair[1].clone())
}

fn repeated_values(args: &[String], name: &str) -> Vec<String> {
    args.windows(2)
        .filter(|pair| pair[0] == name)
        .map(|pair| pair[1].clone())
        .collect()
}

fn write_private(path: &Path, contents: &[u8]) -> io::Result<()> {
    write_atomic(path, contents, true)
}

fn write_public(path: &Path, contents: &[u8]) -> io::Result<()> {
    write_atomic(path, contents, false)
}

fn write_atomic(path: &Path, contents: &[u8], private: bool) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension(format!("tmp-{}-{}", std::process::id(), random_suffix()));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    file.write_all(contents)?;
    file.sync_all()?;
    set_permissions(&temporary, private)?;
    fs::rename(&temporary, path)?;
    Ok(())
}

#[cfg(unix)]
fn set_permissions(path: &Path, private: bool) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(
        path,
        fs::Permissions::from_mode(if private { 0o600 } else { 0o644 }),
    )
}

#[cfg(not(unix))]
fn set_permissions(_path: &Path, _private: bool) -> io::Result<()> {
    Ok(())
}

fn random_suffix() -> u128 {
    let mut value = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    value ^= u128::from(std::process::id()) << 64;
    value
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(DIGITS[(byte >> 4) as usize] as char);
        output.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    output
}

fn print_usage() {
    println!("{}", usage_text());
}

fn usage_text() -> String {
    let issuer_commands = if cfg!(feature = "issuer") {
        "\
  rcaster pki init --profile single|ha3 --cluster-id <id> --caster-id <id> --hostname <name> [--ip <ip>] --root-export <dir> [--state-dir <dir>] [--pin-out <file>] [--config-out <file>] [--public-cert <pem> --public-key <pem>] [--bootstrap-core <id>] [--bootstrap-token-out <dir>]\n\
  rcaster pki bootstrap-server --config <caster.json> [--bind <address>]\n\
"
    } else {
        ""
    };
    let rotation_commands = if cfg!(feature = "issuer") {
        "\
  rcaster pki offline sign-issuing --root-key <pem> --root-cert <pem> --cluster-id <id> --generation <n> --out-dir <dir>\n\
  rcaster pki rotation install --config <caster.json> --generation <n> --certificate <pem> --private-key <pem> [--activate]\n\
  rcaster pki rotation finalize --config <caster.json> --generation <n>\n\
"
    } else {
        ""
    };
    format!(
        "Usage:\n{issuer_commands}  rcaster pki enroll --config <caster.json>\n  rcaster pki renew --config <caster.json> [--force]\n  rcaster pki status --config <caster.json>\n  rcaster pki ntrip import --certificate <pem> --private-key <pem> --expected-name <name> --certificate-out <pem> --private-key-out <pem>\n{rotation_commands}  rcaster pki root verify --path <dir>\n  rcaster pki etcd-flags [--identity-dir <dir>] [--trust-bundle <pem>]"
    )
}

#[cfg(test)]
mod tests {
    use super::usage_text;

    #[test]
    fn usage_matches_the_compiled_issuer_feature() {
        let usage = usage_text();
        let contains_issuer_commands = usage.contains("pki init")
            && usage.contains("pki bootstrap-server")
            && usage.contains("pki offline")
            && usage.contains("pki rotation");
        assert_eq!(contains_issuer_commands, cfg!(feature = "issuer"));
        assert!(usage.contains("pki enroll"));
        assert!(usage.contains("pki renew"));
        assert!(usage.contains("pki ntrip import"));
        assert!(usage.contains("pki etcd-flags"));
    }
}
