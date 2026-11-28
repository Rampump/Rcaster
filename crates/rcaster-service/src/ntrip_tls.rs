use std::{
    fmt,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use rcgen::KeyPair;
use rustls::{
    RootCertStore,
    client::{WebPkiServerVerifier, danger::ServerCertVerifier},
    pki_types::{CertificateDer, ServerName, UnixTime, pem::PemObject},
};
use sha2::{Digest, Sha256};
use x509_parser::prelude::{FromDer, X509Certificate};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NtripTlsMaterial {
    pub certificate_fingerprint: String,
    pub names: Vec<String>,
    pub not_after_unix: i64,
}

#[derive(Debug)]
pub enum NtripTlsError {
    InvalidMaterial(String),
    SelfSigned,
    KeyMismatch,
    Untrusted(String),
    NameMismatch(String),
}

impl fmt::Display for NtripTlsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMaterial(message) => {
                write!(formatter, "invalid NTRIP TLS material: {message}")
            }
            Self::SelfSigned => {
                formatter.write_str("NTRIP TLS certificate must not be self-signed")
            }
            Self::KeyMismatch => {
                formatter.write_str("NTRIP TLS private key does not match certificate")
            }
            Self::Untrusted(message) => write!(
                formatter,
                "NTRIP TLS chain is not publicly trusted: {message}"
            ),
            Self::NameMismatch(name) => {
                write!(formatter, "NTRIP TLS certificate does not cover {name}")
            }
        }
    }
}

impl std::error::Error for NtripTlsError {}

pub fn validate_ntrip_tls_material(
    certificate_chain_pem: &str,
    private_key_pem: &str,
    expected_names: &[String],
) -> Result<NtripTlsMaterial, NtripTlsError> {
    let roots = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    validate_ntrip_tls_material_with_roots(
        certificate_chain_pem,
        private_key_pem,
        expected_names,
        roots,
    )
}

pub fn validate_ntrip_tls_material_with_roots(
    certificate_chain_pem: &str,
    private_key_pem: &str,
    expected_names: &[String],
    roots: RootCertStore,
) -> Result<NtripTlsMaterial, NtripTlsError> {
    if expected_names.is_empty() {
        return Err(NtripTlsError::InvalidMaterial(
            "at least one expected DNS name or IP is required".to_owned(),
        ));
    }
    let chain = CertificateDer::pem_slice_iter(certificate_chain_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| NtripTlsError::InvalidMaterial(error.to_string()))?;
    let Some(leaf) = chain.first() else {
        return Err(NtripTlsError::InvalidMaterial(
            "certificate chain is empty".to_owned(),
        ));
    };
    let (_, certificate) = X509Certificate::from_der(leaf.as_ref())
        .map_err(|error| NtripTlsError::InvalidMaterial(error.to_string()))?;
    if certificate.tbs_certificate.issuer == certificate.tbs_certificate.subject {
        return Err(NtripTlsError::SelfSigned);
    }
    let key = KeyPair::from_pem(private_key_pem)
        .map_err(|error| NtripTlsError::InvalidMaterial(error.to_string()))?;
    if certificate
        .tbs_certificate
        .subject_pki
        .subject_public_key
        .data
        .as_ref()
        != key.public_key_raw()
    {
        return Err(NtripTlsError::KeyMismatch);
    }
    let _ = rustls::crypto::ring::default_provider().install_default();
    let verifier = WebPkiServerVerifier::builder(Arc::new(roots))
        .build()
        .map_err(|error| NtripTlsError::Untrusted(error.to_string()))?;
    let now = UnixTime::since_unix_epoch(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default(),
    );
    for name in expected_names {
        let server_name = ServerName::try_from(name.clone())
            .map_err(|_| NtripTlsError::InvalidMaterial(format!("invalid expected name {name}")))?;
        verifier
            .verify_server_cert(leaf, &chain[1..], &server_name, &[], now)
            .map_err(|error| NtripTlsError::Untrusted(error.to_string()))?;
    }
    let names = certificate
        .subject_alternative_name()
        .map_err(|error| NtripTlsError::InvalidMaterial(error.to_string()))?
        .into_iter()
        .flat_map(|extension| extension.value.general_names.iter())
        .filter_map(|name| match name {
            x509_parser::extensions::GeneralName::DNSName(name) => Some((*name).to_owned()),
            x509_parser::extensions::GeneralName::IPAddress(bytes) => ip_from_san(bytes),
            _ => None,
        })
        .collect::<Vec<_>>();
    Ok(NtripTlsMaterial {
        certificate_fingerprint: hex(&Sha256::digest(leaf.as_ref())),
        names,
        not_after_unix: certificate.validity().not_after.timestamp(),
    })
}

fn ip_from_san(bytes: &[u8]) -> Option<String> {
    match bytes.len() {
        4 => Some(std::net::Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3]).to_string()),
        16 => Some(std::net::Ipv6Addr::from(<[u8; 16]>::try_from(bytes).ok()?).to_string()),
        _ => None,
    }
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
