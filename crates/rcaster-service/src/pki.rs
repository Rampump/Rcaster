use std::{fmt, net::IpAddr};

use rcgen::{
    BasicConstraints, CertificateParams, CertificateRevocationListParams,
    CertificateSigningRequestParams, DnType, ExtendedKeyUsagePurpose, Ia5String, IsCa, KeyIdMethod,
    KeyPair, KeyUsagePurpose, RevocationReason, RevokedCertParams, SanType, SerialNumber,
    SignatureAlgorithm,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use time::{Duration, OffsetDateTime};
use x509_parser::{
    certification_request::X509CertificationRequest,
    extensions::{GeneralName, ParsedExtension},
    prelude::{FromDer, X509Certificate},
};

const ROOT_CA_DAYS: i64 = 7_300;
const ISSUING_CA_DAYS: i64 = 730;
const NODE_CERTIFICATE_DAYS: i64 = 90;
const CLOCK_SKEW_SECONDS: i64 = 300;
const ECDSA_P256: &SignatureAlgorithm = &rcgen::PKCS_ECDSA_P256_SHA256;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeRole {
    Core,
    Edge,
}

impl NodeRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Core => "core",
            Self::Edge => "edge",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeRequestSpec {
    pub cluster_id: String,
    pub caster_id: String,
    pub role: NodeRole,
    pub hostnames: Vec<String>,
    pub ips: Vec<IpAddr>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeRequest {
    pub private_key_pem: String,
    pub csr_pem: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeCertificate {
    pub certificate_pem: String,
    pub chain_pem: String,
    pub certificate_fingerprint: String,
    pub serial_number: String,
}

#[derive(Clone, PartialEq, Eq)]
pub struct CaMaterial {
    pub certificate_pem: String,
    pub private_key_pem: String,
    pub chain_pem: String,
    pub certificate_fingerprint: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct NodeIdentity {
    pub cluster_id: String,
    pub caster_id: String,
    pub role: NodeRole,
    pub hostnames: Vec<String>,
    pub ips: Vec<IpAddr>,
    pub serial_number: String,
    pub certificate_fingerprint: String,
    pub not_before_unix: i64,
    pub not_after_unix: i64,
}

#[derive(Debug)]
pub enum PkiError {
    InvalidInput(String),
    Rcgen(String),
    Certificate(String),
    Signature(String),
}

impl fmt::Display for PkiError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput(message) => write!(formatter, "invalid PKI input: {message}"),
            Self::Rcgen(message) => write!(formatter, "certificate generation failed: {message}"),
            Self::Certificate(message) => {
                write!(formatter, "certificate validation failed: {message}")
            }
            Self::Signature(message) => {
                write!(formatter, "certificate signature failed: {message}")
            }
        }
    }
}

impl std::error::Error for PkiError {}

impl From<rcgen::Error> for PkiError {
    fn from(error: rcgen::Error) -> Self {
        Self::Rcgen(error.to_string())
    }
}

pub fn generate_root_ca(cluster_id: &str) -> Result<CaMaterial, PkiError> {
    validate_segment("cluster_id", cluster_id)?;
    let key_pair = KeyPair::generate_for(ECDSA_P256)?;
    let mut params = ca_params(&format!("RCaster {cluster_id} Root CA"), ROOT_CA_DAYS);
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(1));
    let certificate = params.self_signed(&key_pair)?;
    let certificate_pem = certificate.pem();
    Ok(CaMaterial {
        certificate_fingerprint: certificate_fingerprint(&certificate_pem)?,
        chain_pem: certificate_pem.clone(),
        certificate_pem,
        private_key_pem: key_pair.serialize_pem(),
    })
}

pub fn generate_issuing_ca(
    root: &CaMaterial,
    cluster_id: &str,
    generation: u32,
) -> Result<CaMaterial, PkiError> {
    validate_segment("cluster_id", cluster_id)?;
    if generation == 0 {
        return Err(PkiError::InvalidInput(
            "issuing CA generation must be positive".to_owned(),
        ));
    }
    let key_pair = KeyPair::generate_for(ECDSA_P256)?;
    let mut params = ca_params(
        &format!("RCaster {cluster_id} Issuing CA {generation}"),
        ISSUING_CA_DAYS,
    );
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    let root_key = KeyPair::from_pem(&root.private_key_pem)?;
    let root_certificate = restore_ca_certificate(root, &root_key)?;
    let certificate = params.signed_by(&key_pair, &root_certificate, &root_key)?;
    let certificate_pem = certificate.pem();
    Ok(CaMaterial {
        certificate_fingerprint: certificate_fingerprint(&certificate_pem)?,
        chain_pem: format!("{certificate_pem}{}", root.certificate_pem),
        certificate_pem,
        private_key_pem: key_pair.serialize_pem(),
    })
}

pub fn generate_node_request(spec: &NodeRequestSpec) -> Result<NodeRequest, PkiError> {
    validate_spec(spec)?;
    let key_pair = KeyPair::generate_for(ECDSA_P256)?;
    let mut params = node_params(spec)?;
    params.serial_number = None;
    params.use_authority_key_identifier_extension = false;
    let csr = params.serialize_request(&key_pair)?;
    Ok(NodeRequest {
        private_key_pem: key_pair.serialize_pem(),
        csr_pem: csr.pem()?,
    })
}

pub fn issue_node_certificate(
    csr_pem: &str,
    issuing: &CaMaterial,
    spec: &NodeRequestSpec,
) -> Result<NodeCertificate, PkiError> {
    validate_spec(spec)?;
    let csr = CertificateSigningRequestParams::from_pem(csr_pem)
        .map_err(|error| PkiError::Certificate(error.to_string()))?;
    let csr = CertificateSigningRequestParams {
        params: node_params(spec)?,
        public_key: csr.public_key,
    };
    let issuing_key = KeyPair::from_pem(&issuing.private_key_pem)?;
    let issuing_certificate = restore_ca_certificate(issuing, &issuing_key)?;
    let certificate = csr.signed_by(&issuing_certificate, &issuing_key)?;
    let certificate_pem = certificate.pem();
    Ok(NodeCertificate {
        certificate_fingerprint: certificate_fingerprint(&certificate_pem)?,
        serial_number: certificate_serial_number(&certificate_pem)?,
        chain_pem: format!("{certificate_pem}{}", issuing.chain_pem),
        certificate_pem,
    })
}

pub fn renew_node_certificate(
    current: &NodeCertificate,
    csr_pem: &str,
    issuing: &CaMaterial,
    spec: &NodeRequestSpec,
) -> Result<NodeCertificate, PkiError> {
    verify_node_certificate(current, &issuing.chain_pem, spec)?;
    issue_node_certificate(csr_pem, issuing, spec)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RevokedCertificate {
    pub serial_number: Vec<u8>,
    pub revoked_at_unix: i64,
    pub reason: String,
}

pub fn generate_crl(
    issuing: &CaMaterial,
    revoked: &[RevokedCertificate],
    this_update_unix: i64,
    next_update_unix: i64,
) -> Result<String, PkiError> {
    if next_update_unix <= this_update_unix {
        return Err(PkiError::InvalidInput(
            "CRL next_update must be after this_update".to_owned(),
        ));
    }
    let issuer_key = KeyPair::from_pem(&issuing.private_key_pem)?;
    let issuer = restore_ca_certificate(issuing, &issuer_key)?;
    let mut revoked_certs = Vec::with_capacity(revoked.len());
    for certificate in revoked {
        let reason = match certificate.reason.as_str() {
            "key_compromise" => RevocationReason::KeyCompromise,
            "ca_compromise" => RevocationReason::CaCompromise,
            "affiliation_changed" => RevocationReason::AffiliationChanged,
            "superseded" => RevocationReason::Superseded,
            "cessation_of_operation" => RevocationReason::CessationOfOperation,
            "certificate_hold" => RevocationReason::CertificateHold,
            "privilege_withdrawn" => RevocationReason::PrivilegeWithdrawn,
            _ => RevocationReason::Unspecified,
        };
        revoked_certs.push(RevokedCertParams {
            serial_number: SerialNumber::from_slice(&certificate.serial_number),
            revocation_time: offset_datetime(certificate.revoked_at_unix)?,
            reason_code: Some(reason),
            invalidity_date: None,
        });
    }
    let params = CertificateRevocationListParams {
        this_update: offset_datetime(this_update_unix)?,
        next_update: offset_datetime(next_update_unix)?,
        crl_number: SerialNumber::from_slice(&(this_update_unix.max(1) as u128).to_be_bytes()),
        issuing_distribution_point: None,
        revoked_certs,
        key_identifier_method: KeyIdMethod::Sha256,
    };
    Ok(params.signed_by(&issuer, &issuer_key)?.pem()?)
}

pub fn verify_node_certificate(
    certificate: &NodeCertificate,
    trusted_chain_pem: &str,
    expected: &NodeRequestSpec,
) -> Result<NodeIdentity, PkiError> {
    validate_spec(expected)?;
    let certificate_der = pem_contents(&certificate.certificate_pem)?;
    let (_, node) = X509Certificate::from_der(&certificate_der)
        .map_err(|error| PkiError::Certificate(error.to_string()))?;
    let chain = pem_chain(trusted_chain_pem)?;
    verify_certificate_chain_signature(&certificate_der, &chain)?;

    let mut hostnames = Vec::new();
    let mut ips = Vec::new();
    let mut identity = None;
    let mut server_auth = false;
    let mut client_auth = false;
    for extension in node.extensions() {
        match extension.parsed_extension() {
            ParsedExtension::SubjectAlternativeName(san) => {
                for name in &san.general_names {
                    match name {
                        GeneralName::DNSName(name) => hostnames.push((*name).to_owned()),
                        GeneralName::IPAddress(bytes) => {
                            let ip = match bytes.len() {
                                4 => IpAddr::from(<[u8; 4]>::try_from(*bytes).map_err(|_| {
                                    PkiError::Certificate("invalid IPv4 SAN".to_owned())
                                })?),
                                16 => IpAddr::from(<[u8; 16]>::try_from(*bytes).map_err(|_| {
                                    PkiError::Certificate("invalid IPv6 SAN".to_owned())
                                })?),
                                _ => {
                                    return Err(PkiError::Certificate(
                                        "unsupported IP SAN length".to_owned(),
                                    ));
                                }
                            };
                            ips.push(ip);
                        }
                        GeneralName::URI(uri) => {
                            identity = Some(parse_spiffe_uri(uri)?);
                        }
                        _ => {}
                    }
                }
            }
            ParsedExtension::ExtendedKeyUsage(usage) => {
                server_auth = usage.server_auth;
                client_auth = usage.client_auth;
            }
            _ => {}
        }
    }
    if !server_auth || !client_auth {
        return Err(PkiError::Certificate(
            "node certificate must allow serverAuth and clientAuth".to_owned(),
        ));
    }
    let (cluster_id, role, caster_id) = identity.ok_or_else(|| {
        PkiError::Certificate("node certificate is missing the RCaster URI SAN".to_owned())
    })?;
    if cluster_id != expected.cluster_id || role != expected.role || caster_id != expected.caster_id
    {
        return Err(PkiError::Certificate(
            "node certificate identity does not match the request".to_owned(),
        ));
    }
    if expected
        .hostnames
        .iter()
        .any(|expected| !hostnames.iter().any(|actual| actual == expected))
        || expected
            .ips
            .iter()
            .any(|expected| !ips.iter().any(|actual| actual == expected))
    {
        return Err(PkiError::Certificate(
            "node certificate SAN does not cover the requested names".to_owned(),
        ));
    }
    let now = OffsetDateTime::now_utc().unix_timestamp();
    if node.validity().not_before.timestamp() > now + CLOCK_SKEW_SECONDS
        || node.validity().not_after.timestamp() <= now
    {
        return Err(PkiError::Certificate(
            "node certificate is not currently valid".to_owned(),
        ));
    }
    let serial_number = node.tbs_certificate.raw_serial_as_string();
    Ok(NodeIdentity {
        cluster_id,
        caster_id,
        role,
        hostnames,
        ips,
        serial_number,
        certificate_fingerprint: certificate_fingerprint(&certificate.certificate_pem)?,
        not_before_unix: node.validity().not_before.timestamp(),
        not_after_unix: node.validity().not_after.timestamp(),
    })
}

fn verify_certificate_chain_signature(
    certificate_der: &[u8],
    chain: &[Vec<u8>],
) -> Result<(), PkiError> {
    let mut current_der = certificate_der;
    for _ in 0..=chain.len() {
        let (_, current) = X509Certificate::from_der(current_der)
            .map_err(|error| PkiError::Certificate(error.to_string()))?;
        if current.tbs_certificate.subject == current.tbs_certificate.issuer {
            current
                .verify_signature(Some(&current.tbs_certificate.subject_pki))
                .map_err(|error| PkiError::Signature(error.to_string()))?;
            return Ok(());
        }
        let mut issuer_der = None;
        for candidate_der in chain {
            let (_, candidate) = X509Certificate::from_der(candidate_der)
                .map_err(|error| PkiError::Certificate(error.to_string()))?;
            if current.tbs_certificate.issuer == candidate.tbs_certificate.subject
                && current
                    .verify_signature(Some(&candidate.tbs_certificate.subject_pki))
                    .is_ok()
            {
                issuer_der = Some(candidate_der.as_slice());
                break;
            }
        }
        current_der = issuer_der.ok_or_else(|| {
            PkiError::Signature("certificate chain has no matching issuer".to_owned())
        })?;
    }
    Err(PkiError::Signature(
        "certificate chain contains a cycle".to_owned(),
    ))
}

pub fn verify_self_signed_ca(
    certificate_pem: &str,
    private_key_pem: &str,
) -> Result<String, PkiError> {
    let key = KeyPair::from_pem(private_key_pem)?;
    let der = pem_contents(certificate_pem)?;
    let (_, certificate) = X509Certificate::from_der(&der)
        .map_err(|error| PkiError::Certificate(error.to_string()))?;
    if certificate
        .tbs_certificate
        .subject_pki
        .subject_public_key
        .data
        .as_ref()
        != key.public_key_raw()
    {
        return Err(PkiError::Signature(
            "private key does not match the certificate".to_owned(),
        ));
    }
    certificate_fingerprint(certificate_pem)
}

pub fn load_ca_material(
    certificate_pem: impl Into<String>,
    private_key_pem: impl Into<String>,
    chain_pem: impl Into<String>,
) -> Result<CaMaterial, PkiError> {
    let certificate_pem = certificate_pem.into();
    let private_key_pem = private_key_pem.into();
    let chain_pem = chain_pem.into();
    let key = KeyPair::from_pem(&private_key_pem)?;
    let der = pem_contents(&certificate_pem)?;
    let (_, certificate) = X509Certificate::from_der(&der)
        .map_err(|error| PkiError::Certificate(error.to_string()))?;
    if certificate
        .tbs_certificate
        .subject_pki
        .subject_public_key
        .data
        .as_ref()
        != key.public_key_raw()
    {
        return Err(PkiError::Signature(
            "CA private key does not match the certificate".to_owned(),
        ));
    }
    Ok(CaMaterial {
        certificate_fingerprint: certificate_fingerprint(&certificate_pem)?,
        certificate_pem,
        private_key_pem,
        chain_pem,
    })
}

pub fn csr_public_key_fingerprint(csr_pem: &str) -> Result<String, PkiError> {
    let (_, pem) = x509_parser::pem::parse_x509_pem(csr_pem.as_bytes())
        .map_err(|error| PkiError::Certificate(error.to_string()))?;
    let (_, csr) = X509CertificationRequest::from_der(&pem.contents)
        .map_err(|error| PkiError::Certificate(error.to_string()))?;
    csr.verify_signature()
        .map_err(|error| PkiError::Signature(error.to_string()))?;
    Ok(hex(&Sha256::digest(
        csr.certification_request_info
            .subject_pki
            .subject_public_key
            .data
            .as_ref(),
    )))
}

pub fn node_identity_from_der(certificate_der: &[u8]) -> Result<NodeIdentity, PkiError> {
    let (_, node) = X509Certificate::from_der(certificate_der)
        .map_err(|error| PkiError::Certificate(error.to_string()))?;
    let mut hostnames = Vec::new();
    let mut ips = Vec::new();
    let mut identity = None;
    for extension in node.extensions() {
        if let ParsedExtension::SubjectAlternativeName(san) = extension.parsed_extension() {
            for name in &san.general_names {
                match name {
                    GeneralName::DNSName(name) => hostnames.push((*name).to_owned()),
                    GeneralName::IPAddress(bytes) => {
                        let ip = match bytes.len() {
                            4 => IpAddr::from(<[u8; 4]>::try_from(*bytes).map_err(|_| {
                                PkiError::Certificate("invalid IPv4 SAN".to_owned())
                            })?),
                            16 => IpAddr::from(<[u8; 16]>::try_from(*bytes).map_err(|_| {
                                PkiError::Certificate("invalid IPv6 SAN".to_owned())
                            })?),
                            _ => {
                                return Err(PkiError::Certificate(
                                    "unsupported IP SAN length".to_owned(),
                                ));
                            }
                        };
                        ips.push(ip);
                    }
                    GeneralName::URI(uri) => identity = Some(parse_spiffe_uri(uri)?),
                    _ => {}
                }
            }
        }
    }
    let (cluster_id, role, caster_id) = identity.ok_or_else(|| {
        PkiError::Certificate("node certificate is missing the RCaster URI SAN".to_owned())
    })?;
    Ok(NodeIdentity {
        cluster_id,
        caster_id,
        role,
        hostnames,
        ips,
        serial_number: node.tbs_certificate.raw_serial_as_string(),
        certificate_fingerprint: hex(&Sha256::digest(certificate_der)),
        not_before_unix: node.validity().not_before.timestamp(),
        not_after_unix: node.validity().not_after.timestamp(),
    })
}

fn ca_params(common_name: &str, days: i64) -> CertificateParams {
    let mut params = CertificateParams::new(Vec::new()).expect("empty CA SAN is valid");
    params
        .distinguished_name
        .push(DnType::CommonName, common_name);
    params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
    ];
    params.not_before = OffsetDateTime::now_utc() - Duration::seconds(CLOCK_SKEW_SECONDS);
    params.not_after = OffsetDateTime::now_utc() + Duration::days(days);
    params.serial_number = Some(random_serial());
    params
}

fn node_params(spec: &NodeRequestSpec) -> Result<CertificateParams, PkiError> {
    validate_spec(spec)?;
    let mut params = CertificateParams::new(spec.hostnames.clone())?;
    params
        .distinguished_name
        .push(DnType::CommonName, spec.caster_id.clone());
    params.is_ca = IsCa::NoCa;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    params.use_authority_key_identifier_extension = true;
    params
        .subject_alt_names
        .extend(spec.ips.iter().copied().map(SanType::IpAddress));
    params.subject_alt_names.push(SanType::URI(
        Ia5String::try_from(spiffe_uri(spec))
            .map_err(|error| PkiError::InvalidInput(format!("invalid URI SAN: {error}")))?,
    ));
    params.not_before = OffsetDateTime::now_utc() - Duration::seconds(CLOCK_SKEW_SECONDS);
    params.not_after = OffsetDateTime::now_utc() + Duration::days(NODE_CERTIFICATE_DAYS);
    params.serial_number = Some(random_serial());
    Ok(params)
}

fn restore_ca_certificate(ca: &CaMaterial, key: &KeyPair) -> Result<rcgen::Certificate, PkiError> {
    Ok(CertificateParams::from_ca_cert_pem(&ca.certificate_pem)?.self_signed(key)?)
}

fn random_serial() -> SerialNumber {
    let mut value = rand::random::<u128>();
    value |= 1;
    SerialNumber::from_slice(&value.to_be_bytes())
}

fn offset_datetime(unix_timestamp: i64) -> Result<OffsetDateTime, PkiError> {
    OffsetDateTime::from_unix_timestamp(unix_timestamp)
        .map_err(|error| PkiError::InvalidInput(format!("invalid timestamp: {error}")))
}

fn spiffe_uri(spec: &NodeRequestSpec) -> String {
    format!(
        "spiffe://rcaster/{}/{}/{}",
        spec.cluster_id,
        spec.role.as_str(),
        spec.caster_id
    )
}

fn parse_spiffe_uri(uri: &str) -> Result<(String, NodeRole, String), PkiError> {
    let rest = uri
        .strip_prefix("spiffe://rcaster/")
        .ok_or_else(|| PkiError::Certificate("unsupported SPIFFE trust domain".to_owned()))?;
    let mut parts = rest.split('/');
    let cluster_id = parts.next().unwrap_or_default();
    let role = match parts.next().unwrap_or_default() {
        "core" => NodeRole::Core,
        "edge" => NodeRole::Edge,
        _ => return Err(PkiError::Certificate("invalid node role".to_owned())),
    };
    let caster_id = parts.next().unwrap_or_default();
    if cluster_id.is_empty() || caster_id.is_empty() || parts.next().is_some() {
        return Err(PkiError::Certificate("invalid RCaster URI SAN".to_owned()));
    }
    Ok((cluster_id.to_owned(), role, caster_id.to_owned()))
}

fn validate_spec(spec: &NodeRequestSpec) -> Result<(), PkiError> {
    validate_segment("cluster_id", &spec.cluster_id)?;
    validate_segment("caster_id", &spec.caster_id)?;
    if spec.hostnames.is_empty() && spec.ips.is_empty() {
        return Err(PkiError::InvalidInput(
            "node request requires at least one hostname or IP".to_owned(),
        ));
    }
    if spec.hostnames.iter().any(|host| host.trim().is_empty()) {
        return Err(PkiError::InvalidInput(
            "hostnames must not be empty".to_owned(),
        ));
    }
    Ok(())
}

fn validate_segment(name: &str, value: &str) -> Result<(), PkiError> {
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(PkiError::InvalidInput(format!(
            "{name} contains unsafe characters"
        )));
    }
    Ok(())
}

fn certificate_fingerprint(pem: &str) -> Result<String, PkiError> {
    let der = pem_contents(pem)?;
    Ok(hex(&Sha256::digest(der)))
}

pub fn certificate_fingerprint_pem(pem: &str) -> Result<String, PkiError> {
    certificate_fingerprint(pem)
}

pub fn trust_bundle_matches_pin(trust_bundle_pem: &str, pin: &str) -> Result<bool, PkiError> {
    let expected = pin
        .trim()
        .strip_prefix("sha256:")
        .unwrap_or(pin.trim())
        .to_ascii_lowercase();
    for der in pem_chain(trust_bundle_pem)? {
        if hex(&Sha256::digest(&der)) == expected {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn root_certificate_from_trust_bundle(trust_bundle_pem: &str) -> Result<String, PkiError> {
    let start = trust_bundle_pem
        .rfind("-----BEGIN CERTIFICATE-----")
        .ok_or_else(|| PkiError::Certificate("trust bundle contains no certificate".to_owned()))?;
    let end_marker = "-----END CERTIFICATE-----";
    let end = trust_bundle_pem[start..]
        .find(end_marker)
        .map(|offset| start + offset + end_marker.len())
        .ok_or_else(|| PkiError::Certificate("trust bundle certificate is truncated".to_owned()))?;
    Ok(format!("{}\n", trust_bundle_pem[start..end].trim()))
}

pub fn verify_certificate_signed_by_trust_bundle(
    certificate_pem: &str,
    trust_bundle_pem: &str,
) -> Result<bool, PkiError> {
    let der = pem_contents(certificate_pem)?;
    let (_, certificate) = X509Certificate::from_der(&der)
        .map_err(|error| PkiError::Certificate(error.to_string()))?;
    for issuer_der in pem_chain(trust_bundle_pem)? {
        let (_, issuer) = X509Certificate::from_der(&issuer_der)
            .map_err(|error| PkiError::Certificate(error.to_string()))?;
        if certificate.tbs_certificate.issuer == issuer.tbs_certificate.subject
            && certificate
                .verify_signature(Some(&issuer.tbs_certificate.subject_pki))
                .is_ok()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn combine_trust_bundles(
    current_bundle_pem: &str,
    new_ca_chain_pem: &str,
) -> Result<String, PkiError> {
    let root = root_certificate_from_trust_bundle(current_bundle_pem)?;
    let mut certificates = pem_chain_blocks(new_ca_chain_pem);
    for certificate in pem_chain_blocks(current_bundle_pem) {
        if !certificates.contains(&certificate) {
            certificates.push(certificate);
        }
    }
    let root = root.trim();
    certificates.retain(|certificate| certificate.trim() != root);
    certificates.push(root.to_owned());
    Ok(format!("{}\n", certificates.join("\n")))
}

fn certificate_serial_number(pem: &str) -> Result<String, PkiError> {
    let der = pem_contents(pem)?;
    let (_, certificate) = X509Certificate::from_der(&der)
        .map_err(|error| PkiError::Certificate(error.to_string()))?;
    Ok(certificate.tbs_certificate.raw_serial_as_string())
}

fn pem_contents(pem: &str) -> Result<Vec<u8>, PkiError> {
    let (_, pem) = x509_parser::pem::parse_x509_pem(pem.as_bytes())
        .map_err(|error| PkiError::Certificate(error.to_string()))?;
    Ok(pem.contents)
}

fn pem_chain(pem: &str) -> Result<Vec<Vec<u8>>, PkiError> {
    let mut remaining = pem.as_bytes();
    let mut chain = Vec::new();
    while let Ok((rest, parsed)) = x509_parser::pem::parse_x509_pem(remaining) {
        chain.push(parsed.contents);
        if rest.len() == remaining.len() {
            break;
        }
        remaining = rest;
    }
    if chain.is_empty() {
        return Err(PkiError::Certificate(
            "certificate chain contains no certificates".to_owned(),
        ));
    }
    Ok(chain)
}

fn pem_chain_blocks(pem: &str) -> Vec<String> {
    let mut blocks = Vec::new();
    let mut remaining = pem;
    while let Some(start) = remaining.find("-----BEGIN CERTIFICATE-----") {
        let Some(relative_end) = remaining[start..].find("-----END CERTIFICATE-----") else {
            break;
        };
        let end = start + relative_end + "-----END CERTIFICATE-----".len();
        blocks.push(remaining[start..end].trim().to_owned());
        remaining = &remaining[end..];
    }
    blocks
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
