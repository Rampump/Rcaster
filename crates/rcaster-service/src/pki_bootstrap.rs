use std::{
    fmt, fs,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::pki::NodeRole;

#[derive(Clone, Debug, Deserialize, Serialize)]
struct BootstrapTokenFile {
    schema_version: u8,
    cluster_id: String,
    tokens: Vec<BootstrapTokenRecord>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct BootstrapTokenRecord {
    token_hash: String,
    caster_id: String,
    role: NodeRole,
    expires_at_unix_s: i64,
    used_at_unix_s: Option<i64>,
}

#[derive(Clone)]
pub struct BootstrapTokenStore {
    path: PathBuf,
    state: Arc<Mutex<BootstrapTokenFile>>,
}

#[derive(Debug)]
pub enum BootstrapTokenError {
    Io(io::Error),
    Json(serde_json::Error),
    Invalid(String),
    InvalidToken,
    Used,
    Expired,
}

impl fmt::Display for BootstrapTokenError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "bootstrap token I/O failed: {error}"),
            Self::Json(error) => write!(formatter, "bootstrap token JSON failed: {error}"),
            Self::Invalid(message) => write!(formatter, "invalid bootstrap token state: {message}"),
            Self::InvalidToken => formatter.write_str("bootstrap token is invalid"),
            Self::Used => formatter.write_str("bootstrap token has already been used"),
            Self::Expired => formatter.write_str("bootstrap token has expired"),
        }
    }
}

impl std::error::Error for BootstrapTokenError {}

impl From<io::Error> for BootstrapTokenError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<serde_json::Error> for BootstrapTokenError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

impl BootstrapTokenStore {
    pub fn create(
        path: impl Into<PathBuf>,
        cluster_id: &str,
        caster_ids: &[String],
        expires_at_unix_s: i64,
    ) -> Result<(Self, Vec<(String, String)>), BootstrapTokenError> {
        if cluster_id.is_empty() || caster_ids.is_empty() {
            return Err(BootstrapTokenError::Invalid(
                "cluster and at least one caster are required".to_owned(),
            ));
        }
        let mut plaintext = Vec::new();
        let mut records = Vec::new();
        for caster_id in caster_ids {
            let token = random_token();
            records.push(BootstrapTokenRecord {
                token_hash: secret_hash(&token),
                caster_id: caster_id.clone(),
                role: NodeRole::Core,
                expires_at_unix_s,
                used_at_unix_s: None,
            });
            plaintext.push((caster_id.clone(), token));
        }
        let file = BootstrapTokenFile {
            schema_version: 1,
            cluster_id: cluster_id.to_owned(),
            tokens: records,
        };
        let path = path.into();
        write_store(&path, &file)?;
        Ok((
            Self {
                path,
                state: Arc::new(Mutex::new(file)),
            },
            plaintext,
        ))
    }

    pub fn load(path: impl Into<PathBuf>) -> Result<Self, BootstrapTokenError> {
        let path = path.into();
        let file = serde_json::from_slice(&fs::read(&path)?)?;
        Ok(Self {
            path,
            state: Arc::new(Mutex::new(file)),
        })
    }

    pub fn consume(
        &self,
        cluster_id: &str,
        caster_id: &str,
        token: &str,
        now_unix_s: i64,
    ) -> Result<(), BootstrapTokenError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.cluster_id != cluster_id {
            return Err(BootstrapTokenError::InvalidToken);
        }
        let hash = secret_hash(token);
        let Some(record) = state.tokens.iter_mut().find(|record| {
            record.caster_id == caster_id
                && record.role == NodeRole::Core
                && bool::from(record.token_hash.as_bytes().ct_eq(hash.as_bytes()))
        }) else {
            return Err(BootstrapTokenError::InvalidToken);
        };
        if record.used_at_unix_s.is_some() {
            return Err(BootstrapTokenError::Used);
        }
        if now_unix_s >= record.expires_at_unix_s {
            return Err(BootstrapTokenError::Expired);
        }
        record.used_at_unix_s = Some(now_unix_s);
        write_store(&self.path, &state)?;
        Ok(())
    }

    pub fn all_used(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .tokens
            .iter()
            .all(|record| record.used_at_unix_s.is_some())
    }
}

pub fn write_token_file(path: &Path, token: &str) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension(format!(
        "tmp-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    writeln!(file, "{token}")?;
    file.sync_all()?;
    set_private_permissions(&temporary)?;
    fs::rename(&temporary, path)?;
    Ok(())
}

fn write_store(path: &Path, state: &BootstrapTokenFile) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension(format!(
        "tmp-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    file.write_all(
        &serde_json::to_vec_pretty(state).map_err(|error| io::Error::other(error.to_string()))?,
    )?;
    file.sync_all()?;
    set_private_permissions(&temporary)?;
    fs::rename(&temporary, path)?;
    Ok(())
}

fn random_token() -> String {
    let mut bytes = [0_u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    hex(&bytes)
}

fn secret_hash(secret: &str) -> String {
    hex(&Sha256::digest(secret.as_bytes()))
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

#[cfg(unix)]
fn set_private_permissions(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
}

#[cfg(not(unix))]
fn set_private_permissions(_path: &Path) -> io::Result<()> {
    Ok(())
}
