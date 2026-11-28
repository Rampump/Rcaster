use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MaterialVersion {
    pub id: String,
    pub directory: PathBuf,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedMaterial {
    pub version: MaterialVersion,
    pub previous: Option<MaterialVersion>,
}

#[derive(Clone, Debug)]
pub struct CertificateMaterialManager {
    root: PathBuf,
}

impl CertificateMaterialManager {
    pub fn new(root: impl Into<PathBuf>) -> io::Result<Self> {
        let root = root.into();
        fs::create_dir_all(root.join("versions"))?;
        set_directory_permissions(&root)?;
        set_directory_permissions(&root.join("versions"))?;
        Ok(Self { root })
    }

    pub fn current(&self) -> io::Result<MaterialVersion> {
        let id = read_current_id(&self.root)?;
        validate_version_id(&id)?;
        let directory = self.root.join("versions").join(&id);
        for name in ["node.crt", "node.key", "node-chain.pem"] {
            if !directory.join(name).is_file() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("current certificate version is incomplete: missing {name}"),
                ));
            }
        }
        Ok(MaterialVersion { id, directory })
    }

    pub fn current_stable_dir(&self) -> io::Result<PathBuf> {
        let _current = self.current()?;
        #[cfg(unix)]
        {
            Ok(self.root.join("CURRENT"))
        }
        #[cfg(not(unix))]
        {
            Ok(_current.directory)
        }
    }

    pub fn stage(
        &self,
        id: &str,
        certificate: &[u8],
        private_key: &[u8],
        chain: &[u8],
    ) -> io::Result<StagedMaterial> {
        validate_version_id(id)?;
        let versions = self.root.join("versions");
        let destination = versions.join(id);
        if destination.exists() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("certificate version already exists: {id}"),
            ));
        }
        let temporary = versions.join(format!(
            ".stage-{}-{}-{}",
            std::process::id(),
            unix_time_nanos(),
            NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&temporary)?;
        set_directory_permissions(&temporary)?;
        let result: io::Result<()> = (|| {
            write_file(&temporary.join("node.crt"), certificate, false)?;
            write_file(&temporary.join("node.key"), private_key, true)?;
            write_file(&temporary.join("node-chain.pem"), chain, false)?;
            sync_directory(&temporary)?;
            fs::rename(&temporary, &destination)?;
            sync_directory(&versions)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_dir_all(&temporary);
        }
        result?;
        Ok(StagedMaterial {
            version: MaterialVersion {
                id: id.to_owned(),
                directory: destination,
            },
            previous: self.current().ok(),
        })
    }

    pub fn activate(&self, staged: &StagedMaterial) -> io::Result<()> {
        self.switch_to(&staged.version.id)
    }

    pub fn rollback(&self, staged: &StagedMaterial) -> io::Result<()> {
        let Some(previous) = &staged.previous else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "no previous certificate version to restore",
            ));
        };
        self.switch_to(&previous.id)
    }

    fn switch_to(&self, id: &str) -> io::Result<()> {
        validate_version_id(id)?;
        let version = self.root.join("versions").join(id);
        if !version.join("node.crt").is_file()
            || !version.join("node.key").is_file()
            || !version.join("node-chain.pem").is_file()
        {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "certificate version is incomplete",
            ));
        }
        write_current_id(&self.root, id)
    }
}

fn write_file(path: &Path, contents: &[u8], private: bool) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    let mut file = options.open(path)?;
    file.write_all(contents)?;
    file.sync_all()?;
    if private {
        set_private_file_permissions(path)?;
    }
    Ok(())
}

fn read_current_id(root: &Path) -> io::Result<String> {
    #[cfg(unix)]
    {
        let target = fs::read_link(root.join("CURRENT"))?;
        target
            .file_name()
            .and_then(|name| name.to_str())
            .map(str::to_owned)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid CURRENT target"))
    }
    #[cfg(not(unix))]
    {
        fs::read_to_string(root.join("CURRENT")).map(|value| value.trim().to_owned())
    }
}

fn write_current_id(root: &Path, id: &str) -> io::Result<()> {
    let temporary = root.join(format!(
        ".CURRENT-{}-{}-{}",
        std::process::id(),
        unix_time_nanos(),
        NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed)
    ));
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(Path::new("versions").join(id), &temporary)?;
        fs::rename(&temporary, root.join("CURRENT"))?;
    }
    #[cfg(not(unix))]
    {
        let mut file = File::create(&temporary)?;
        writeln!(file, "{id}")?;
        file.sync_all()?;
        let current = root.join("CURRENT");
        if current.exists() {
            fs::remove_file(&current)?;
        }
        fs::rename(&temporary, current)?;
    }
    sync_directory(root)?;
    Ok(())
}

fn validate_version_id(id: &str) -> io::Result<()> {
    if id.is_empty()
        || id == "."
        || id == ".."
        || id
            .bytes()
            .any(|byte| !(byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "certificate version id contains unsafe characters",
        ));
    }
    Ok(())
}

fn unix_time_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

#[cfg(unix)]
fn set_directory_permissions(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn set_directory_permissions(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn set_private_file_permissions(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
}

#[cfg(not(unix))]
fn set_private_file_permissions(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

#[cfg(not(unix))]
fn sync_directory(_path: &Path) -> io::Result<()> {
    Ok(())
}
