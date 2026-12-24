use crate::{source::Source, transport};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};
#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub files: Vec<Entry>,
}
#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub source: Source,
    pub destination: String,
    pub sha256: String,
    pub size: u64,
}
impl Manifest {
    pub fn load(path: &Path) -> Result<Self> {
        use std::io::Read;
        use std::os::unix::fs::OpenOptionsExt;
        let f = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(
                (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32,
            )
            .open(path)?;
        ensure!(f.metadata()?.is_file(), "manifest must be regular file");
        let mut bytes = Vec::new();
        f.take(1048577).read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= 1048576, "manifest too large");
        let m: Self = serde_json::from_slice(&bytes)?;
        m.validate()?;
        Ok(m)
    }
    pub fn validate(&self) -> Result<u64> {
        ensure!(
            !self.files.is_empty() && self.files.len() <= 4096,
            "invalid manifest count"
        );
        let mut names = HashSet::new();
        let mut total = 0u64;
        for e in &self.files {
            let n = &e.destination;
            ensure!(
                !n.is_empty()
                    && n.len() < 200
                    && !n.starts_with('.')
                    && !n.ends_with(".part")
                    && !n.ends_with(".lock")
                    && !n.contains(".bad-")
                    && n.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_')),
                "invalid destination"
            );
            ensure!(
                names.insert(n.to_ascii_lowercase()),
                "duplicate destination"
            );
            ensure!(
                e.sha256.len() == 64 && e.sha256.bytes().all(|b| b.is_ascii_hexdigit()),
                "invalid SHA256"
            );
            e.source.resolve()?;
            total = total
                .checked_add(e.size)
                .context("manifest size overflow")?;
        }
        Ok(total)
    }
    pub async fn run(self, root: PathBuf, parallel: usize, retries: u32) -> Result<()> {
        self.validate()?;
        ensure!(
            (1..=16).contains(&parallel) && (1..=20).contains(&retries),
            "invalid batch limits"
        );
        let root = std::fs::canonicalize(root)?;
        use std::os::unix::fs::MetadataExt;
        let m = std::fs::metadata(&root)?;
        ensure!(
            m.is_dir() && m.uid() == rustix::process::geteuid().as_raw() && m.mode() & 0o077 == 0,
            "batch root must be private and user-owned"
        );
        for e in &self.files {
            for suffix in ["", ".part", ".lock"] {
                match std::fs::symlink_metadata(root.join(format!("{}{suffix}", e.destination))) {
                    Ok(m) => ensure!(
                        m.is_file()
                            && m.nlink() == 1
                            && m.uid() == rustix::process::geteuid().as_raw(),
                        "unsafe existing file"
                    ),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        use futures_util::{StreamExt, stream};
        let results = stream::iter(self.files)
            .map(|e| {
                let root = root.clone();
                async move {
                    let url = e.source.resolve()?;
                    transport::download(
                        url.into(),
                        root.join(e.destination),
                        Some(e.sha256),
                        Some(e.size),
                        retries,
                    )
                    .await
                }
            })
            .buffer_unordered(parallel)
            .collect::<Vec<_>>()
            .await;
        let failures = results.iter().filter(|r| r.is_err()).count();
        ensure!(
            failures == 0,
            "batch failed: {failures}/{} files",
            results.len()
        );
        Ok(())
    }
}
