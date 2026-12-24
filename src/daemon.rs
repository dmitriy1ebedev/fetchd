use anyhow::{Context, Result, ensure};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DaemonConfig {
    pub concurrency: usize,
    pub segment_parallel: usize,
    pub resources: crate::resources::ResourceConfig,
    pub lease_seconds: i64,
    pub transfer_timeout_seconds: u64,
    pub poll_millis: u64,
    pub recovery_interval_seconds: u64,
    pub shutdown_timeout_seconds: u64,
    pub max_attempts: i64,
}
impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            concurrency: 4,
            segment_parallel: 1,
            resources: Default::default(),
            lease_seconds: 60,
            transfer_timeout_seconds: 21600,
            poll_millis: 1000,
            recovery_interval_seconds: 15,
            shutdown_timeout_seconds: 30,
            max_attempts: 5,
        }
    }
}
impl DaemonConfig {
    pub fn validate(&self) -> Result<()> {
        self.resources.validate()?;
        ensure!(
            (1..=16).contains(&self.segment_parallel),
            "invalid segment parallelism"
        );
        ensure!(
            self.concurrency.saturating_mul(self.segment_parallel) <= 64,
            "connection budget exceeded"
        );
        ensure!((1..=16).contains(&self.concurrency), "invalid concurrency");
        ensure!(
            (30..=3600).contains(&self.lease_seconds),
            "invalid lease TTL"
        );
        ensure!(
            (1..=86400).contains(&self.transfer_timeout_seconds),
            "invalid transfer timeout"
        );
        ensure!(
            (100..=10000).contains(&self.poll_millis),
            "invalid polling interval"
        );
        ensure!(
            (1..=300).contains(&self.recovery_interval_seconds),
            "invalid recovery interval"
        );
        ensure!(
            (1..=300).contains(&self.shutdown_timeout_seconds),
            "invalid shutdown timeout"
        );
        ensure!(
            (1..=20).contains(&self.max_attempts),
            "invalid attempt limit"
        );
        Ok(())
    }
    pub fn load(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(
                (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32,
            )
            .open(path)?;
        let meta = file.metadata()?;
        ensure!(meta.is_file() && meta.len() <= 65536, "invalid config file");
        let config: Self = serde_json::from_reader(std::io::Read::take(file, 65537))?;
        config.validate()?;
        Ok(config)
    }
}
pub struct DaemonGuard {
    _file: File,
    state_dir: PathBuf,
}
impl DaemonGuard {
    pub fn acquire(state_dir: &Path) -> Result<Self> {
        ensure!(state_dir.is_absolute(), "state directory must be absolute");
        let meta = fs::symlink_metadata(state_dir)?;
        ensure!(
            meta.is_dir() && !meta.file_type().is_symlink(),
            "invalid state directory"
        );
        ensure!(
            meta.uid() == rustix::process::geteuid().as_raw(),
            "state owner mismatch"
        );
        ensure!(meta.mode() & 0o077 == 0, "state directory must be private");
        let state_dir = fs::canonicalize(state_dir)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(
                (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32,
            )
            .open(state_dir.join("daemon.lock"))?;
        let meta = file.metadata()?;
        ensure!(meta.is_file() && meta.nlink() == 1, "invalid lock file");
        ensure!(
            meta.uid() == rustix::process::geteuid().as_raw() && meta.mode() & 0o077 == 0,
            "unsafe lock permissions"
        );
        FileExt::try_lock_exclusive(&file).context("daemon already running or lock unavailable")?;
        Ok(Self {
            _file: file,
            state_dir,
        })
    }
    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }
    pub fn database(&self) -> PathBuf {
        self.state_dir.join("queue.sqlite3")
    }
}
