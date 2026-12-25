use crate::queue::Queue;
use anyhow::{Result, ensure};
use fs2::FileExt;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, OpenOptions},
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

#[derive(Debug, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    pub expired: usize,
    pub requeued: usize,
    pub completed: usize,
    pub failed: usize,
    pub locked: usize,
    pub deferred: usize,
}

fn lock_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".lock");
    PathBuf::from(name)
}

fn verify_final(path: &Path, expected: &str, size: Option<i64>) -> Result<i64> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(path)?;
    let before = file.metadata()?;
    ensure!(before.is_file(), "not a regular file");
    let length = i64::try_from(before.len())?;
    ensure!(size.is_none_or(|n| n == length), "size mismatch");
    let mut hash = Sha256::new();
    let mut buffer = vec![0_u8; 1024 * 1024];
    let mut remaining = before.len();
    while remaining > 0 {
        let limit = remaining.min(buffer.len() as u64) as usize;
        let n = file.read(&mut buffer[..limit])?;
        ensure!(n > 0, "file truncated during verification");
        hash.update(&buffer[..n]);
        remaining -= n as u64;
    }
    let after = file.metadata()?;
    let current = fs::symlink_metadata(path)?;
    ensure!(current.is_file(), "destination changed");
    for meta in [&after, &current] {
        ensure!(
            meta.dev() == before.dev()
                && meta.ino() == before.ino()
                && meta.len() == before.len()
                && meta.mtime() == before.mtime()
                && meta.mtime_nsec() == before.mtime_nsec()
                && meta.ctime() == before.ctime()
                && meta.ctime_nsec() == before.ctime_nsec(),
            "file changed during verification"
        );
    }
    ensure!(
        hex::encode(hash.finalize()).eq_ignore_ascii_case(expected),
        "SHA256 mismatch"
    );
    Ok(length)
}

pub fn recover(database: &Path, max_attempts: i64) -> Result<RecoveryReport> {
    ensure!(
        (1..=20).contains(&max_attempts),
        "invalid recovery attempt limit"
    );
    let mut queue = if database.exists() {
        Queue::open_existing(database)?
    } else {
        Queue::open(database)?
    };
    let mut report = RecoveryReport {
        expired: queue.recover_expired()?,
        ..RecoveryReport::default()
    };
    for job in queue.recovering()? {
        if job.state != "RECOVERING" {
            continue;
        }
        let destination = PathBuf::from(&job.destination);
        let Some(parent) = destination.parent() else {
            report.deferred += 1;
            continue;
        };
        if !parent.is_dir() {
            report.deferred += 1;
            continue;
        }
        let lock = match OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(
                (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32,
            )
            .open(lock_path(&destination))
        {
            Ok(file) => file,
            Err(_) => {
                report.deferred += 1;
                continue;
            }
        };
        let meta = lock.metadata()?;
        if !meta.is_file() || meta.nlink() != 1 || meta.uid() != rustix::process::geteuid().as_raw()
        {
            report.deferred += 1;
            continue;
        }
        if FileExt::try_lock_exclusive(&lock).is_err() {
            report.locked += 1;
            continue;
        }
        if job.engine != "http" && crate::cleanup::browser_partial(&destination, &job.id).is_err() {
            report.deferred += 1;
            continue;
        }
        if queue.requested_control(&job.id)?.as_deref() == Some("cancel") {
            if crate::cleanup::partials(&destination).is_err() {
                report.deferred += 1;
                continue;
            }
            queue.cancel_recovered(&job.id)?;
            continue;
        }
        match fs::symlink_metadata(&destination) {
            Ok(meta) => {
                if !meta.file_type().is_file() {
                    report.deferred += 1;
                    continue;
                }
                let computed = queue.computed_digest(&job.id)?;
                let Some(sha) = job.sha256.as_deref().or(computed.as_deref()) else {
                    if queue.fail_recovered(&job.id, "Recovery: trusted checksum unavailable")? {
                        report.failed += 1;
                    }
                    continue;
                };
                match verify_final(&destination, sha, job.expected_size) {
                    Ok(size) => {
                        if queue.complete_recovered(&job.id, size)? {
                            report.completed += 1;
                        }
                    }
                    Err(e) => {
                        let reason = match e.to_string().as_str() {
                            "SHA256 mismatch" => Some("Recovery: SHA256 mismatch"),
                            "size mismatch" => Some("Recovery: size mismatch"),
                            _ => None,
                        };
                        if let Some(reason) = reason {
                            if queue.fail_recovered(&job.id, reason)? {
                                report.failed += 1;
                            }
                        } else {
                            report.deferred += 1;
                        }
                    }
                }
                continue;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => {
                report.deferred += 1;
                continue;
            }
        }
        if queue.requested_control(&job.id)?.as_deref() == Some("cancel") {
            if crate::cleanup::partials(&destination).is_err() {
                report.deferred += 1;
                continue;
            }
            queue.cancel_recovered(&job.id)?;
            continue;
        }
        if queue.requeue_recovered(&job.id, max_attempts)? {
            if job.attempts >= max_attempts {
                report.failed += 1;
            } else {
                report.requeued += 1;
            }
        }
        drop(lock);
    }
    Ok(report)
}
