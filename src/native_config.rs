use crate::daemon::DaemonConfig;
use anyhow::{Result, ensure};
use fs2::FileExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};

pub const APPLY_MODE: &str = "hot_reload";
pub const APPLY_TRIGGER: &str = "SIGHUP or POST /api/v1/config/reload";
pub const APPLY_SCOPE: &str =
    "new workers immediately; in-flight transfers keep started parameters";

fn parent(p: &Path) -> Result<&Path> {
    ensure!(p.is_absolute(), "absolute path required");
    let d = p
        .parent()
        .ok_or_else(|| anyhow::anyhow!("missing parent"))?;
    let m = fs::symlink_metadata(d)?;
    ensure!(
        m.is_dir() && m.uid() == rustix::process::geteuid().as_raw() && m.mode() & 0o077 == 0,
        "private directory required"
    );
    ensure!(fs::canonicalize(d)? == d, "canonical directory required");
    Ok(d)
}
fn private(f: &File) -> Result<()> {
    let m = f.metadata()?;
    ensure!(
        m.is_file()
            && m.nlink() == 1
            && m.uid() == rustix::process::geteuid().as_raw()
            && m.mode() & 0o077 == 0,
        "unsafe file"
    );
    Ok(())
}
pub(crate) fn read(p: &Path) -> Result<(DaemonConfig, Vec<u8>)> {
    parent(p)?;
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(p)?;
    private(&f)?;
    let mut bytes = Vec::new();
    f.take(65537).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= 65536, "config too large");
    let c: DaemonConfig = serde_json::from_slice(&bytes)?;
    c.validate()?;
    Ok((c, bytes))
}
fn rev(b: &[u8]) -> String {
    Sha256::digest(b)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<Vec<_>>()
        .join("")
}
pub fn show(p: &Path) -> Result<Value> {
    let (c, b) = read(p)?;
    Ok(json!({"schema_version":1,"revision":rev(&b),"config":c}))
}
pub fn validate(p: &Path) -> Result<Value> {
    let (_, b) = read(p)?;
    Ok(json!({"schema_version":1,"valid":true,"revision":rev(&b)}))
}
pub fn schema() -> Value {
    json!({"schema_version":1,"defaults":DaemonConfig::default(),"parameters":{
    "concurrency":{"min":1,"max":16},"segment_parallel":{"min":1,"max":16},
    "lease_seconds":{"min":30,"max":3600},"transfer_timeout_seconds":{"min":1,"max":86400},
    "poll_millis":{"min":100,"max":10000},"recovery_interval_seconds":{"min":1,"max":300},
    "shutdown_timeout_seconds":{"min":1,"max":300},"max_attempts":{"min":1,"max":20},
    "resources.adaptive":{"type":"boolean"},"resources.memory_guard":{"type":"boolean"},
    "resources.min_free_bytes":{"min":0},"resources.max_load_per_cpu":{"min":0.1,"max":4.0},
    "resources.growth_ticks":{"min":1,"max":120}},
    "constraints":["concurrency * segment_parallel <= 64"],
    "apply_mode":APPLY_MODE,"apply_trigger":APPLY_TRIGGER,"apply_scope":APPLY_SCOPE,
    "restart_required":false})
}
pub fn set(p: &Path, key: &str, value: Value, expected: &str) -> Result<Value> {
    let d = parent(p)?;
    ensure!(
        schema()["parameters"].get(key).is_some(),
        "unknown parameter"
    );
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(d.join(".fetchd-config.lock"))?;
    private(&lock)?;
    FileExt::try_lock_exclusive(&lock)?;
    let (c, bytes) = read(p)?;
    let before = rev(&bytes);
    ensure!(before == expected, "revision conflict");
    let mut doc = serde_json::to_value(c)?;
    if let Some((s, k)) = key.split_once('.') {
        doc[s][k] = value;
    } else {
        doc[key] = value;
    }
    let next: DaemonConfig = serde_json::from_value(doc)?;
    next.validate()?;
    let data = serde_json::to_vec_pretty(&next)?;
    let id = uuid::Uuid::new_v4();
    let backup = d.join(format!("{}{id}", backup_prefix(p)?));
    let tmp = d.join(format!(".fetchd-tmp-{id}"));
    let result = (|| -> Result<()> {
        for (path, content) in [(&backup, &bytes), (&tmp, &data)] {
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)?;
            f.write_all(content)?;
            f.sync_all()?;
        }
        File::open(d)?.sync_all()?;
        ensure!(rev(&read(p)?.1) == before, "revision conflict");
        fs::rename(&tmp, p)?;
        Ok(())
    })();
    if let Err(e) = result {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    let durable = File::open(d).and_then(|f| f.sync_all()).is_ok();
    Ok(
        json!({"schema_version":1,"revision":rev(&data),"previous_revision":before,
        "backup":backup.file_name().and_then(|n| n.to_str()).ok_or_else(|| anyhow::anyhow!("invalid backup name"))?,"durable":durable,"config":next,"apply_mode":APPLY_MODE,"apply_trigger":APPLY_TRIGGER,"apply_scope":APPLY_SCOPE,
        "restart_required":false}),
    )
}

fn backup_prefix(p: &Path) -> Result<String> {
    let name = p
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| anyhow::anyhow!("invalid name"))?;
    Ok(format!(".fetchd-backup-{}-", rev(name.as_bytes())))
}
pub fn history(p: &Path) -> Result<Value> {
    let d = parent(p)?;
    let (_, current) = read(p)?;
    let prefix = backup_prefix(p)?;
    let mut entries = Vec::new();
    for entry in fs::read_dir(d)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(id) = name.strip_prefix(&prefix) else {
            continue;
        };
        if uuid::Uuid::parse_str(id).is_err() {
            continue;
        }
        let Ok((_, bytes)) = read(&entry.path()) else {
            continue;
        };
        let modified = entry
            .metadata()?
            .modified()?
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis();
        entries.push(json!({"id":id,"revision":rev(&bytes),"modified_unix_ms":modified}));
        ensure!(entries.len() <= 4096, "history limit exceeded");
    }
    entries.sort_by_key(|e| std::cmp::Reverse(e["modified_unix_ms"].as_u64().unwrap_or(0)));
    Ok(json!({"schema_version":1,"current_revision":rev(&current),"entries":entries}))
}
pub fn rollback(p: &Path, id: &str, expected: &str) -> Result<Value> {
    let d = parent(p)?;
    let id = uuid::Uuid::parse_str(id)?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(d.join(".fetchd-config.lock"))?;
    private(&lock)?;
    FileExt::try_lock_exclusive(&lock)?;
    let (_, current) = read(p)?;
    let before = rev(&current);
    ensure!(before == expected, "revision conflict");
    let prefix = backup_prefix(p)?;
    let (config, bytes) = read(&d.join(format!("{prefix}{id}")))?;
    let after = rev(&bytes);
    if before == after {
        return Ok(json!({"schema_version":1,"changed":false,"revision":before}));
    }
    let tx = uuid::Uuid::new_v4();
    let saved = d.join(format!("{prefix}{tx}"));
    let tmp = d.join(format!(".fetchd-tmp-{tx}"));
    let result = (|| -> Result<()> {
        for (path, data) in [(&saved, &current), (&tmp, &bytes)] {
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)?;
            f.write_all(data)?;
            f.sync_all()?;
        }
        File::open(d)?.sync_all()?;
        ensure!(rev(&read(p)?.1) == before, "revision conflict");
        fs::rename(&tmp, p)?;
        Ok(())
    })();
    if let Err(e) = result {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    let durable = File::open(d).and_then(|f| f.sync_all()).is_ok();
    Ok(
        json!({"schema_version":1,"changed":true,"revision":after,"previous_revision":before,
        "backup_id":tx,"durable":durable,"config":config,"apply_mode":APPLY_MODE,"apply_trigger":APPLY_TRIGGER,"apply_scope":APPLY_SCOPE,
        "restart_required":false}),
    )
}
pub fn load_runtime(path: &Path) -> Result<(DaemonConfig, String)> {
    let (config, bytes) = read(path)?;
    Ok((config, rev(&bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    fn fixture() -> Result<(tempfile::TempDir, std::path::PathBuf)> {
        let d = tempfile::tempdir()?;
        fs::set_permissions(d.path(), fs::Permissions::from_mode(0o700))?;
        let p = d.path().canonicalize()?.join("config.json");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&p)?
            .write_all(b"{}")?;
        Ok((d, p))
    }
    #[test]
    fn exact_rollback() -> Result<()> {
        let (_d, p) = fixture()?;
        let r = show(&p)?["revision"].as_str().unwrap().to_owned();
        let next = set(&p, "concurrency", json!(8), &r)?;
        let current = next["revision"].as_str().unwrap();
        let list = history(&p)?;
        let id = list["entries"][0]["id"].as_str().unwrap();
        assert_eq!(list["entries"][0]["revision"], r);
        assert!(rollback(&p, id, &r).is_err());
        assert_eq!(rollback(&p, id, current)?["revision"], r);
        assert_eq!(fs::read(&p)?, b"{}");
        assert_eq!(history(&p)?["entries"].as_array().unwrap().len(), 2);
        Ok(())
    }
    #[test]
    fn invalid_changes() -> Result<()> {
        let (_d, p) = fixture()?;
        let r = show(&p)?["revision"].as_str().unwrap().to_owned();
        for (k, v) in [
            ("unknown", json!(1)),
            ("concurrency", json!(17)),
            ("resources.adaptive", json!(1)),
        ] {
            assert!(set(&p, k, v, &r).is_err());
            assert_eq!(fs::read(&p)?, b"{}");
        }
        assert!(rollback(&p, "../config.json", &r).is_err());
        Ok(())
    }
    #[test]
    fn isolated_history() -> Result<()> {
        let (_d, p) = fixture()?;
        let other = p.with_file_name("other.json");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&other)?
            .write_all(b"{}")?;
        let r = show(&p)?["revision"].as_str().unwrap().to_owned();
        set(&p, "concurrency", json!(8), &r)?;
        let list = history(&p)?;
        let id = list["entries"][0]["id"].as_str().unwrap();
        assert_eq!(history(&other)?["entries"].as_array().unwrap().len(), 0);
        assert!(rollback(&other, id, &r).is_err());
        Ok(())
    }
    #[test]
    fn permissions_and_lock() -> Result<()> {
        let (_d, p) = fixture()?;
        let r = show(&p)?["revision"].as_str().unwrap().to_owned();
        fs::set_permissions(&p, fs::Permissions::from_mode(0o644))?;
        assert!(show(&p).is_err());
        fs::set_permissions(&p, fs::Permissions::from_mode(0o600))?;
        let link = p.with_extension("link");
        std::os::unix::fs::symlink(&p, &link)?;
        assert!(show(&link).is_err());
        let lock = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(p.parent().unwrap().join(".fetchd-config.lock"))?;
        FileExt::try_lock_exclusive(&lock)?;
        assert!(set(&p, "concurrency", json!(8), &r).is_err());
        Ok(())
    }
}
