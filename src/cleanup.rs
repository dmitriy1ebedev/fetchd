use anyhow::{Context, Result, ensure};
use fs2::FileExt;
use std::{
    fs::{self, File, OpenOptions},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};
fn suffix(dst: &Path, s: &str) -> PathBuf {
    let mut p = dst.as_os_str().to_os_string();
    p.push(s);
    p.into()
}
pub(crate) fn lock(dst: &Path) -> Result<File> {
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(suffix(dst, ".lock"))?;
    let m = f.metadata()?;
    ensure!(
        m.is_file() && m.nlink() == 1 && m.uid() == rustix::process::geteuid().as_raw(),
        "unsafe destination lock"
    );
    FileExt::try_lock_exclusive(&f)?;
    Ok(f)
}
pub(crate) fn partials(dst: &Path) -> Result<()> {
    let parent = dst.parent().context("missing parent")?;
    let m = fs::symlink_metadata(parent)?;
    ensure!(
        m.is_dir() && m.uid() == rustix::process::geteuid().as_raw() && m.mode() & 0o077 == 0,
        "unsafe cleanup directory"
    );
    for s in [".part", ".segments.part", ".segments.json"] {
        let p = suffix(dst, s);
        match fs::symlink_metadata(&p) {
            Ok(m) => {
                ensure!(
                    m.is_file() && m.nlink() == 1 && m.uid() == rustix::process::geteuid().as_raw(),
                    "unsafe partial"
                );
                fs::remove_file(p)?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    File::open(parent)?.sync_all()?;
    Ok(())
}

pub(crate) fn browser_stage(dst: &Path, id: &str) -> Result<PathBuf> {
    let id = uuid::Uuid::parse_str(id)?;
    let parent = dst.parent().context("missing parent")?;
    let m = fs::symlink_metadata(parent)?;
    ensure!(
        m.is_dir() && m.uid() == rustix::process::geteuid().as_raw() && m.mode() & 0o077 == 0,
        "unsafe browser directory"
    );
    Ok(parent.join(format!(".browser-{id}")))
}
pub(crate) fn browser_partial(dst: &Path, id: &str) -> Result<()> {
    let p = browser_stage(dst, id)?;
    match fs::symlink_metadata(&p) {
        Ok(m) => {
            ensure!(
                m.is_dir()
                    && m.uid() == rustix::process::geteuid().as_raw()
                    && m.mode() & 0o077 == 0,
                "unsafe browser stage"
            );
            fs::remove_dir_all(&p)?;
            File::open(p.parent().context("missing parent")?)?.sync_all()?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    Ok(())
}
