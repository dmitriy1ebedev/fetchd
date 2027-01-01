//! Tracker account sessions (cookie files) for authenticated .torrent fetch.
//!
//! Owner-supplied Netscape cookie files only; fetchd never handles passwords
//! or automates login (see docs/tracker-accounts.md and ROADMAP Auth Broker
//! policy: no authentication or anti-bot bypass).

use anyhow::{Result, ensure};
use std::path::Path;

/// Max cookie file size; sessions are small, this guards against abuse.
pub const MAX_COOKIE_FILE_BYTES: u64 = 256 * 1024;

/// Initial site allowlist: site -> allowed hosts. Mirror domains change
/// frequently; verify live before first real use (docs/tracker-accounts.md).
pub fn site_hosts(site: &str) -> Option<&'static [&'static str]> {
    match site {
        "rutracker" => Some(&["rutracker.org", "rust-tracker.com", "rutracker.net"]),
        "rutor" => Some(&["rutor.info", "rutor.re", "rutor.org"]),
        "rustorka" => Some(&["rustorka.com"]),
        "nnmclub" => Some(&["nnm-club.me", "nnmclub.to"]),
        _ => None,
    }
}

/// Validate a site identifier used for file naming and allowlist lookup.
pub fn valid_site(site: &str) -> bool {
    !site.is_empty()
        && site.len() <= 64
        && site
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Cookie file path for a site inside the daemon state dir.
pub fn cookie_path(state_dir: &Path, site: &str) -> Result<std::path::PathBuf> {
    ensure!(valid_site(site), "invalid site name");
    Ok(state_dir.join("accounts").join(format!("{site}.cookies")))
}

/// Same hardening as the token file: regular file, 0600-class permissions,
/// single hard link, bounded size. Never log file contents.
pub fn validate_cookie_file(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let meta = std::fs::symlink_metadata(path)?;
        ensure!(meta.is_file(), "cookie file is not a regular file");
        ensure!(meta.len() <= MAX_COOKIE_FILE_BYTES, "cookie file too large");
        ensure!(meta.len() > 0, "cookie file is empty");
        let mode = meta.permissions().mode();
        ensure!(
            mode & 0o077 == 0,
            "cookie file permissions too open: {:o}",
            mode & 0o777
        );
        ensure!(meta.nlink() == 1, "cookie file has extra hard links");
    }
    #[cfg(not(unix))]
    {
        let meta = std::fs::symlink_metadata(path)?;
        ensure!(meta.is_file(), "cookie file is not a regular file");
        ensure!(meta.len() <= MAX_COOKIE_FILE_BYTES, "cookie file too large");
        ensure!(meta.len() > 0, "cookie file is empty");
    }
    Ok(())
}

/// Install a cookie file for a site: copy into the state dir with strict
/// permissions, then re-validate. The source file is left untouched.
pub fn install_cookie_file(state_dir: &Path, site: &str, source: &Path) -> Result<()> {
    validate_cookie_file(source)?;
    let dst = cookie_path(state_dir, site)?;
    if let Some(parent) = dst.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::copy(source, &dst)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o600))?;
    }
    validate_cookie_file(&dst)
}

/// Sites that currently have a usable, validated cookie file.
pub fn installed_sites(state_dir: &Path) -> Vec<String> {
    let Ok(rd) = std::fs::read_dir(state_dir.join("accounts")) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in rd.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let Some(site) = name.strip_suffix(".cookies") else {
            continue;
        };
        if valid_site(site) && validate_cookie_file(&entry.path()).is_ok() {
            out.push(site.to_owned());
        }
    }
    out.sort();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn site_allowlist_and_validation() {
        assert!(site_hosts("rutracker").is_some());
        assert!(site_hosts("nope").is_none());
        assert!(valid_site("rutracker"));
        assert!(!valid_site("../etc"));
        assert!(!valid_site("ru tracker"));
        assert!(!valid_site(""));
        assert!(valid_site(&"a".repeat(64)));
        assert!(!valid_site(&"a".repeat(65)));
    }

    #[test]
    fn cookie_path_rejects_bad_site() {
        let dir = std::env::temp_dir().join("fetchd-accounts-test");
        assert!(cookie_path(&dir, "rutracker").is_ok());
        assert!(cookie_path(&dir, "bad/site").is_err());
    }

    #[test]
    fn install_enforces_permissions() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src.cookies");
        std::fs::write(&src, b"# Netscape HTTP Cookie File\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
        // Too-open source must be rejected.
        assert!(install_cookie_file(dir.path(), "rutracker", &src).is_err());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        install_cookie_file(dir.path(), "rutracker", &src).unwrap();
        let dst = dir.path().join("accounts/rutracker.cookies");
        assert!(dst.is_file());
        validate_cookie_file(&dst).unwrap();
        assert_eq!(installed_sites(dir.path()), vec!["rutracker".to_string()]);
        // Hard link must be rejected.
        let link = dir.path().join("accounts/hardlink.cookies");
        std::fs::hard_link(&dst, &link).unwrap();
        assert!(validate_cookie_file(&link).is_err());
        std::fs::remove_file(&link).unwrap();
    }
}
