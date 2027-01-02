//! Torrent registry (startup restore).
//!
//! Owner 2027-01-02: after a daemon restart Lampa re-adds the same torrent
//! and fetchd re-checks the whole pack's hashes (28 s for a 70 GiB season),
//! so the owner waits for the episode list and first frames on every
//! restart. The registry persists every registered torrent's full `.torrent`
//! metainfo, and the daemon re-adds them at startup: re-adding from
//! metainfo bytes needs no metadata resolution — only the hash check over
//! the data already on disk.
//!
//! Storage: a single JSON file `<state_dir>/torrent_registry.json`:
//! ```json
//! {"entries": [{"hash": "...", "title": "...", "seed": false,
//!               "metainfo": "<base64 .torrent bytes>",
//!               "added_at": "2027-01-02T20:00:00Z"}]}
//! ```
//!
//! Lifecycle: entries are written on `register` (add/import/upload, magnet
//! after metadata resolution) and removed ONLY on explicit user intent —
//! `rem`/`drop` and `wipe`. Idle eviction keeps the entry: the whole point
//! is that a restart brings the torrent back without re-resolving.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// Same cap as `TorrentCore::add_metainfo`; metainfo is bencode metadata,
/// real files are kilobytes. Anything larger is not stored.
pub const MAX_METAINFO_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegistryEntry {
    /// Lowercase hex info hash (v1).
    pub hash: String,
    /// Display title override, as given at add time.
    #[serde(default)]
    pub title: Option<String>,
    /// Seed-mode torrents are restored with seeding semantics.
    #[serde(default)]
    pub seed: bool,
    /// Full `.torrent` metainfo, standard base64.
    pub metainfo: String,
    /// RFC3339-ish UTC timestamp of the add (ordering only).
    pub added_at: String,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct RegistryData {
    #[serde(default)]
    pub entries: Vec<RegistryEntry>,
}

pub fn registry_path(state_dir: &Path) -> PathBuf {
    state_dir.join("torrent_registry.json")
}

/// Load the registry; a missing or corrupt file simply starts empty.
pub fn load(path: &Path) -> RegistryData {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

fn save(path: &Path, data: &RegistryData) -> std::io::Result<()> {
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(data).unwrap_or_default())?;
    std::fs::rename(&tmp, path)
}

/// Append (or replace by hash) a registry entry.
pub fn record_add(path: &Path, entry: RegistryEntry) {
    let mut data = load(path);
    data.entries.retain(|e| e.hash != entry.hash);
    data.entries.push(entry);
    if let Err(e) = save(path, &data) {
        tracing::warn!(error = %e, "torrent registry: record save failed");
    }
}

/// Remove an entry by hash (explicit rem/drop; the torrent must not
/// resurrect on the next restart).
pub fn record_gone(path: &Path, hash: &str) {
    let mut data = load(path);
    let n = data.entries.len();
    data.entries.retain(|e| e.hash != hash);
    if data.entries.len() != n
        && let Err(e) = save(path, &data)
    {
        tracing::warn!(error = %e, "torrent registry: removal save failed");
    }
}

/// Remove all entries (wipe): the file is deleted so a corrupt/empty state
/// never re-adds anything at startup.
pub fn clear(path: &Path) {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => tracing::warn!(error = %e, "torrent registry: clear failed"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(hash: &str, metainfo: &str) -> RegistryEntry {
        RegistryEntry {
            hash: hash.into(),
            title: Some("Season 03".into()),
            seed: false,
            metainfo: metainfo.into(),
            added_at: crate::retention::now_stamp(),
        }
    }

    #[test]
    fn roundtrip_and_upsert() {
        let dir = tempfile::tempdir().unwrap();
        let path = registry_path(dir.path());
        assert!(load(&path).entries.is_empty());
        record_add(&path, entry("aa", "m1"));
        record_add(&path, entry("bb", "m2"));
        record_add(&path, entry("aa", "m1-new"));
        let data = load(&path);
        assert_eq!(data.entries.len(), 2, "upsert replaces by hash");
        let aa = data.entries.iter().find(|e| e.hash == "aa").unwrap();
        assert_eq!(aa.metainfo, "m1-new");
        assert_eq!(aa.title.as_deref(), Some("Season 03"));
    }

    #[test]
    fn record_gone_and_clear() {
        let dir = tempfile::tempdir().unwrap();
        let path = registry_path(dir.path());
        record_add(&path, entry("aa", "m1"));
        record_add(&path, entry("bb", "m2"));
        record_gone(&path, "aa");
        assert_eq!(load(&path).entries.len(), 1);
        clear(&path);
        assert!(!path.exists());
        assert!(load(&path).entries.is_empty());
        // clear of a missing file is a no-op, not an error path.
        clear(&path);
    }

    #[test]
    fn corrupt_file_starts_empty() {
        let dir = tempfile::tempdir().unwrap();
        let path = registry_path(dir.path());
        std::fs::write(&path, "{not json").unwrap();
        assert!(load(&path).entries.is_empty());
        // A valid write afterwards recovers the file.
        record_add(&path, entry("aa", "m1"));
        assert_eq!(load(&path).entries.len(), 1);
    }
}
