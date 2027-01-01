//! Self-cleaning prebuffer (retention store).
//!
//! Owner 2027-01-01: after a movie/torrent is dropped, keep the downloaded
//! data for a grace period so a re-watch resumes instantly, then clean it up
//! automatically. Cleanup is driven by a disk budget and a maximum age; the
//! least recently dropped records are removed first (LRU). Deletion is never
//! silent: every reaped torrent is logged, and explicit `orphans` /
//! `clean_orphans` API actions handle data that has no record at all.
//!
//! Storage: a single JSON file `<state_dir>/retention.json`:
//! ```json
//! {"records": [{"hash": "...", "name": "...", "bytes": 123,
//!               "files": ["/abs/path", ...], "dropped_at": "2027-01-01T20:00:00Z"}]}
//! ```

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetentionRecord {
    pub hash: String,
    pub name: String,
    pub bytes: u64,
    /// Absolute paths of files kept on disk for this record.
    pub files: Vec<String>,
    /// RFC3339-ish UTC timestamp of the drop (LRU key).
    pub dropped_at: String,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct RetentionData {
    #[serde(default)]
    pub records: Vec<RetentionRecord>,
}

pub fn now_stamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let (y, mo, d, h, mi, s) = unix_to_utc(secs);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z")
}

/// Minimal civil-date conversion (no external crate; dates only need to be
/// lexicographically sortable and human-readable).
fn unix_to_utc(secs: u64) -> (u64, u64, u64, u64, u64, u64) {
    let days = secs / 86_400;
    let rem = secs % 86_400;
    let (h, mi, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    // Days since 1970-01-01 -> Y/M/D (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d, h, mi, s)
}

fn parse_rfc3339_secs(ts: &str) -> Option<u64> {
    // Accept "YYYY-MM-DDTHH:MM:SSZ" (the only format we write).
    let b = ts.as_bytes();
    if b.len() < 20 || b[4] != b'-' || b[7] != b'-' || b[10] != b'T' {
        return None;
    }
    let num = |a: usize, n: usize| -> Option<u64> {
        std::str::from_utf8(&b[a..a + n]).ok()?.parse().ok()
    };
    let (yy, mo, dd) = (num(0, 4)?, num(5, 2)?, num(8, 2)?);
    let (h, mi, s) = (num(11, 2)?, num(14, 2)?, num(17, 2)?);
    // Days from civil date (inverse of the algorithm above).
    let y = if mo <= 2 { yy - 1 } else { yy };
    let era = y / 400;
    let yoe = y - era * 400;
    let doy = (153 * (if mo > 2 { mo - 3 } else { mo + 9 }) + 2) / 5 + dd - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400 + h * 3600 + mi * 60 + s)
}

pub fn retention_path(state_dir: &Path) -> PathBuf {
    state_dir.join("retention.json")
}

pub fn load(path: &Path) -> RetentionData {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

pub fn save(path: &Path, data: &RetentionData) -> std::io::Result<()> {
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(data).unwrap_or_default())?;
    std::fs::rename(&tmp, path)
}

/// Append (or replace by hash) a retention record for dropped data.
pub fn record_drop(path: &Path, rec: RetentionRecord) {
    let mut data = load(path);
    data.records.retain(|r| r.hash != rec.hash);
    data.records.push(rec);
    if let Err(e) = save(path, &data) {
        tracing::warn!(error = %e, "retention: record save failed");
    }
}

/// Remove a record by hash (e.g. the torrent is registered again).
pub fn record_gone(path: &Path, hash: &str) {
    let mut data = load(path);
    let n = data.records.len();
    data.records.retain(|r| r.hash != hash);
    if data.records.len() != n
        && let Err(e) = save(path, &data)
    {
        tracing::warn!(error = %e, "retention: record remove failed");
    }
}

/// Auto-clean: drop records older than `max_age` unconditionally, then evict
/// LRU-oldest records until the total kept bytes fit `budget`. Files that no
/// longer exist are pruned without counting. Returns (records_removed,
/// bytes_freed). Deletion of an existing file failure is logged, not fatal.
pub fn reap(path: &Path, budget_bytes: u64, max_age: std::time::Duration) -> (usize, u64) {
    let mut data = load(path);
    if data.records.is_empty() {
        return (0, 0);
    }
    let original_len = data.records.len();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let max_age_s = max_age.as_secs();

    // Prune records whose files vanished; collect survivors sorted LRU-first.
    let mut survivors: Vec<RetentionRecord> = Vec::new();
    let mut total: u64 = 0;
    let mut freed_vanished = 0u64;
    for r in data.records.drain(..) {
        let existing: Vec<String> = r
            .files
            .iter()
            .filter(|p| Path::new(p).exists())
            .cloned()
            .collect();
        let bytes: u64 = existing
            .iter()
            .filter_map(|p| std::fs::metadata(p).ok())
            .map(|m| m.len())
            .sum();
        if existing.is_empty() {
            freed_vanished += r.bytes;
            continue;
        }
        total += bytes;
        survivors.push(RetentionRecord {
            files: existing,
            bytes,
            ..r
        });
    }
    survivors.sort_by(|a, b| a.dropped_at.cmp(&b.dropped_at)); // oldest first

    let mut removed = 0usize;
    let mut freed = freed_vanished;
    let mut keep: Vec<RetentionRecord> = Vec::new();
    for r in survivors {
        let age = parse_rfc3339_secs(&r.dropped_at)
            .map(|t| now.saturating_sub(t))
            .unwrap_or(0);
        let too_old = age > max_age_s;
        let over_budget = total > budget_bytes;
        if too_old || over_budget {
            for p in &r.files {
                match std::fs::remove_file(p) {
                    Ok(()) => {
                        freed += r.bytes;
                        tracing::info!(hash = %r.hash, path = %p, reason = if too_old {"max_age"} else {"budget"}, "retention: reaped file");
                    }
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                        tracing::warn!(error = %e, path = %p, "retention: file delete failed");
                    }
                    Err(_) => {}
                }
            }
            // Remove companion directories if now empty (best effort).
            for p in &r.files {
                if let Some(dir) = Path::new(p).parent() {
                    let _ = std::fs::remove_dir(dir);
                }
            }
            removed += 1;
            total = total.saturating_sub(r.bytes);
        } else {
            keep.push(r);
        }
    }
    data.records = keep;
    if (removed > 0 || data.records.len() != original_len)
        && let Err(e) = save(path, &data)
    {
        tracing::warn!(error = %e, "retention: save after reap failed");
    }
    (removed, freed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_dir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("fetchd-retention-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn rec(hash: &str, files: &[&Path], dropped_at: &str) -> RetentionRecord {
        RetentionRecord {
            hash: hash.into(),
            name: hash.into(),
            bytes: files.iter().map(|p| p.metadata().unwrap().len()).sum(),
            files: files
                .iter()
                .map(|p| p.to_string_lossy().into_owned())
                .collect(),
            dropped_at: dropped_at.into(),
        }
    }

    #[test]
    fn record_and_list_roundtrip() {
        let d = tmp_dir("roundtrip");
        let p = retention_path(&d);
        let f = d.join("movie.mkv");
        std::fs::write(&f, vec![0u8; 1024]).unwrap();
        record_drop(&p, rec("h1", &[&f], "2027-01-01T20:00:00Z"));
        record_drop(&p, rec("h2", &[&f], "2027-01-01T21:00:00Z")); // replace-by-hash no-op for h1
        let data = load(&p);
        assert_eq!(data.records.len(), 2);
        record_gone(&p, "h1");
        assert_eq!(load(&p).records.len(), 1);
        let _ = std::fs::remove_dir_all(&d);
    }

    fn ts_ago(hours: u64) -> String {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            .saturating_sub(hours * 3600);
        let (y, mo, d, h, mi, s) = unix_to_utc(secs);
        format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z")
    }

    #[test]
    fn reap_evicts_lru_over_budget_and_max_age() {
        let d = tmp_dir("reap");
        let p = retention_path(&d);
        let f1 = d.join("old.mkv");
        let f2 = d.join("mid.mkv");
        let f3 = d.join("new.mkv");
        for f in [&f1, &f2, &f3] {
            std::fs::write(f, vec![0u8; 2048]).unwrap();
        }
        record_drop(&p, rec("old", &[&f1], &ts_ago(72)));
        record_drop(&p, rec("mid", &[&f2], &ts_ago(48)));
        record_drop(&p, rec("new", &[&f3], &ts_ago(24)));

        // Budget 2 files: evict oldest until total <= 2*2048.
        let (removed, freed) = reap(&p, 2 * 2048, std::time::Duration::from_secs(86_400 * 365));
        assert_eq!(removed, 1, "one record evicted by budget");
        assert!(freed >= 2048);
        assert!(!f1.exists(), "oldest file reaped");
        assert!(f2.exists() && f3.exists(), "newer files kept");

        // Max age (1 hour): everything left is older, all go.
        let (removed2, _) = reap(&p, u64::MAX, std::time::Duration::from_secs(3600));
        assert_eq!(removed2, 2);
        assert!(!f2.exists() && !f3.exists());
        assert!(load(&p).records.is_empty());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn reap_prunes_vanished_files() {
        let d = tmp_dir("vanished");
        let p = retention_path(&d);
        let f = d.join("gone.mkv");
        std::fs::write(&f, vec![0u8; 10]).unwrap();
        record_drop(&p, rec("g", &[&f], "2027-01-01T00:00:00Z"));
        std::fs::remove_file(&f).unwrap();
        let (removed, freed) = reap(&p, u64::MAX, std::time::Duration::from_secs(365 * 86_400));
        assert_eq!(removed, 0);
        assert!(freed > 0, "vanished bytes counted as freed");
        assert!(load(&p).records.is_empty());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn rfc3339_roundtrip() {
        let ts = "2027-01-01T20:00:00Z";
        let s = parse_rfc3339_secs(ts).unwrap();
        // 2027-01-01T00:00:00Z = 1798761600; +20h = 1798833600
        assert_eq!(s, 1_798_833_600);
        assert!(parse_rfc3339_secs("garbage").is_none());
    }
}
