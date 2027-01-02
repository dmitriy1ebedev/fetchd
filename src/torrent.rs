use anyhow::{Context, Result};
use librqbit::{
    AddTorrent, AddTorrentOptions, DhtSessionConfig, ManagedTorrent, Session, SessionOptions,
};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

/// TorrServer-style stream window (owner 2027-01-02): multi-file torrents
/// added for playback download only the pieces around the active reader.
/// OPT-IN only (FETCHD_STREAM_WINDOW=1): on the live S03 swarm a window-only
/// torrent stalled cold-offset reads for 60+ s (connected peers did not hold
/// the window pieces, and nothing else was downloaded to warm the pool),
/// while the legacy full background download kept playback fed. Kept behind
/// the flag until the window logic is reworked (larger window + warm pool).
fn stream_window_enabled() -> bool {
    std::env::var("FETCHD_STREAM_WINDOW").ok().as_deref() == Some("1")
}

/// Background throttle while streaming (owner 2027-01-02): while a reader is
/// active, at most this many background (outside the reader band) pieces may
/// be in flight, so bulk traffic for the rest of the pack drips instead of
/// competing with the stream for peers and bandwidth. Default 8; the cap is
/// inactive when no reader is active. FETCHD_BG_INFLIGHT_CAP=0 disables it
/// (unlimited background, legacy behaviour).
fn bg_inflight_cap() -> Option<usize> {
    match std::env::var("FETCHD_BG_INFLIGHT_CAP").ok().as_deref() {
        Some("0") => None,
        Some(v) => v.parse::<usize>().ok().filter(|n| *n > 0),
        None => Some(8),
    }
}

/// Pure parse for the public download rate limit (owner 2027-01-02): bytes
/// per second; absent/empty/unparseable = no limit; "0" = explicit off (the
/// same invalid values fall back to unlimited, mirroring bg_inflight_cap).
/// librqbit limits only bytes-per-second chunks; the ceiling is u32::MAX.
pub(crate) fn parse_download_bps(raw: Option<&str>) -> Option<std::num::NonZeroU32> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    let n: u64 = s.parse().ok()?;
    if n == 0 || n > u32::MAX as u64 {
        return None;
    }
    std::num::NonZeroU32::new(n as u32)
}

/// TorrServer/seedpipe parity (owner 2027-01-02): a global session-level
/// cap on the download rate, so fetchd can be tuned without competing with
/// the rest of the network. FETCHD_DL_BPS (bytes/sec; "0" or unset = off).
fn dl_bps_from_env() -> Option<std::num::NonZeroU32> {
    parse_download_bps(std::env::var("FETCHD_DL_BPS").ok().as_deref())
}

/// TorrServer parity (UploadRateLimit): session-level upload cap. Same
/// parse semantics as the download cap. FETCHD_UL_BPS (bytes/sec; off by
/// default — upload throttling only matters when sharing).
pub(crate) fn ul_bps_from_env() -> Option<std::num::NonZeroU32> {
    parse_download_bps(std::env::var("FETCHD_UL_BPS").ok().as_deref())
}

/// TorrServer parity (ConnectionsLimit, default 25 there): cap on peer
/// connections per session. FETCHD_PEER_LIMIT (count; "0"/invalid/unset =
/// unlimited, librqbit default). Lower caps cut needless connects on huge
/// swarms; the stream pieces are unaffected (librqbit schedules by priority).
pub(crate) fn peer_limit_from_env() -> Option<usize> {
    match std::env::var("FETCHD_PEER_LIMIT").ok().as_deref() {
        Some(v) => {
            let n: usize = v.trim().parse().ok()?;
            (n > 0).then_some(n)
        }
        None => None,
    }
}

/// Public trackers announced for EVERY torrent, mirroring TorrServer's
/// default retracker behaviour (settings/btsets.go: RetrackersMode=1 appends
/// the ngosang/trackerslist "best" list). Without them, magnet-only adds rely
/// on DHT alone and popular swarms stay slow or unreachable.
/// Snapshot of https://github.com/ngosang/trackerslist trackers_best.txt
/// (2027-01-01); refresh deliberately, keep the list deduplicated.
const DEFAULT_TRACKERS: &[&str] = &[
    "http://tracker.dler.com:6969/announce",
    "http://tracker.dler.org:6969/announce",
    "http://tracker.edkj.club:6969/announce",
    "http://tracker.qu.ax:6969/announce",
    "http://tracker2.dler.org:80/announce",
    "https://t1.hloli.org:443/announce",
    "https://track3r.site:443/announce",
    "https://tracker.aburaya.live:443/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://explodie.org:6969/announce",
    "udp://open.demonii.com:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://open.tracker.cl:1337/announce",
    "udp://tracker-udp.gbitt.info:80/announce",
    "udp://tracker.bittor.pw:1337/announce",
    "udp://tracker.corpscorp.online:80/announce",
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://tracker.startwork.cv:1337/announce",
    "udp://tracker.theoks.net:6969/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    // Russian public trackers: most owner swarms are RU-based (rutracker/rutor).
    "udp://retracker.lanta.me:2710/announce",
    "udp://retracker01-msk-virt.corbina.net:80/announce",
];

pub(crate) fn default_trackers() -> Vec<String> {
    DEFAULT_TRACKERS.iter().map(|s| s.to_string()).collect()
}

/// Parse tracker URLs, dropping malformed entries silently (logged once).
fn session_trackers(trackers: Option<Vec<String>>) -> std::collections::HashSet<reqwest::Url> {
    trackers
        .unwrap_or_default()
        .into_iter()
        .filter_map(|u| match u.parse() {
            Ok(url) => Some(url),
            Err(_) => {
                tracing::warn!("ignoring malformed tracker url");
                None
            }
        })
        .collect()
}

/// Env overrides on top of the default list:
/// - `FETCHD_TRACKERS`: comma-separated trackers appended after the defaults;
/// - `FETCHD_TRACKERS_FILE`: file with one tracker URL per line (lines starting
///   with `#` are comments), appended after `FETCHD_TRACKERS`;
/// - `FETCHD_DISABLE_DEFAULT_TRACKERS=1`: drop the defaults entirely (None).
pub(crate) fn trackers_from_env() -> Option<Vec<String>> {
    if std::env::var("FETCHD_DISABLE_DEFAULT_TRACKERS")
        .ok()
        .as_deref()
        == Some("1")
    {
        return None;
    }
    let mut v = default_trackers();
    if let Ok(extra) = std::env::var("FETCHD_TRACKERS") {
        v.extend(
            extra
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
        );
    }
    if let Ok(path) = std::env::var("FETCHD_TRACKERS_FILE") {
        match std::fs::read_to_string(&path) {
            Ok(content) => v.extend(
                content
                    .lines()
                    .map(str::trim)
                    .filter(|l| !l.is_empty() && !l.starts_with('#'))
                    .map(str::to_string),
            ),
            Err(e) => tracing::warn!(path = %path, error = %e, "FETCHD_TRACKERS_FILE unreadable"),
        }
    }
    Some(v)
}

/// Shared native BitTorrent session. Its storage root must be dedicated
/// to torrent data, not the published download directory.
pub struct TorrentCore {
    session: Arc<Session>,
    dht_enabled: bool,
    /// Dedicated storage root passed to the session; used by the retention
    /// orphan scanner (data without any registry/retention record).
    root: PathBuf,
    #[cfg(test)]
    initial_test_peers: Vec<std::net::SocketAddr>,
}

impl TorrentCore {
    /// DHT comes from `FETCHD_ENABLE_DHT` ("0" by default; the Lampa/LAN test
    /// daemon sets it to "1"). Without DHT, magnet-only adds cannot discover
    /// peers, so playback speed stays 0. Tests keep DHT off for hermetic runs.
    pub fn dht_wanted() -> bool {
        std::env::var("FETCHD_ENABLE_DHT")
            .ok()
            .as_deref()
            .unwrap_or_default()
            == "1"
    }

    pub async fn new(root: PathBuf) -> Result<Self> {
        Self::with_dht(root, Self::dht_wanted(), trackers_from_env()).await
    }

    async fn with_dht(root: PathBuf, dht: bool, trackers: Option<Vec<String>>) -> Result<Self> {
        tokio::fs::create_dir_all(&root).await?;
        let dht_enabled = dht;
        let session = Session::new_with_opts(
            root.clone(),
            SessionOptions {
                dht: dht.then_some(DhtSessionConfig {
                    bootstrap_addrs: None,
                    port: None,
                    persistence: None,
                }),
                persistence: None,
                // TorrServer parity: default public retracker list per session.
                trackers: session_trackers(trackers),
                // TorrServer/seedpipe parity: public download-rate cap (owner
                // 2027-01-02). Session-level on purpose (TorrServer's
                // DownloadRateLimit is global; per-torrent caps would need a
                // second env knob nobody asked for).
                ratelimits: librqbit::limits::LimitsConfig {
                    download_bps: dl_bps_from_env(),
                    upload_bps: ul_bps_from_env(),
                    ..Default::default()
                },
                // TorrServer parity (ConnectionsLimit): peer-connection cap.
                peer_limit: peer_limit_from_env(),
                ..Default::default()
            },
        )
        .await?;
        Ok(Self {
            session,
            dht_enabled,
            root,
            #[cfg(test)]
            initial_test_peers: Vec::new(),
        })
    }

    /// Dedicated storage root (torrent data only).
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn dht_enabled(&self) -> bool {
        self.dht_enabled
    }

    /// Add a magnet. Existing files in the storage root are resumed/seeded
    /// (librqbit `overwrite` semantics: checksum validation, mismatching
    /// pieces re-downloaded) instead of failing the add — a torrent dropped
    /// earlier keeps its files, and re-adding it must work (owner bug
    /// 2027-01-01: "ничего не грузит" on every retry of a previous torrent).
    pub async fn add_magnet(&self, magnet: &str) -> Result<Arc<ManagedTorrent>> {
        anyhow::ensure!(magnet.starts_with("magnet:?"), "expected magnet URI");
        self.add(AddTorrent::Url(magnet.into()), true, false).await
    }

    /// Add metainfo bytes. Same resume/seed semantics as [`add_magnet`].
    pub async fn add_metainfo(&self, data: Vec<u8>) -> Result<Arc<ManagedTorrent>> {
        anyhow::ensure!(data.len() <= 8 * 1024 * 1024, "metainfo too large");
        self.add(AddTorrent::from_bytes(data), true, false).await
    }

    /// Seed mode: hash-check files already present in the storage root and
    /// seed them. Kept for API compatibility; identical to the default add
    /// path since the resume-on-existing-file fix.
    pub async fn add_metainfo_seeding(&self, data: Vec<u8>) -> Result<Arc<ManagedTorrent>> {
        anyhow::ensure!(data.len() <= 8 * 1024 * 1024, "metainfo too large");
        self.add(AddTorrent::from_bytes(data), true, true).await
    }

    /// Magnet variant of seed mode.
    pub async fn add_magnet_seeding(&self, magnet: &str) -> Result<Arc<ManagedTorrent>> {
        anyhow::ensure!(magnet.starts_with("magnet:?"), "expected magnet URI");
        self.add(AddTorrent::Url(magnet.into()), true, true).await
    }

    async fn add(
        &self,
        source: AddTorrent<'_>,
        overwrite: bool,
        seed: bool,
    ) -> Result<Arc<ManagedTorrent>> {
        let handle = self
            .session
            .add_torrent(
                source,
                Some(AddTorrentOptions {
                    overwrite,
                    background_inflight_cap: bg_inflight_cap(),
                    #[cfg(test)]
                    initial_peers: Some(self.initial_test_peers.clone()),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("torrent handle unavailable")?;
        // TorrServer parity (owner 2027-01-02): while one episode of a
        // multi-file pack is being watched, only the read-ahead window
        // around playback may download — the rest of the pack must not race
        // for bandwidth ("лаги и тормоза" on an 8-episode 2160p pack). The
        // flag can only be set once metadata is resolved (magnet resolution
        // happens inside add_torrent), hence the runtime toggle. Single-file
        // torrents keep ordinary background downloading (the "fully
        // downloaded" cache the owner asked for on 2027-01-01); seed mode
        // seeds the whole torrent. FETCHD_STREAM_WINDOW=0 restores the
        // legacy behavior.
        if !seed && stream_window_enabled() {
            let multi_file = handle
                .with_metadata(|m| m.file_infos.len() > 1)
                .unwrap_or(false);
            if multi_file {
                handle.set_allow_background_download(false);
                tracing::info!("stream-window mode: multi-file torrent, background download off");
            }
        }
        Ok(handle)
    }

    #[cfg(test)]
    pub(crate) fn with_test_peers(mut self, peers: Vec<std::net::SocketAddr>) -> Self {
        self.initial_test_peers = peers;
        self
    }
    pub async fn remove(&self, handle: &Arc<ManagedTorrent>) -> Result<()> {
        self.session.delete(handle.id().into(), false).await
    }

    /// Remove the torrent AND its downloaded files (cache cleanup).
    /// Callers must check the seeding flag and the FETCHD_DELETE_FILES
    /// kill-switch before using this.
    pub async fn remove_files(&self, handle: &Arc<ManagedTorrent>) -> Result<()> {
        self.session.delete(handle.id().into(), true).await
    }
    /// Live file selection: restrict background downloading to the given
    /// file indices only (librqbit `update_only_files`). The stream path
    /// calls this for the watched file so it gets the full bandwidth
    /// instead of being interleaved with the rest of a multi-file pack
    /// (owner bug 2027-01-01: "подвисает при просмотре" while the whole
    /// pack downloads in parallel). Unselected files stay on disk.
    pub async fn select_files(
        &self,
        handle: &Arc<ManagedTorrent>,
        files: &std::collections::HashSet<usize>,
    ) -> Result<()> {
        self.session.update_only_files(handle, files).await
    }

    pub async fn pause(&self, handle: &Arc<ManagedTorrent>) -> Result<()> {
        self.session.pause(handle).await
    }

    pub async fn resume(&self, handle: &Arc<ManagedTorrent>) -> Result<()> {
        self.session.unpause(handle).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// Owner bug 2027-01-01: re-adding a torrent whose file already exists in
    /// the storage root (left behind by a previous drop) must resume/seed it,
    /// not fail with `allow_overwrite = false`. A complete file must reach the
    /// completed state offline, without peers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn readd_existing_file_resumes() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let content: Vec<u8> = (0..65536u32).map(|i| (i % 251) as u8).collect();
        use std::io::Write;
        let mut proc = std::process::Command::new("/usr/bin/openssl")
            .args(["dgst", "-sha1", "-binary"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()?;
        proc.stdin.take().unwrap().write_all(&content)?;
        let out = proc.wait_with_output()?;
        anyhow::ensure!(
            out.status.success() && out.stdout.len() == 20,
            "piece digest"
        );
        let mut meta = format!(
            "d4:infod6:lengthi{}e4:name11:fixture.bin12:piece lengthi65536e6:pieces20:",
            content.len()
        )
        .into_bytes();
        meta.extend_from_slice(&out.stdout);
        meta.extend(b"ee");

        // File already present on disk, exactly as a previous download left it.
        std::fs::write(dir.path().join("fixture.bin"), &content)?;

        let core = TorrentCore::new(dir.path().into()).await?;
        let h = core.add_metainfo(meta).await?;
        tokio::time::timeout(Duration::from_secs(30), h.wait_until_completed())
            .await
            .map_err(|_| anyhow::anyhow!("resume of existing file timed out"))??;
        Ok(())
    }

    /// Public download rate limit (TorrServer/seedpipe parity): env parse and
    /// propagation into SessionOptions.ratelimits. See parse_download_bps.
    #[test]
    fn download_rate_limit_from_env() {
        let set = |v: &str| unsafe { std::env::set_var("FETCHD_DL_BPS", v) };
        let unset = || unsafe { std::env::remove_var("FETCHD_DL_BPS") };
        unset();
        assert!(dl_bps_from_env().is_none());
        set("");
        assert!(dl_bps_from_env().is_none());
        set("0");
        assert!(dl_bps_from_env().is_none());
        set("1024");
        assert_eq!(dl_bps_from_env(), std::num::NonZeroU32::new(1024));
        set(" 2048 ");
        assert_eq!(dl_bps_from_env(), std::num::NonZeroU32::new(2048));
        set("junk");
        assert!(dl_bps_from_env().is_none());
        set(&format!("{}", u32::MAX as u64 + 1));
        assert!(dl_bps_from_env().is_none());
        unset();
        // pure parse: same semantics without env
        assert_eq!(
            parse_download_bps(Some("1024")),
            std::num::NonZeroU32::new(1024)
        );
        assert_eq!(parse_download_bps(None), None);
        assert_eq!(parse_download_bps(Some("0")), None);
        assert_eq!(parse_download_bps(Some("-5")), None);
        // propagation: the env value must land in SessionOptions.ratelimits
        set("1024");
        let limits = librqbit::limits::LimitsConfig {
            download_bps: dl_bps_from_env(),
            ..Default::default()
        };
        assert_eq!(limits.download_bps, std::num::NonZeroU32::new(1024));
        assert_eq!(limits.upload_bps, None);
        unset();
    }

    /// Env overrides for the retracker list: disable switch and additions.
    #[test]
    fn tuning_knobs_from_env() {
        // Upload cap: same semantics as the download cap (TorrServer parity).
        unsafe { std::env::remove_var("FETCHD_UL_BPS") };
        assert!(ul_bps_from_env().is_none());
        unsafe { std::env::set_var("FETCHD_UL_BPS", "0") };
        assert!(ul_bps_from_env().is_none());
        unsafe { std::env::set_var("FETCHD_UL_BPS", "4096") };
        assert_eq!(ul_bps_from_env(), std::num::NonZeroU32::new(4096));
        unsafe { std::env::set_var("FETCHD_UL_BPS", "bad") };
        assert!(ul_bps_from_env().is_none());
        unsafe { std::env::remove_var("FETCHD_UL_BPS") };
        // Peer limit: positive count; 0/invalid/unset = unlimited.
        unsafe { std::env::remove_var("FETCHD_PEER_LIMIT") };
        assert!(peer_limit_from_env().is_none());
        unsafe { std::env::set_var("FETCHD_PEER_LIMIT", "25") };
        assert_eq!(peer_limit_from_env(), Some(25));
        unsafe { std::env::set_var("FETCHD_PEER_LIMIT", "0") };
        assert!(peer_limit_from_env().is_none());
        unsafe { std::env::set_var("FETCHD_PEER_LIMIT", "-1") };
        assert!(peer_limit_from_env().is_none());
        unsafe { std::env::set_var("FETCHD_PEER_LIMIT", "junk") };
        assert!(peer_limit_from_env().is_none());
        unsafe { std::env::remove_var("FETCHD_PEER_LIMIT") };
        // Propagation: both caps land in the session LimitsConfig.
        unsafe {
            std::env::set_var("FETCHD_DL_BPS", "1024");
            std::env::set_var("FETCHD_UL_BPS", "2048");
        }
        let limits = librqbit::limits::LimitsConfig {
            download_bps: dl_bps_from_env(),
            upload_bps: ul_bps_from_env(),
            ..Default::default()
        };
        assert_eq!(limits.download_bps, std::num::NonZeroU32::new(1024));
        assert_eq!(limits.upload_bps, std::num::NonZeroU32::new(2048));
        unsafe {
            std::env::remove_var("FETCHD_DL_BPS");
            std::env::remove_var("FETCHD_UL_BPS");
        }
    }

    /// Env overrides for the retracker list: disable switch and additions.
    #[test]
    fn trackers_env_overrides() {
        unsafe { std::env::remove_var("FETCHD_DISABLE_DEFAULT_TRACKERS") };
        unsafe { std::env::remove_var("FETCHD_TRACKERS") };
        let t = trackers_from_env().expect("defaults on by default");
        assert!(t.len() >= 20);
        unsafe {
            std::env::set_var("FETCHD_TRACKERS", "udp://127.0.0.1:1337/announce , ");
        };
        let t = trackers_from_env().unwrap();
        assert!(t.iter().any(|u| u.contains("127.0.0.1")));
        unsafe { std::env::set_var("FETCHD_DISABLE_DEFAULT_TRACKERS", "1") };
        assert!(trackers_from_env().is_none());
        unsafe { std::env::remove_var("FETCHD_DISABLE_DEFAULT_TRACKERS") };
        unsafe { std::env::remove_var("FETCHD_TRACKERS") };
        // file source: one tracker per line, comments and blanks ignored
        let tmp = tempfile::tempdir().expect("tempdir");
        let file = tmp.path().join("trackers.txt");
        std::fs::write(&file, "# comment\nudp://10.0.0.1:1/announce\n\n  \n").expect("write");
        unsafe { std::env::set_var("FETCHD_TRACKERS_FILE", &file) };
        let t = trackers_from_env().unwrap();
        assert!(t.iter().any(|u| u.contains("10.0.0.1")));
        unsafe { std::env::remove_var("FETCHD_TRACKERS_FILE") };
    }

    /// TorrServer parity: every torrent also announces a built-in public
    /// tracker list (retracker, ngosang/trackerslist "best"), because DHT-only
    /// discovery is slow on popular swarms. Env overrides: FETCHD_TRACKERS
    /// (comma-separated additions) and FETCHD_DISABLE_DEFAULT_TRACKERS=1.
    #[test]
    fn default_trackers_are_public_and_sane() {
        let t = default_trackers();
        assert!(
            t.len() >= 10,
            "need a real best-effort list, got {}",
            t.len()
        );
        assert!(t.iter().any(|u| u.contains("opentrackr")));
        assert!(t.iter().all(|u| u.starts_with("udp://")
            || u.starts_with("http://")
            || u.starts_with("https://")));
        assert!(
            (t.len() as u32) as usize == t.iter().collect::<std::collections::HashSet<_>>().len(),
            "no duplicates"
        );
    }

    /// Test cores build DHT-off sessions; DHT on/off follows FETCHD_ENABLE_DHT.
    #[tokio::test]
    async fn dht_flag_follows_env() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        // env unset -> DHT off
        unsafe { std::env::remove_var("FETCHD_ENABLE_DHT") };
        assert!(!TorrentCore::dht_wanted());
        // None trackers: hermetic run, no public tracker announces in tests.
        let core = TorrentCore::with_dht(tmp.path().join("dht-core"), false, None).await?;
        assert!(!core.dht_enabled());
        // env set -> DHT on
        unsafe { std::env::set_var("FETCHD_ENABLE_DHT", "1") };
        assert!(TorrentCore::dht_wanted());
        unsafe { std::env::remove_var("FETCHD_ENABLE_DHT") };
        Ok(())
    }

    /// TorrServer parity (owner 2027-01-02): watching one file of a
    /// multi-file pack must download only the read-ahead window around the
    /// reader — the rest of the pack must not race for bandwidth. Live test
    /// against a real librqbit seeder over loopback TCP. Legal synthetic
    /// data only.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn multi_file_stream_downloads_window_only() -> Result<()> {
        use librqbit::{ListenerOptions, SessionOptions};
        use sha2::{Digest, Sha256};
        use std::io::Write;
        use tokio::io::AsyncReadExt;

        // The stream window is opt-in (FETCHD_STREAM_WINDOW=1) since the
        // 2027-01-02 rollback: enable it explicitly for this test only.
        unsafe { std::env::set_var("FETCHD_STREAM_WINDOW", "1") };

        let piece = 16384usize;
        let f1: Vec<u8> = (0..4096u32)
            .flat_map(|i| Sha256::digest(i.to_le_bytes()))
            .take(4 * piece)
            .collect();
        let f2: Vec<u8> = (0..8192u32)
            .flat_map(|i| Sha256::digest(i.wrapping_mul(7).to_le_bytes()))
            .take(16 * piece)
            .collect();
        let total = (f1.len() + f2.len()) as u64;

        // Bencode metainfo, same construction as the selection acceptance
        // fixture: keys sorted, path segments as lists.
        let be = |x: &[u8]| -> Vec<u8> {
            let mut out = format!("{}:", x.len()).into_bytes();
            out.extend_from_slice(x);
            out
        };
        let mut hashes = Vec::new();
        for chunk in [f1.as_slice(), f2.as_slice()].concat().chunks(piece) {
            let mut proc = std::process::Command::new("/usr/bin/openssl")
                .args(["dgst", "-sha1", "-binary"])
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()?;
            proc.stdin.take().unwrap().write_all(chunk)?;
            let result = proc.wait_with_output()?;
            anyhow::ensure!(
                result.status.success() && result.stdout.len() == 20,
                "piece digest"
            );
            hashes.extend(result.stdout);
        }
        let file = |segs: &[&[u8]], len: usize| -> Vec<u8> {
            let mut v = b"d6:lengthi".to_vec();
            v.extend(len.to_string().into_bytes());
            v.extend(b"e4:pathl");
            for seg in segs {
                v.extend(be(seg));
            }
            v.extend(b"ee");
            v
        };
        let mut meta = b"d4:infod5:filesl".to_vec();
        meta.extend(file(&[b"one.bin"], f1.len()));
        meta.extend(file(&[b"sub", b"two.bin"], f2.len()));
        meta.extend(b"e4:name5:multi12:piece lengthi");
        meta.extend(piece.to_string().into_bytes());
        meta.extend(b"e6:pieces");
        meta.extend(be(&hashes));
        meta.extend(b"ee");

        // Seeder on loopback: both files complete on disk.
        let seed_dir = tempfile::tempdir()?;
        std::fs::create_dir_all(seed_dir.path().join("multi/sub"))?;
        std::fs::write(seed_dir.path().join("multi/one.bin"), &f1)?;
        std::fs::write(seed_dir.path().join("multi/sub/two.bin"), &f2)?;
        let server = Session::new_with_opts(
            seed_dir.path().into(),
            SessionOptions {
                dht: None,
                persistence: None,
                listen: Some(ListenerOptions {
                    listen_addr: "127.0.0.1:0".parse()?,
                    ipv4_only: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await?;
        let sh = server
            .add_torrent(
                librqbit::AddTorrent::from_bytes(meta.clone()),
                Some(librqbit::AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("seeder handle")?;
        sh.wait_until_completed().await?;
        let peer = server.listen_addr().context("seeder listen addr")?;

        // Client: playback-mode add (stream-window path) + one reader.
        let client_dir = tempfile::tempdir()?;
        let core = Arc::new(
            TorrentCore::new(client_dir.path().into())
                .await?
                .with_test_peers(vec![peer]),
        );
        let h = core.add_metainfo(meta).await?;
        // Read only the first 32 KiB of file 0. The reader window (min
        // read-ahead 1 MiB) is clamped to the streamed file's boundary, so
        // only file 0's pieces may be reserved.
        let mut reader = h.clone().stream_with_read_ahead(0, 1024 * 1024).await?;
        let mut buf = vec![0u8; 32 * 1024];
        reader.read_exact(&mut buf).await?;
        anyhow::ensure!(buf == f1[..32 * 1024], "streamed data mismatch");

        // Let the swarm run, then verify nothing beyond the window raced.
        let mut progressed = false;
        for _ in 0..200 {
            let st = h.stats();
            progressed |= st.progress_bytes >= 32 * 1024;
            // Window = 64 KiB of file 0 at most; the other file (and the
            // rest of file 0) must stay untouched while only a small part
            // is being read. Legacy behavior downloaded the whole pack.
            anyhow::ensure!(
                st.progress_bytes <= (f1.len() + piece) as u64,
                "background race: {} of {} bytes downloaded",
                st.progress_bytes,
                total
            );
            if progressed && st.progress_bytes <= (f1.len() + piece) as u64 {
                // keep sampling a bit to catch late background reservations
                tokio::time::sleep(Duration::from_millis(200)).await;
                let st2 = h.stats();
                anyhow::ensure!(
                    st2.progress_bytes <= (f1.len() + piece) as u64,
                    "late background race: {} of {} bytes",
                    st2.progress_bytes,
                    total
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        anyhow::ensure!(progressed, "window never downloaded");
        server.stop().await;
        unsafe { std::env::remove_var("FETCHD_STREAM_WINDOW") };
        Ok(())
    }
}
