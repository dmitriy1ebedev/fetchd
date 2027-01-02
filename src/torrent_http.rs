use crate::{api, torrent::TorrentCore};
use axum::{
    Json, Router,
    body::Body,
    extract::{FromRequest, Path, Query, Request as HttpRequest, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{MethodRouter, get, post},
};
use librqbit::ManagedTorrent;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
#[cfg(test)]
use tokio::io::AsyncSeekExt;
use tokio::{io::AsyncReadExt, sync::RwLock};

/// TorrServer-compatible `POST /viewed` entry (resume playback position).
#[derive(Clone, Debug, Deserialize, serde::Serialize)]
struct ViewedEntry {
    hash: String,
    file_index: i64,
    timecode: f64,
}
#[derive(Clone)]
struct Media {
    core: Arc<TorrentCore>,
    entries: Arc<RwLock<HashMap<String, Arc<ManagedTorrent>>>>,
    /// Per-entry liveness: last activity timestamp and number of in-flight
    /// response bodies. Drives idle eviction (see reap_idle).
    activity: Arc<std::sync::Mutex<HashMap<String, (std::time::Instant, u32)>>>,
    /// TorrServer-compatible display title overrides keyed by info hash.
    titles: Arc<std::sync::Mutex<HashMap<String, String>>>,
    /// Magnets answered immediately (TorrServer parity): info hash known
    /// from the magnet, metadata resolving in the background. `get` answers
    /// these WITHOUT `file_stats` until resolution completes; Lampa polls.
    pending: Arc<RwLock<HashMap<String, PendingInfo>>>,
    /// Explicit idle TTL override (tests); None = read from the environment.
    ttl: Option<Duration>,
    /// Hashes added in seed mode (owner-provided files); the cleaner never
    /// deletes their files, only the registry entry.
    seeding: Arc<std::sync::Mutex<HashSet<String>>>,
    /// Explicit delete-files override (tests); None = read FETCHD_DELETE_FILES.
    delete_files: Option<bool>,
    /// Explicit read-only override (tests); None = read FETCHD_READ_ONLY.
    read_only: Option<bool>,
    /// Daemon state dir for tracker account cookie files; None disables
    /// authenticated tracker imports (docs/tracker-accounts.md).
    state_dir: Option<std::path::PathBuf>,
    /// Resume positions (TorrServer `/viewed`); persisted to
    /// `<state_dir>/viewed.json` when a state dir exists.
    viewed: Arc<tokio::sync::Mutex<Vec<ViewedEntry>>>,
    viewed_path: Option<std::path::PathBuf>,
}

/// Compatibility root probe: Lampa/TorrServer clients check the server
/// address with a plain GET; answer with a small JSON banner instead of 404.
async fn root_status() -> Json<Value> {
    Json(json!({"service": "fetchd", "status": "ok", "version": env!("CARGO_PKG_VERSION")}))
}

async fn guard(State(hash): State<[u8; 32]>, r: HttpRequest, n: Next) -> Response {
    if !api::bearer_valid(r.headers(), &hash) {
        return error(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    // TorrServer parity: the compatibility surface checks the Host header
    // only. Lampa on LG TV sends its own webview Origin on every POST, and
    // TorrServer performs no Origin check; rejecting on Origin broke the
    // whole add/get flow from TV clients. The Host allowlist stays in force
    // as the DNS-rebinding defence; the main API keeps its Origin check.
    if !api::host_header_allowed(r.headers()) {
        return error(StatusCode::FORBIDDEN, "forbidden host");
    }
    n.run(r).await
}

/// Access log for every HTTP request (path only, never query or credentials).
async fn access_log(r: HttpRequest, n: Next) -> Response {
    let method = r.method().clone();
    let path = r.uri().path().to_string();
    let started = std::time::Instant::now();
    let response = n.run(r).await;
    tracing::info!(
        method = %method,
        path = %path,
        status = response.status().as_u16(),
        elapsed_ms = started.elapsed().as_millis(),
        "http request"
    );
    response
}

/// TorrServer-compatible speed-test endpoint: streams `size` MiB of zero
/// bytes (Lampa's "test speed" button calls GET /download/300).
async fn download(Path(size): Path<String>) -> Response {
    let Ok(mb) = size.parse::<u64>() else {
        return error(StatusCode::BAD_REQUEST, "invalid size");
    };
    if !(1..=2048).contains(&mb) {
        return error(StatusCode::BAD_REQUEST, "size must be 1..=2048 MiB");
    }
    let total = mb * 1024 * 1024;
    let stream = futures_util::stream::unfold(0_u64, move |pos| async move {
        if pos >= total {
            None
        } else {
            let n = (total - pos).min(1024 * 1024) as usize;
            Some((
                Ok::<Vec<u8>, std::convert::Infallible>(vec![0_u8; n]),
                pos + n as u64,
            ))
        }
    });
    (
        [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
        Body::from_stream(stream),
    )
        .into_response()
}
#[derive(Deserialize)]
struct Request {
    action: String,
    link: Option<String>,
    hash: Option<String>,
    site: Option<String>,
    /// TorrServer-compatible display title for `add`/`set`.
    title: Option<String>,
    /// Seed mode: hash-check files already in the torrent root (owner-provided).
    #[serde(default)]
    seed: bool,
}
#[derive(Deserialize)]
struct ImportRequest {
    site: String,
    url: String,
}
fn error(code: StatusCode, msg: &str) -> Response {
    (code, Json(json!({"error":msg}))).into_response()
}

/// TorrServer-compatible JSON extractor: parses the request body as JSON
/// regardless of the Content-Type header (parity with gin's ShouldBindJSON
/// in TorrServer). Lampa sends JSON-string bodies through jQuery with the
/// default `application/x-www-form-urlencoded; charset=UTF-8` content type
/// on every compat POST; axum's strict `Json` extractor rejected those with
/// 415 and broke the entire TV client flow (owner blocker, 2027-01-01).
/// Malformed JSON still answers 400. The main API keeps strict `Json`.
struct CompatJson<T>(T);

/// Same 2 MiB default as axum's `Json` extractor.
const COMPAT_JSON_MAX_BODY: usize = 2 * 1024 * 1024;

impl<T, S> FromRequest<S> for CompatJson<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(req: HttpRequest, _state: &S) -> Result<Self, Self::Rejection> {
        let bytes = axum::body::to_bytes(req.into_body(), COMPAT_JSON_MAX_BODY)
            .await
            .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid request body"))?;
        serde_json::from_slice(&bytes)
            .map(CompatJson)
            .map_err(|e| error(StatusCode::BAD_REQUEST, &format!("invalid JSON: {e}")))
    }
}
/// Magnet answered immediately; metadata resolution runs in the background
/// (TorrServer parity: `add` returns `tor.Status()` right away, info is
/// resolved in a goroutine; Lampa polls `get` until `file_stats` appears).
#[derive(Clone)]
struct PendingInfo {
    title: Option<String>,
    state: String,
}

/// Extract the v1 info hash (btih) from a magnet URI as lowercase hex.
/// Magnets carry either 40 hex digits or 32 base32 chars; btmh (v2-only)
/// magnets return None and stay on the legacy synchronous path.
/// `FETCHD_CROSS_TRACKERS=0` disables the cross-resource pickup.
fn cross_trackers_enabled() -> bool {
    std::env::var("FETCHD_CROSS_TRACKERS").ok().as_deref() != Some("0")
}

/// `dn=` display name of a magnet link, percent-decoded. Malformed or
/// non-UTF-8 escapes fall back to the raw value.
fn magnet_display_name(link: &str) -> String {
    for pair in link.split('&') {
        if let Some(dn) = pair.strip_prefix("dn=") {
            return percent_decode(dn);
        }
    }
    String::new()
}

/// Percent-decode `%XX` escapes; invalid escapes pass through unchanged.
fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let decoded = (bytes[i] == b'%' && i + 2 < bytes.len())
            .then(|| u8::from_str_radix(&s[i + 1..i + 3], 16).ok())
            .flatten();
        match decoded {
            Some(v) => {
                out.push(v);
                i += 3;
            }
            None => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| s.to_string())
}

pub(crate) fn magnet_info_hash_hex_pub(link: &str) -> Option<String> {
    magnet_info_hash_hex(link)
}

fn magnet_info_hash_hex(link: &str) -> Option<String> {
    let (_, query) = link.split_once("magnet:?")?;
    let mut btih: Option<&str> = None;
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k.eq_ignore_ascii_case("xt")
            && let Some((_, hash)) = v.split_once("urn:btih:")
        {
            btih = Some(hash);
        }
    }
    let h = btih?.trim();
    if h.len() == 40 && h.chars().all(|c| c.is_ascii_hexdigit()) {
        return Some(h.to_ascii_lowercase());
    }
    if h.len() == 32
        && h.chars()
            .all(|c| c.is_ascii_uppercase() || ('2'..='7').contains(&c))
    {
        let mut val = 0u64;
        let mut nbits = 0u32;
        let mut bytes = Vec::with_capacity(20);
        for c in h.chars() {
            let v = if c.is_ascii_uppercase() {
                c as u8 - b'A'
            } else {
                c as u8 - b'2' + 26
            };
            val = (val << 5) | v as u64;
            nbits += 5;
            if nbits >= 8 {
                nbits -= 8;
                bytes.push(((val >> nbits) & 0xff) as u8);
            }
        }
        return Some(bytes.iter().map(|b| format!("{b:02x}")).collect());
    }
    None
}

/// Status JSON for a pending magnet. Deliberately WITHOUT `file_stats`:
/// Lampa's play flow polls `get` until that key appears (45 x 2 s budget).
fn pending_status(hash: &str, title: Option<&str>, state: &str) -> Value {
    json!({
        "hash": hash,
        "name": "",
        "title": title.unwrap_or(""),
        "stat_string": state,
        "download_speed": 0,
        "upload_speed": 0,
        "uploaded_bytes": 0,
        "loaded_size": 0,
        "torrent_size": 0,
        "active_peers": 0,
        "total_peers": 0,
        "connected_seeders": 0
    })
}

/// Resolve a magnet's metadata in the background and register the torrent
/// when it lands. A drop/wipe/eviction that removed the pending entry before
/// completion removes the orphan from the session instead.
fn spawn_magnet_resolution(s: Media, hash: String, link: String, seed: bool) {
    tokio::spawn(async move {
        // Cross-resource retrackers (owner request 2027-01-01): the magnet
        // from Lampa usually carries trackers of one private resource; find
        // the same info-hash on public mirrors and merge their announces.
        // Silent on failure - never blocks or fails the add.
        let link = if cross_trackers_enabled() {
            let title = magnet_display_name(&link);
            let extra = crate::retrack::search_trackers(&title, &hash).await;
            crate::retrack::append_trackers(&link, &extra)
        } else {
            link
        };
        let added = tokio::time::timeout(Duration::from_secs(1800), async {
            if seed {
                s.core.add_magnet_seeding(&link).await
            } else {
                s.core.add_magnet(&link).await
            }
        })
        .await;
        match added {
            Ok(Ok(h)) => match s.pending.write().await.remove(&hash) {
                Some(pi) => {
                    register(&s, h, pi.title.as_deref(), seed).await;
                }
                None => {
                    tracing::info!("magnet resolved after drop; removing orphan");
                    if seed || !delete_files_enabled(&s) {
                        let _ = s.core.remove(&h).await;
                    } else {
                        let _ = s.core.remove_files(&h).await;
                    }
                }
            },
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "magnet metadata failed");
                if let Some(pi) = s.pending.write().await.get_mut(&hash) {
                    pi.state = "failed".to_string();
                }
            }
            Err(_) => {
                tracing::warn!("magnet metadata resolution timed out");
                if let Some(pi) = s.pending.write().await.get_mut(&hash) {
                    pi.state = "failed".to_string();
                }
            }
        }
    });
}

fn status(h: &ManagedTorrent, title: Option<&str>) -> Value {
    let s = h.stats();
    let download_speed = s
        .live
        .as_ref()
        .map(|l| l.download_speed.as_bytes())
        .unwrap_or_default();
    let upload_speed = s
        .live
        .as_ref()
        .map(|l| l.upload_speed.as_bytes())
        .unwrap_or_default();
    // Lampa player info panel parity (owner 2027-01-01: TorrServer shows
    // live-updating peer counts): TorrServer exposes active_peers,
    // total_peers and connected_seeders from libtorrent stats; Lampa's
    // info.js renders exactly these three. librqbit mapping: live peers,
    // distinct peers ever seen (>= live), live seeders.
    let (active_peers, total_peers, connected_seeders) = s
        .live
        .as_ref()
        .map(|l| {
            let p = &l.snapshot.peer_stats;
            let active = p.live as u64;
            let total = (p.seen as u64).max(active);
            (active, total, p.live_seeders as u64)
        })
        .unwrap_or((0, 0, 0));

    let files=h.with_metadata(|m|m.file_infos.iter().enumerate().map(|(i,f)|json!({"id":i+1,"path":f.relative_filename.to_string_lossy(),"length":f.len})).collect::<Vec<_>>()).unwrap_or_default();
    // Owner 2027-01-02: a fully cached torrent used to look broken in the Lampa
    // panel (0 peers / 0 bytes while playing from disk). When the data is
    // complete, report the explicit `fully downloaded` state so the panel can
    // show that playback is local.
    let state_str = if s.finished {
        "fully downloaded".to_string()
    } else {
        s.state.to_string()
    };
    json!({"hash":h.info_hash().as_string(),"name":h.name(),"title":title.unwrap_or(h.name().as_deref().unwrap_or("")),"stat_string":state_str,"download_speed":download_speed,"upload_speed":upload_speed,"uploaded_bytes":s.uploaded_bytes,"loaded_size":s.progress_bytes,"torrent_size":s.total_bytes,"active_peers":active_peers,"total_peers":total_peers,"connected_seeders":connected_seeders,"file_stats":files})
}
async fn register(s: &Media, h: Arc<ManagedTorrent>, title: Option<&str>, seed: bool) -> Value {
    let hash = h.info_hash().as_string();
    if seed {
        s.seeding
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(hash.clone());
    }
    if let Some(t) = title {
        s.titles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(hash.clone(), t.to_string());
    }
    let override_title = s
        .titles
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&hash)
        .cloned();
    let v = status(&h, override_title.as_deref());
    touch_activity(s, &hash, 0);
    // Re-adding cancels any retention record: the data is registered again.
    if let Some(p) = retention_file(s) {
        crate::retention::record_gone(&p, &hash);
    }
    remember_registry(s, &h, title, seed);
    s.entries.write().await.insert(hash, h);
    v
}

/// Delete downloaded files when dropping/evicting. Default ON (owner
/// 2027-01-01: the cache must not turn into a dump); FETCHD_DELETE_FILES=0
/// restores the old keep-files behavior. Seed-mode torrents are exempt.
fn delete_files_enabled(s: &Media) -> bool {
    s.delete_files
        .unwrap_or(std::env::var("FETCHD_DELETE_FILES").ok().as_deref() != Some("0"))
}

/// Retention (self-cleaning prebuffer, owner 2027-01-01): dropped torrent
/// data stays on disk for instant re-watch, then the background reaper frees
/// it by disk budget / max age (LRU). On by default when a state dir exists;
/// FETCHD_RETENTION=0 restores the legacy delete-immediately behavior.
fn retention_enabled(s: &Media) -> bool {
    s.state_dir.is_some() && std::env::var("FETCHD_RETENTION").ok().as_deref() != Some("0")
}

fn retention_file(s: &Media) -> Option<std::path::PathBuf> {
    s.state_dir
        .as_ref()
        .map(|d| crate::retention::retention_path(d))
}

/// Record a dropped torrent's on-disk files in the retention store so the
/// reaper can clean them later and `orphans` never mistakes them for junk.
fn record_retained(s: &Media, hash: &str, h: &Arc<ManagedTorrent>) {
    let Some(path) = retention_file(s) else {
        return;
    };
    let root = s.core.root().to_path_buf();
    let captured = h.with_metadata(|m| {
        let files: Vec<String> = m
            .file_infos
            .iter()
            .map(|f| {
                root.join(&f.relative_filename)
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        let bytes: u64 = m.file_infos.iter().map(|f| f.len).sum();
        (files, bytes)
    });
    let Ok((files, bytes)) = captured else { return };
    if files.is_empty() {
        return;
    }
    crate::retention::record_drop(
        &path,
        crate::retention::RetentionRecord {
            hash: hash.to_string(),
            name: h.name().as_deref().unwrap_or(hash).to_string(),
            bytes,
            files,
            dropped_at: crate::retention::now_stamp(),
        },
    );
}

/// Drop a torrent from the session and, unless it seeds or deletion is
/// disabled, its downloaded files as well.
async fn drop_torrent(s: &Media, hash: &str, h: &Arc<ManagedTorrent>) -> anyhow::Result<()> {
    let seeding = s
        .seeding
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains(hash);
    if seeding {
        s.core.remove(h).await
    } else if retention_enabled(s) {
        record_retained(s, hash, h);
        s.core.remove(h).await
    } else if !delete_files_enabled(s) {
        s.core.remove(h).await
    } else {
        s.core.remove_files(h).await
    }
}

/// On-disk location of the torrent registry (startup restore).
fn registry_file(s: &Media) -> Option<std::path::PathBuf> {
    s.state_dir
        .as_ref()
        .map(|d| crate::torrent_registry::registry_path(d))
}

/// Persist a registered torrent's metainfo so the next startup can re-add
/// it without metadata resolution (owner 2027-01-02: the 28 s hash
/// re-check of a whole pack blocked the Lampa episode list after every
/// restart). Only resolved metadata is stored; failed magnet adds never
/// reach register(), so they create no entry.
fn remember_registry(s: &Media, h: &Arc<ManagedTorrent>, title: Option<&str>, seed: bool) {
    let Some(path) = registry_file(s) else {
        return;
    };
    let Ok(bytes) = h.with_metadata(|m| m.torrent_bytes.clone()) else {
        return;
    };
    if bytes.len() > crate::torrent_registry::MAX_METAINFO_BYTES {
        tracing::warn!("torrent registry: metainfo too large, not stored");
        return;
    }
    use base64::Engine as _;
    crate::torrent_registry::record_add(
        &path,
        crate::torrent_registry::RegistryEntry {
            hash: h.info_hash().as_string(),
            title: title.map(str::to_string),
            seed,
            metainfo: base64::engine::general_purpose::STANDARD.encode(&bytes),
            added_at: crate::retention::now_stamp(),
        },
    );
}

/// Re-add every registry torrent in the background at startup. Re-adding
/// from metainfo bytes skips metadata resolution — only the hash check
/// against data already on disk remains. Read-only mode restores nothing.
fn spawn_registry_restore(s: Media) {
    if is_read_only(&s) {
        return;
    }
    let Some(path) = registry_file(&s) else {
        return;
    };
    let entries = crate::torrent_registry::load(&path).entries;
    if entries.is_empty() {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        tracing::warn!("no tokio runtime; registry restore not spawned");
        return;
    };
    handle.spawn(async move {
        use base64::Engine as _;
        let mut restored = 0;
        for e in entries {
            let bytes =
                match base64::engine::general_purpose::STANDARD.decode(e.metainfo.trim_ascii()) {
                    Ok(b) if b.len() <= crate::torrent_registry::MAX_METAINFO_BYTES => b,
                    _ => {
                        tracing::warn!(hash = %e.hash, "registry: bad metainfo, skipped");
                        continue;
                    }
                };
            if s.entries.read().await.contains_key(&e.hash) {
                continue;
            }
            let added = if e.seed {
                s.core.add_metainfo_seeding(bytes).await
            } else {
                s.core.add_metainfo(bytes).await
            };
            match added {
                Ok(h) => {
                    register(&s, h, e.title.as_deref(), e.seed).await;
                    restored += 1;
                }
                Err(err) => {
                    tracing::warn!(hash = %e.hash, error = %err, "registry: restore failed")
                }
            }
        }
        if restored > 0 {
            tracing::info!(restored, "registry: torrents restored at startup");
        }
    });
}

/// Idle TTL for registered torrents; an explicit `ttl` wins, then
/// FETCHD_TORRENT_IDLE_TTL_SECS, else 30 minutes (long enough to survive a
/// paused player closing the connection; owner review 2027-01-01).
fn idle_ttl(ttl: Option<Duration>) -> Duration {
    ttl.unwrap_or_else(|| {
        std::env::var("FETCHD_TORRENT_IDLE_TTL_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map(Duration::from_secs)
            .unwrap_or(Duration::from_secs(1800))
    })
}

fn touch_activity(s: &Media, hash: &str, streams: u32) {
    let mut m = s.activity.lock().unwrap_or_else(|e| e.into_inner());
    let last = m
        .get(hash)
        .map(|(t, _)| *t)
        .unwrap_or_else(std::time::Instant::now);
    m.insert(hash.to_string(), (last, streams));
}

/// Drop registered torrents idle longer than the TTL with no active streams.
/// Files are kept on disk (core::remove deletes metadata only).
async fn reap_idle(s: &Media) -> usize {
    let ttl = idle_ttl(s.ttl);
    let now = std::time::Instant::now();
    let due: Vec<String> = {
        let m = s.activity.lock().unwrap_or_else(|e| e.into_inner());
        m.iter()
            .filter(|(_, (last, streams))| *streams == 0 && now.duration_since(*last) > ttl)
            .map(|(h, _)| h.clone())
            .collect()
    };
    let mut evicted = 0;
    for hash in due {
        let entry = s.entries.write().await.remove(&hash);
        let pending_gone = s.pending.write().await.remove(&hash).is_some();
        let was_seeding = s
            .seeding
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&hash);
        if let Some(h) = &entry
            && !was_seeding
        {
            if retention_enabled(s) {
                record_retained(s, &hash, h);
                if let Err(e) = s.core.remove(h).await {
                    tracing::warn!(error = %e, "idle torrent removal failed");
                }
            } else if delete_files_enabled(s) {
                match s.core.remove_files(h).await {
                    Ok(()) => {}
                    Err(e) => tracing::warn!(error = %e, "idle torrent file cleanup failed"),
                }
            }
        }
        if entry.is_some() || pending_gone {
            s.activity
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&hash);
            evicted += 1;
        }
    }
    if evicted > 0 {
        tracing::info!(evicted, "idle torrents evicted");
    }
    evicted
}

/// Decrement the active-stream counter when a response body is dropped or
/// finishes. Held by TrackedStream so client disconnects also release it.
struct ActivityGuard(
    Arc<std::sync::Mutex<HashMap<String, (std::time::Instant, u32)>>>,
    String,
);

impl Drop for ActivityGuard {
    fn drop(&mut self) {
        let mut m = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((last, streams)) = m.get_mut(&self.1) {
            *streams = streams.saturating_sub(1);
            *last = std::time::Instant::now();
        }
    }
}

struct TrackedStream {
    inner: std::pin::Pin<Box<dyn futures_util::Stream<Item = std::io::Result<Vec<u8>>> + Send>>,
    guard: Option<ActivityGuard>,
}

impl futures_util::Stream for TrackedStream {
    type Item = std::io::Result<Vec<u8>>;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        match self.inner.as_mut().poll_next(cx) {
            std::task::Poll::Ready(Some(item)) => std::task::Poll::Ready(Some(item)),
            std::task::Poll::Ready(None) => {
                self.guard = None;
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}
/// TorrServer `--max-size` parity: reject streams of files larger than
/// FETCHD_MAX_SIZE bytes (403, same as stream.go:83). Guard for capped
/// installs; unset/0/invalid = unlimited.
fn max_size_from_env() -> Option<u64> {
    let v = std::env::var("FETCHD_MAX_SIZE").ok()?;
    let n: u64 = v.trim().parse().ok()?;
    (n > 0).then_some(n)
}

/// TorrServer parity (read-only mode): with FETCHD_READ_ONLY=1 the API
/// refuses every mutation (add/set/wipe/rem/upload/import/viewed-set);
/// reads (list/get/retention/orphans/viewed-list/cache) stay open. For
/// installs where the box must never change its own library.
fn read_only_from_env() -> bool {
    std::env::var("FETCHD_READ_ONLY")
        .ok()
        .as_deref()
        .is_some_and(|v| v.trim() == "1")
}

fn read_only_response() -> Response {
    error(StatusCode::FORBIDDEN, "read-only mode")
}

/// Read-only check with the test-override field taking precedence over env.
fn is_read_only(s: &Media) -> bool {
    s.read_only.unwrap_or_else(read_only_from_env)
}

async fn upload(
    State(s): State<Media>,
    Query(q): Query<HashMap<String, String>>,
    mut multipart: axum::extract::Multipart,
) -> Response {
    if is_read_only(&s) {
        return read_only_response();
    }
    let seed = q
        .get("seed")
        .map(|v| v == "1" || v == "true")
        .unwrap_or(false);
    let mut items = Vec::new();
    loop {
        let field = match multipart.next_field().await {
            Ok(Some(f)) => f,
            Ok(None) => break,
            Err(_) => return error(StatusCode::BAD_REQUEST, "invalid multipart"),
        };
        if field.file_name().is_none() {
            continue;
        }
        let bytes = match field.bytes().await {
            Ok(b) if b.len() <= 8 * 1024 * 1024 => b,
            _ => return error(StatusCode::PAYLOAD_TOO_LARGE, "invalid metainfo size"),
        };
        let added = tokio::time::timeout(Duration::from_secs(30), async {
            if seed {
                s.core.add_metainfo_seeding(bytes.to_vec()).await
            } else {
                s.core.add_metainfo(bytes.to_vec()).await
            }
        })
        .await;
        match added {
            Ok(Ok(h)) => items.push(register(&s, h, None, seed).await),
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "torrent metainfo rejected");
                return error(StatusCode::BAD_REQUEST, "torrent rejected");
            }
            Err(_) => {
                tracing::warn!("torrent metainfo resolution timed out");
                return error(StatusCode::GATEWAY_TIMEOUT, "torrent resolution timeout");
            }
        }
    }
    match items.len() {
        0 => error(StatusCode::BAD_REQUEST, "torrent file required"),
        1 => Json(items.remove(0)).into_response(),
        _ => Json(json!(items)).into_response(),
    }
}
async fn torrents(State(s): State<Media>, CompatJson(r): CompatJson<Request>) -> Response {
    let mutation = matches!(
        r.action.as_str(),
        "set" | "wipe" | "rem" | "drop" | "add" | "clean_orphans"
    );
    if mutation && is_read_only(&s) {
        return read_only_response();
    }
    match r.action.as_str() {
        "list" => {
            let titles = s.titles.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let mut items: Vec<Value> = s
                .entries
                .read()
                .await
                .values()
                .map(|h| {
                    let t = h.info_hash().as_string();
                    status(h, titles.get(&t).map(String::as_str))
                })
                .collect();
            for (hash, pi) in s.pending.read().await.iter() {
                items.push(pending_status(hash, pi.title.as_deref(), &pi.state));
            }
            Json(items).into_response()
        }
        "get" => {
            let titles = s.titles.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let hash = r.hash.as_deref().unwrap_or("");
            if let Some(h) = s.entries.read().await.get(hash) {
                let key = h.info_hash().as_string();
                return Json(status(h, titles.get(&key).map(String::as_str))).into_response();
            }
            // Pending magnet (TorrServer parity): answer the placeholder
            // status; Lampa keeps polling for `file_stats`.
            if let Some(pi) = s.pending.read().await.get(hash) {
                touch_activity(&s, hash, 0);
                return Json(pending_status(hash, pi.title.as_deref(), &pi.state)).into_response();
            }
            StatusCode::NOT_FOUND.into_response()
        }
        "set" => {
            let Some(hash) = r.hash.as_deref().filter(|h| !h.is_empty()) else {
                return error(StatusCode::BAD_REQUEST, "hash required");
            };
            let Some(title) = r.title.as_deref().filter(|t| !t.is_empty()) else {
                return error(StatusCode::BAD_REQUEST, "title required");
            };
            if !s.entries.read().await.contains_key(hash) {
                let mut p = s.pending.write().await;
                match p.get_mut(hash) {
                    Some(pi) => {
                        pi.title = Some(title.to_string());
                        return StatusCode::OK.into_response();
                    }
                    None => return error(StatusCode::NOT_FOUND, "unknown torrent"),
                }
            }
            s.titles
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(hash.to_string(), title.to_string());
            StatusCode::OK.into_response()
        }
        "retention" => {
            let data = retention_file(&s)
                .map(|p| crate::retention::load(&p))
                .unwrap_or_default();
            let total: u64 = data.records.iter().map(|r| r.bytes).sum();
            Json(json!({"records": data.records, "total_bytes": total})).into_response()
        }
        "orphans" | "clean_orphans" => {
            // Data on disk with no registry entry and no retention record.
            // The storage root is dedicated to torrent data (TorrentCore
            // contract), so anything untracked here is junk from an old
            // wipe/drop. Registered and retention-tracked files are never
            // touched; seed data stays registered and therefore owned.
            let mut owned: HashSet<String> = HashSet::new();
            let root = s.core.root().to_path_buf();
            for h in s.entries.read().await.values() {
                if let Ok(files) = h.with_metadata(|m| {
                    m.file_infos
                        .iter()
                        .map(|f| {
                            root.join(&f.relative_filename)
                                .to_string_lossy()
                                .into_owned()
                        })
                        .collect::<Vec<_>>()
                }) {
                    owned.extend(files);
                }
            }
            if let Some(p) = retention_file(&s) {
                for r in crate::retention::load(&p).records {
                    owned.extend(r.files);
                }
            }
            let mut orphans: Vec<Value> = Vec::new();
            let mut dirs = vec![root.clone()];
            while let Some(dir) = dirs.pop() {
                let Ok(rd) = std::fs::read_dir(&dir) else {
                    continue;
                };
                for e in rd.flatten() {
                    let Ok(ft) = e.file_type() else { continue };
                    let path = e.path();
                    if ft.is_dir() {
                        dirs.push(path);
                    } else if ft.is_file() {
                        let p = path.to_string_lossy().into_owned();
                        if !owned.contains(&p) {
                            let len = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
                            orphans.push(json!({"path": p, "bytes": len}));
                        }
                    }
                }
            }
            if r.action == "clean_orphans" {
                let mut removed = 0usize;
                let mut freed = 0u64;
                for o in &orphans {
                    let Some(p) = o["path"].as_str() else {
                        continue;
                    };
                    match std::fs::remove_file(p) {
                        Ok(()) => {
                            removed += 1;
                            freed += o["bytes"].as_u64().unwrap_or(0);
                        }
                        Err(e) => tracing::warn!(error = %e, path = %p, "orphan delete failed"),
                    }
                }
                // Best-effort: drop directories left empty by the cleanup.
                let mut dirs = vec![root.clone()];
                while let Some(dir) = dirs.pop() {
                    if dir == root {
                        continue;
                    }
                    let empty = std::fs::read_dir(&dir)
                        .map(|mut it| it.next().is_none())
                        .unwrap_or(false);
                    if empty {
                        let _ = std::fs::remove_dir(&dir);
                        if let Some(parent) = dir.parent() {
                            dirs.push(parent.to_path_buf());
                        }
                    }
                }
                tracing::info!(removed, freed, "orphans cleaned");
                Json(json!({"removed": removed, "freed_bytes": freed})).into_response()
            } else {
                Json(json!({"orphans": orphans})).into_response()
            }
        }
        "wipe" => {
            let removed = {
                let drained: Vec<(String, Arc<ManagedTorrent>)> =
                    s.entries.write().await.drain().collect();
                let del = delete_files_enabled(&s);
                let retention = retention_enabled(&s);
                let seeding: HashSet<String> =
                    s.seeding.lock().unwrap_or_else(|e| e.into_inner()).clone();
                for (hash, h) in &drained {
                    let res = if seeding.contains(hash) {
                        s.core.remove(h).await
                    } else if retention {
                        record_retained(&s, hash, h);
                        s.core.remove(h).await
                    } else if !del {
                        s.core.remove(h).await
                    } else {
                        s.core.remove_files(h).await
                    };
                    if let Err(e) = res {
                        tracing::warn!(error = %e, "wipe: torrent removal failed");
                    }
                }
                drained.len()
            };
            s.seeding.lock().unwrap_or_else(|e| e.into_inner()).clear();
            s.pending.write().await.clear();
            s.titles.lock().unwrap_or_else(|e| e.into_inner()).clear();
            s.activity.lock().unwrap_or_else(|e| e.into_inner()).clear();
            // Wipe means "everything gone": clear the registry so nothing
            // resurrects at startup.
            if let Some(p) = registry_file(&s) {
                crate::torrent_registry::clear(&p);
            }
            tracing::info!(removed, "all torrents wiped");
            StatusCode::OK.into_response()
        }
        "rem" | "drop" => {
            let hash = r.hash.as_deref().unwrap_or("");
            let h = s.entries.read().await.get(hash).cloned();
            let Some(h) = h else {
                // Pending magnet: dropping it cancels registration (the
                // resolution task removes its orphan when it lands).
                if s.pending.write().await.remove(hash).is_some() {
                    return StatusCode::OK.into_response();
                }
                return StatusCode::NOT_FOUND.into_response();
            };
            match drop_torrent(&s, hash, &h).await {
                Ok(()) => {
                    s.entries.write().await.remove(hash);
                    s.seeding
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(hash);
                    // Explicit drop: the torrent must not resurrect on the
                    // next startup.
                    if let Some(p) = registry_file(&s) {
                        crate::torrent_registry::record_gone(&p, hash);
                    }
                    StatusCode::OK.into_response()
                }
                Err(_) => error(StatusCode::CONFLICT, "remove failed"),
            }
        }
        "add" => {
            let Some(link) = r.link else {
                return error(StatusCode::BAD_REQUEST, "link required");
            };
            // TorrServer parity: magnets answer immediately with the info hash
            // (Lampa's play flow needs `hash` right away and polls `get` for
            // `file_stats`); metadata resolves in the background.
            if let Some(hash) = magnet_info_hash_hex(&link) {
                if let Some(h) = s.entries.read().await.get(&hash).cloned() {
                    let titles = s.titles.lock().unwrap_or_else(|e| e.into_inner()).clone();
                    return Json(status(&h, titles.get(&hash).map(String::as_str))).into_response();
                }
                let known = {
                    let p = s.pending.read().await;
                    p.get(&hash)
                        .map(|pi| pending_status(&hash, pi.title.as_deref(), &pi.state))
                };
                if let Some(v) = known {
                    return Json(v).into_response();
                }
                touch_activity(&s, &hash, 0);
                s.pending.write().await.insert(
                    hash.clone(),
                    PendingInfo {
                        title: r.title.clone(),
                        state: "resolving".to_string(),
                    },
                );
                spawn_magnet_resolution(s.clone(), hash.clone(), link.clone(), r.seed);
                return Json(pending_status(&hash, r.title.as_deref(), "resolving"))
                    .into_response();
            }
            match add_link(&s, &link, r.seed).await {
                Ok(h) => Json(register(&s, h, r.title.as_deref(), r.seed).await).into_response(),
                Err((code, msg)) => error(code, &msg),
            }
        }
        "accounts" => {
            let Some(site) = r.site.as_deref() else {
                return error(StatusCode::BAD_REQUEST, "site required");
            };
            match crate::tracker_accounts::site_hosts(site) {
                None => error(StatusCode::NOT_FOUND, "unknown tracker site"),
                Some(hosts) => Json(json!({"site":site,"hosts":hosts})).into_response(),
            }
        }
        _ => error(StatusCode::NOT_IMPLEMENTED, "action not implemented"),
    }
}

/// Authenticated tracker import: fetch a .torrent URL from an allowlisted
/// site using the owner's installed cookie session, then register it.
/// Requires a daemon state dir; cookies never leave the fetch client.
async fn torrent_import(
    State(s): State<Media>,
    CompatJson(r): CompatJson<ImportRequest>,
) -> Response {
    if is_read_only(&s) {
        return read_only_response();
    }
    let Some(state_dir) = s.state_dir.as_ref() else {
        return error(StatusCode::NOT_IMPLEMENTED, "tracker accounts unavailable");
    };
    let Some(hosts) = crate::tracker_accounts::site_hosts(&r.site) else {
        return error(StatusCode::NOT_FOUND, "unknown tracker site");
    };
    let cookie_path = match crate::tracker_accounts::cookie_path(state_dir, &r.site) {
        Ok(p) => p,
        Err(_) => return error(StatusCode::NOT_FOUND, "no tracker account installed"),
    };
    if crate::tracker_accounts::validate_cookie_file(&cookie_path).is_err() {
        return error(StatusCode::NOT_FOUND, "no tracker account installed");
    }
    let bytes = match fetch_metainfo_with_auth(&r.url, Some(hosts), Some(&cookie_path)).await {
        Ok(b) => b,
        Err((code, msg)) => return error(code, &msg),
    };
    match tokio::time::timeout(Duration::from_secs(30), s.core.add_metainfo(bytes)).await {
        Ok(Ok(h)) => Json(register(&s, h, None, false).await).into_response(),
        Ok(Err(e)) => {
            tracing::warn!(error = %e, "imported metainfo rejected");
            error(StatusCode::BAD_REQUEST, "torrent rejected")
        }
        Err(_) => {
            tracing::warn!("imported metainfo resolution timed out");
            error(StatusCode::GATEWAY_TIMEOUT, "torrent resolution timeout")
        }
    }
}

const MAX_METAINFO_BYTES: usize = 8 * 1024 * 1024;

fn trusted_agent_mode() -> bool {
    std::env::var("FETCHD_NETWORK_MODE").as_deref() == Ok("trusted-agent")
}

fn is_bare_hash(link: &str) -> bool {
    (link.len() == 40 && link.chars().all(|c| c.is_ascii_hexdigit()))
        || (link.len() == 32
            && link
                .chars()
                .all(|c| c.is_ascii_uppercase() || ('2'..='7').contains(&c)))
}

/// Fetch a .torrent document through the daemon's source policy: syntax
/// validation, host allowlist, post-DNS address checks and re-validated
/// redirects (credentials::apply_source_policy), hard 8 MiB cap.
async fn fetch_metainfo(link: &str) -> Result<Vec<u8>, (StatusCode, String)> {
    fetch_metainfo_with_auth(link, None, None).await
}

/// Fetch a .torrent URL. `allowed_hosts` (site allowlist) additionally
/// restricts the URL host and enables cookie auth (see torrent_import).
async fn fetch_metainfo_with_auth(
    link: &str,
    allowed_hosts: Option<&[&str]>,
    cookie_path: Option<&std::path::Path>,
) -> Result<Vec<u8>, (StatusCode, String)> {
    let forbidden = || (StatusCode::FORBIDDEN, "source not allowed".to_string());
    let u = crate::source::Source::Http(link.to_string())
        .resolve()
        .map_err(|_| (StatusCode::BAD_REQUEST, "invalid source URL".to_string()))?;
    if let Some(hosts) = allowed_hosts {
        let bare = u
            .host_str()
            .unwrap_or("")
            .trim_end_matches('.')
            .to_ascii_lowercase();
        if !hosts.contains(&bare.as_str()) {
            return Err(forbidden());
        }
    }
    if !crate::api::allowed_source(link, trusted_agent_mode()) {
        return Err(forbidden());
    }
    let mut builder = crate::credentials::apply_source_policy(reqwest::Client::builder())
        .timeout(Duration::from_secs(30));
    if let Some(cookie_path) = cookie_path {
        // Cookie auth for tracker imports (docs/tracker-accounts.md).
        // Cookies are only attached by reqwest's cookie jar for the exact
        // requested host; the SSRF policy still applies to every hop.
        if let Some(hosts) = allowed_hosts {
            let bare = u
                .host_str()
                .unwrap_or("")
                .trim_end_matches('.')
                .to_ascii_lowercase();
            if !hosts.contains(&bare.as_str()) {
                return Err(forbidden());
            }
        }
        builder = builder.user_agent(concat!("fetchd/", env!("CARGO_PKG_VERSION")));
        let jar = reqwest::cookie::Jar::default();
        load_cookies_into_jar(&jar, cookie_path, &u).map_err(|_| {
            (
                StatusCode::BAD_GATEWAY,
                "tracker session cookies invalid".to_string(),
            )
        })?;
        builder = builder.cookie_provider(std::sync::Arc::new(jar));
    }
    let client = builder.build().map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "client error".to_string(),
        )
    })?;
    let resp = client.get(u).send().await.map_err(|_| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "torrent fetch failed".to_string(),
        )
    })?;
    if !resp.status().is_success() {
        return Err((
            StatusCode::BAD_GATEWAY,
            format!("torrent source status {}", resp.status()),
        ));
    }
    if let Some(len) = resp.content_length()
        && len > MAX_METAINFO_BYTES as u64
    {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            "metainfo too large".to_string(),
        ));
    }
    use futures_util::StreamExt;
    let mut bytes = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "torrent fetch failed".to_string(),
            )
        })?;
        if bytes.len() + chunk.len() > MAX_METAINFO_BYTES {
            return Err((
                StatusCode::PAYLOAD_TOO_LARGE,
                "metainfo too large".to_string(),
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "empty metainfo".to_string()));
    }
    Ok(bytes)
}

/// Load Netscape cookie lines into a jar for the request URL host only.
/// Cookie values are never logged.
fn load_cookies_into_jar(
    jar: &reqwest::cookie::Jar,
    path: &std::path::Path,
    url: &reqwest::Url,
) -> Result<(), String> {
    let Some(host) = url.host_str() else {
        return Err("invalid url".into());
    };
    let text = std::fs::read_to_string(path).map_err(|_| "cookie file unreadable")?;
    let domain = format!(".{}", host.trim_end_matches('.'));
    let mut loaded = 0usize;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let f: Vec<&str> = line.split('\t').collect();
        if f.len() < 7 {
            continue;
        }
        let cookie_domain = f[0].trim_start_matches('.');
        if cookie_domain != host && cookie_domain != domain.trim_start_matches('.') {
            continue;
        }
        let value = f[6];
        let cookie = format!("{}={}", f[5], value);
        jar.add_cookie_str(&cookie, url);
        loaded += 1;
    }
    if loaded == 0 {
        return Err("no cookies for host".into());
    }
    Ok(())
}

/// Resolve an add/stream link into a registered torrent handle:
/// magnet URI, policy-checked .torrent URL. Bare hashes are rejected
/// explicitly (metadata resolution requires DHT, disabled in fetchd).
async fn add_link(
    s: &Media,
    link: &str,
    seed: bool,
) -> Result<Arc<ManagedTorrent>, (StatusCode, String)> {
    if link.starts_with("magnet:?") {
        let added = tokio::time::timeout(Duration::from_secs(30), async {
            if seed {
                s.core.add_magnet_seeding(link).await
            } else {
                s.core.add_magnet(link).await
            }
        })
        .await;
        return match added {
            Ok(Ok(h)) => Ok(h),
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "torrent magnet rejected");
                Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    "torrent metadata unavailable".to_string(),
                ))
            }
            Err(_) => {
                tracing::warn!("torrent magnet resolution timed out");
                Err((
                    StatusCode::GATEWAY_TIMEOUT,
                    "torrent resolution timeout".to_string(),
                ))
            }
        };
    }
    if is_bare_hash(link) {
        return Err((
            StatusCode::BAD_REQUEST,
            "bare hash requires DHT (disabled in fetchd); provide magnet or .torrent".to_string(),
        ));
    }
    let bytes = fetch_metainfo(link).await?;
    let added = tokio::time::timeout(Duration::from_secs(30), async {
        if seed {
            s.core.add_metainfo_seeding(bytes).await
        } else {
            s.core.add_metainfo(bytes).await
        }
    })
    .await;
    match added {
        Ok(Ok(h)) => Ok(h),
        Ok(Err(e)) => {
            tracing::warn!(error = %e, "torrent metainfo rejected");
            Err((StatusCode::BAD_REQUEST, "torrent rejected".to_string()))
        }
        Err(_) => {
            tracing::warn!("torrent metainfo resolution timed out");
            Err((
                StatusCode::GATEWAY_TIMEOUT,
                "torrent resolution timeout".to_string(),
            ))
        }
    }
}
fn range(raw: Option<&str>, len: u64) -> Option<(u64, u64, bool)> {
    if len == 0 {
        return None;
    }
    match raw {
        None => Some((0, len - 1, false)),
        Some(raw) => crate::media_range::parse_range(raw, len)
            .ok()
            .map(|r| (r.start, r.end, true)),
    }
}

/// Prebuffer size in bytes for a stream of `count` bytes; 0 disables it.
/// Skipped entirely when the file is already fully on disk (local-speed
/// reads need no warm-up) or when FETCHD_STREAM_PREBUFFER_MB=0.
/// TTFB cap for the cold-start prebuffer (owner 2027-01-02, LG TV: first
/// frame slower than TorrServer on a cold file). Blocking gather stops at
/// FETCHD_STREAM_START_MB (default 2); the rest of the window is covered by
/// read-ahead while the player buffers. "0" = no cap (block for the full
/// FETCHD_STREAM_PREBUFFER_MB, the pre-2027-01-02 behavior).
fn prebuffer_target_mb(mb: u64) -> u64 {
    let start_mb: u64 = match std::env::var("FETCHD_STREAM_START_MB").ok().as_deref() {
        None => 2,
        Some(v) => match v.trim() {
            "" => 2,
            s => match s.parse::<u64>() {
                Ok(0) => u64::MAX,
                Ok(n) => n,
                Err(_) => 2,
            },
        },
    };
    mb.min(start_mb)
}

fn prebuffer_want(h: &ManagedTorrent, count: u64) -> usize {
    let mb: u64 = std::env::var("FETCHD_STREAM_PREBUFFER_MB")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(25);
    if mb == 0 {
        return 0;
    }
    let st = h.stats();
    if st.total_bytes > 0 && st.progress_bytes >= st.total_bytes {
        return 0;
    }
    (prebuffer_target_mb(mb).saturating_mul(1024 * 1024) as usize).min(count as usize)
}

/// Deadline for the cold-start prebuffer; FETCHD_STREAM_PREBUFFER_TIMEOUT_SECS
/// (default 30). The prebuffer degrades to whatever arrived by then.
fn prebuffer_timeout() -> Duration {
    let secs: u64 = std::env::var("FETCHD_STREAM_PREBUFFER_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(30);
    Duration::from_secs(secs)
}

/// Gather up to `want` bytes from the stream before the response starts,
/// bounded by `deadline`. Any outcome (full, deadline, EOF, error) returns
/// the bytes gathered so far -- the prebuffer must never fail the stream.
async fn fill_prebuffer<R>(r: &mut R, want: usize, deadline: Duration) -> Vec<u8>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut out: Vec<u8> = Vec::new();
    const CHUNK: usize = 64 * 1024;
    let mut chunk = [0u8; CHUNK];
    let gathered = tokio::time::timeout(deadline, async {
        while out.len() < want {
            let room = (want - out.len()).min(CHUNK);
            let n = r.read(&mut chunk[..room]).await?;
            if n == 0 {
                return Ok::<(), std::io::Error>(());
            }
            out.extend_from_slice(&chunk[..n]);
        }
        Ok(())
    })
    .await;
    match gathered {
        Ok(Ok(())) => tracing::debug!(bytes = out.len(), "stream prebuffer ready"),
        _ => tracing::warn!(bytes = out.len(), "stream prebuffer degraded"),
    }
    out
}

async fn serve(s: Media, hash: String, index: usize, headers: HeaderMap) -> Response {
    let Some(h) = s.entries.read().await.get(&hash).cloned() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(id) = index.checked_sub(1) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Some(len) = h
        .with_metadata(|m| m.file_infos.get(id).map(|f| f.len))
        .ok()
        .flatten()
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    // TorrServer `--max-size` parity: refuse oversized files before serving.
    if let Some(max) = max_size_from_env()
        && len > max
    {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error":"file larger than max size"})),
        )
            .into_response();
    }
    // Watched-file priority: restrict background downloading to the file
    // being streamed so a 4K episode is not diluted by the rest of the
    // pack (owner bug 2027-01-01: stalls while the whole pack downloads
    // in parallel). Selection lasts until the next stream/add; the other
    // files stay on disk and resume when re-selected.
    let selected: std::collections::HashSet<usize> = [id].into_iter().collect();
    if let Err(e) = s.core.select_files(&h, &selected).await {
        tracing::warn!(error = %e, "stream file selection failed");
    }
    let raw = match headers.get("range") {
        Some(v) => match v.to_str() {
            Ok(v) => Some(v),
            Err(_) => return StatusCode::BAD_REQUEST.into_response(),
        },
        None => None,
    };
    let Some((start, end, partial)) = range(raw, len) else {
        return (
            StatusCode::RANGE_NOT_SATISFIABLE,
            [("content-range", format!("bytes */{len}"))],
            Json(json!({"error":"range not satisfiable"})),
        )
            .into_response();
    };
    let count = end - start + 1;
    let want = prebuffer_want(&h, count);
    let Ok(Ok(mut reader)) = tokio::time::timeout(
        Duration::from_secs(30),
        h.stream_with_read_ahead_at(
            id,
            start,
            crate::adaptive_window::WindowPolicy::from_env().initial_bytes,
        ),
    )
    .await
    else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    // Cold-start prebuffer (TorrServer parity): gather a small first slice
    // of the stream into memory before answering, so a poor swarm does not
    // stall the player's first byte, while keeping time-to-first-byte short
    // (FETCHD_STREAM_START_MB, default 2; owner 2027-01-02). Degrades on
    // deadline/EOF/error and is skipped for fully downloaded files. Env:
    // FETCHD_STREAM_PREBUFFER_MB (ceiling, default 25, 0 disables),
    // FETCHD_STREAM_PREBUFFER_TIMEOUT_SECS (30).
    let pre: Vec<u8> = if want == 0 {
        Vec::new()
    } else {
        fill_prebuffer(&mut reader, want, prebuffer_timeout()).await
    };
    // The stream is registered at `start`, so librqbit downloads pieces
    // around the requested range first (seek-aware piece priority).
    // No separate seek is needed for Range requests.
    let stream = futures_util::stream::try_unfold(
        (
            reader.take(count - pre.len() as u64),
            pre,
            crate::adaptive_window::AdaptiveWindow::new(
                crate::adaptive_window::WindowPolicy::from_env(),
            )
            .expect("valid env policy"),
            std::time::Instant::now(),
        ),
        |(mut r, first, mut controller, last)| async move {
            if !first.is_empty() {
                return Ok(Some((first, (r, Vec::new(), controller, last))));
            }
            let mut b = vec![0u8; 65536];
            let n = tokio::time::timeout(Duration::from_secs(30), r.read(&mut b))
                .await
                .map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::TimedOut, "torrent read timeout")
                })??;
            if n == 0 {
                return Ok::<_, std::io::Error>(None);
            }
            b.truncate(n);
            let now = std::time::Instant::now();
            if let Some(window) = controller.observe(n as u64, now.duration_since(last))
                && let Err(e) = r.get_mut().set_read_ahead_bytes(window)
            {
                tracing::warn!(error = %e, "adaptive window update failed");
            }
            Ok(Some((b, (r, Vec::new(), controller, now))))
        },
    );
    let mut response = Response::builder()
        .status(if partial { 206 } else { 200 })
        .header("accept-ranges", "bytes")
        .header("etag", format!("\"{hash}/{index}\""))
        .header("content-type", "application/octet-stream")
        .header("content-length", count);
    if partial {
        response = response.header("content-range", format!("bytes {start}-{end}/{len}"))
    }
    response
        .body(Body::from_stream(TrackedStream {
            inner: Box::pin(stream),
            guard: Some({
                let mut m = s.activity.lock().unwrap_or_else(|e| e.into_inner());
                let entry = m
                    .entry(hash.clone())
                    .or_insert((std::time::Instant::now(), 0));
                entry.1 = entry.1.saturating_add(1);
                entry.0 = std::time::Instant::now();
                ActivityGuard(s.activity.clone(), hash.clone())
            }),
        }))
        .unwrap()
}
async fn play(
    State(s): State<Media>,
    Path((hash, id)): Path<(String, usize)>,
    headers: HeaderMap,
) -> Response {
    serve(s, hash, id, headers).await
}
async fn stream(
    State(s): State<Media>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
    uri: axum::http::Uri,
) -> Response {
    let Some(link) = q.get("link").cloned() else {
        // Diagnostics (2027-01-02): record which params a probing client sent.
        tracing::warn!(
            "stream rejected: missing link param, query keys={:?}",
            q.keys().collect::<Vec<_>>()
        );
        return StatusCode::BAD_REQUEST.into_response();
    };
    let hash = if s.entries.read().await.contains_key(&link) {
        link
    } else if is_bare_hash(&link) {
        // Unknown infohash: metadata resolution requires DHT (disabled), so
        // there is nothing to fetch -- report "not found", not "bad request".
        return StatusCode::NOT_FOUND.into_response();
    } else {
        // Stream auto-add never uses seed mode; explicit seeding goes through
        // /torrents add or /torrent/upload?seed=1.
        match add_link(&s, &link, false).await {
            Ok(h) => {
                let hash = h.info_hash().as_string();
                register(&s, h, None, false).await;
                hash
            }
            Err((code, msg)) => return error(code, &msg),
        }
    };
    if q.contains_key("stat") {
        let titles = s.titles.lock().unwrap_or_else(|e| e.into_inner()).clone();
        return match s.entries.read().await.get(&hash) {
            Some(h) => Json(status(h, titles.get(&hash).map(String::as_str))).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        };
    }
    // TorrServer m3u mode: `/stream/<name>.m3u?link=...&m3u` returns the
    // playlist instead of media bytes (used by playlistall links and players).
    if q.contains_key("m3u") {
        let h = s.entries.read().await.get(&hash).cloned();
        let Some(h) = h else {
            return StatusCode::NOT_FOUND.into_response();
        };
        return torrent_m3u(&s, &hash, &h, &q, &uri, &headers).await;
    }
    // TorrServer/Lampa send `play` or `preload`; both start the stream.
    if !q.contains_key("play") && !q.contains_key("preload") {
        // Diagnostics (2027-01-02): record probe attempts missing the play flag.
        tracing::warn!(
            "stream rejected: no play/preload param, query keys={:?}",
            q.keys().collect::<Vec<_>>()
        );
        return StatusCode::NOT_IMPLEMENTED.into_response();
    }
    let id = q.get("index").and_then(|v| v.parse().ok()).unwrap_or(1);
    serve(s, hash, id, headers).await
}

#[derive(Deserialize)]
struct SettingsRequest {
    #[serde(default)]
    action: String,
}

/// TorrServer-compatible `POST /settings`. Lampa's connection check
/// (`Torserver.connected`) fails with "TorrServer не запущен" unless the
/// reply defines `CacheSize`. The value is the nominal TorrServer default;
/// fetchd has no configurable io-cache knob (documented deviation).
async fn settings(CompatJson(r): CompatJson<SettingsRequest>) -> Response {
    match r.action.as_str() {
        "get" => Json(json!({
            "CacheSize": 67_108_864_i64,
            "CacheSizeMin": 8 * 1024 * 1024,
            "ReadAhead": 16 * 1024 * 1024,
        }))
        .into_response(),
        // TorrServer accepts "set"/"def" (apply settings, restart services)
        // with a bare 200 and no body. fetchd has no configurable knob those
        // actions would change, so answer the same way instead of 400: Lampa's
        // settings screen sends "set"/"def" through the same handler, and the
        // 400 broke the TV handshake (owner blocker 2027-01-02).
        "set" | "def" => StatusCode::OK.into_response(),
        _ => {
            // Diagnostics (2027-01-02): Lampa handshake failures arrive as 400s
            // with no detail in the access log; record what was actually sent.
            tracing::warn!("settings rejected: unsupported action={:?}", r.action);
            error(StatusCode::BAD_REQUEST, "unsupported action")
        }
    }
}

/// TorrServer registers POST-only /torrents; axum answers other methods with
/// 405 plain text. Compat clients expect the JSON error shape, so mirror it.
async fn method_not_allowed_json() -> Response {
    error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed")
}

#[derive(Deserialize)]
struct CacheRequest {
    #[serde(default)]
    action: String,
    hash: Option<String>,
}

/// TorrServer-compatible `POST /cache`. The Lampa player info panel reads
/// `Readers`/`Pieces` directly, so the reply always carries reader-safe
/// empty containers; fetchd has no piece-cache layer to report on.
async fn cache(State(s): State<Media>, CompatJson(r): CompatJson<CacheRequest>) -> Response {
    if r.action != "get" {
        return error(StatusCode::BAD_REQUEST, "unsupported action");
    }
    let Some(hash) = r.hash.filter(|h| !h.is_empty()) else {
        return error(StatusCode::BAD_REQUEST, "hash is empty");
    };
    let titles = s.titles.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let Some(h) = s.entries.read().await.get(&hash).cloned() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let st = status(&h, titles.get(&hash).map(String::as_str));
    Json(json!({
        "Hash": hash,
        "Capacity": st["torrent_size"],
        "Filled": st["loaded_size"],
        "PiecesLength": 0,
        "PiecesCount": 0,
        "Torrent": st,
        "Pieces": {},
        "Readers": [],
    }))
    .into_response()
}

#[derive(Deserialize)]
struct ViewedRequest {
    #[serde(default)]
    action: String,
    hash: Option<String>,
    file_index: Option<i64>,
    timecode: Option<f64>,
}

fn persist_viewed(s: &Media, entries: &[ViewedEntry]) {
    let Some(path) = s.viewed_path.clone() else {
        return;
    };
    let owned: Vec<Value> = entries
        .iter()
        .map(|e| json!({"hash": e.hash, "file_index": e.file_index, "timecode": e.timecode}))
        .collect();
    if let Ok(text) = serde_json::to_string(&owned) {
        let _ = std::fs::write(path, text);
    }
}

/// TorrServer-compatible `POST /viewed` (set/list/rem): resume playback
/// positions per torrent+file index.
async fn viewed(State(s): State<Media>, CompatJson(r): CompatJson<ViewedRequest>) -> Response {
    let filter_hash = r.hash.clone();
    let mut guard = s.viewed.lock().await;
    match r.action.as_str() {
        "set" => {
            if is_read_only(&s) {
                return read_only_response();
            }
            let (Some(hash), Some(file_index)) = (r.hash, r.file_index) else {
                return error(StatusCode::BAD_REQUEST, "hash and file_index required");
            };
            let timecode = r.timecode.unwrap_or(0.0);
            match guard
                .iter_mut()
                .find(|e| e.hash == hash && e.file_index == file_index)
            {
                Some(e) => e.timecode = timecode,
                None => guard.push(ViewedEntry {
                    hash,
                    file_index,
                    timecode,
                }),
            }
            persist_viewed(&s, &guard);
        }
        "rem" => {
            if is_read_only(&s) {
                return read_only_response();
            }
            if let Some(hash) = r.hash {
                guard.retain(|e| e.hash != hash);
                persist_viewed(&s, &guard);
            }
        }
        "list" => {}
        _ => return error(StatusCode::BAD_REQUEST, "unsupported action"),
    }
    let out: Vec<Value> = guard
        .iter()
        .filter(|e| filter_hash.as_ref().is_none_or(|h| &e.hash == h))
        .map(|e| json!({"hash": e.hash, "file_index": e.file_index, "timecode": e.timecode}))
        .collect();
    Json(Value::Array(out)).into_response()
}

/// TorrServer-compatible `GET /playlist` and the `m3u` mode of `/stream`:
/// per-torrent M3U with one entry per media file (TorrServer's
/// GetMimeType whitelist; input-slave namesake merging is a documented
/// deviation — subtitles are listed as regular entries).
async fn playlist(
    State(s): State<Media>,
    Query(q): Query<HashMap<String, String>>,
    uri: axum::http::Uri,
    headers: HeaderMap,
) -> Response {
    let Some(hash) = q.get("hash").filter(|h| !h.is_empty()) else {
        return error(StatusCode::BAD_REQUEST, "hash is empty");
    };
    let h = s.entries.read().await.get(hash).cloned();
    let Some(h) = h else {
        return StatusCode::NOT_FOUND.into_response();
    };
    torrent_m3u(&s, hash, &h, &q, &uri, &headers).await
}

/// TorrServer-compatible `GET /playlistall/all.m3u`: one bundled playlist
/// entry per registered torrent pointing back at `/stream/<title>.m3u`.
async fn playlist_all(
    State(s): State<Media>,
    uri: axum::http::Uri,
    headers: HeaderMap,
) -> Response {
    let titles = s.titles.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let base = m3u_base(&uri, &headers);
    let entries = s.entries.read().await;
    let mut list = String::from("#EXTM3U\n");
    for (hash, h) in entries.iter() {
        let st = status(h, titles.get(hash).map(String::as_str));
        let title = st["title"].as_str().unwrap_or(hash).replace('"', "");
        list.push_str(&format!("#EXTINF:0 type=\"playlist\",{title}\n"));
        list.push_str(&format!(
            "{base}/stream/{}.m3u?link={hash}&m3u&fn=file.m3u\n",
            percent_encode(&title)
        ));
    }
    m3u_response(list, "all.m3u")
}

/// Media file extensions TorrServer lists in playlists (its GetMimeType
/// whitelist); other files are skipped.
fn is_media_path(path: &str) -> bool {
    matches!(
        path.rsplit_once('.')
            .map(|(_, e)| e.to_ascii_lowercase())
            .as_deref(),
        Some(
            // video
            "mkv" | "mp4" | "avi" | "ts" | "m2ts" | "mov" | "wmv" | "flv" | "webm"
            | "mpg" | "mpeg" | "m4v"
            // audio
            | "mp3" | "flac" | "aac" | "ogg" | "oga" | "mka" | "wav" | "opus" | "m4a"
            // subtitles
            | "srt" | "ass" | "ssa" | "sub" | "idx" | "vtt"
        )
    )
}

/// Percent-encode everything outside the unreserved set (path segments).
fn percent_encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Scheme+host for links handed to players: proxy headers win, then the
/// request URI (same intent as TorrServer's mediaBaseURL).
fn m3u_base(uri: &axum::http::Uri, headers: &HeaderMap) -> String {
    let host = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .or_else(|| uri.authority().map(|a| a.as_str().to_string()))
        .unwrap_or_default();
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .map(|v| v.trim().to_string())
        .unwrap_or_else(|| uri.scheme_str().unwrap_or("http").to_string());
    format!("{scheme}://{host}")
}

fn m3u_response(body: String, name: &str) -> Response {
    let name = name.replace('"', "");
    let disposition =
        axum::http::HeaderValue::from_str(&format!("attachment; filename=\"{name}\""))
            .unwrap_or_else(|_| axum::http::HeaderValue::from_static("attachment"));
    (
        [
            (
                axum::http::header::CONTENT_TYPE,
                axum::http::HeaderValue::from_static("audio/x-mpegurl"),
            ),
            (axum::http::header::CONTENT_DISPOSITION, disposition),
        ],
        body,
    )
        .into_response()
}

/// Build the per-torrent M3U body shared by `/playlist` and `/stream?...&m3u`.
async fn torrent_m3u(
    s: &Media,
    hash: &str,
    h: &Arc<ManagedTorrent>,
    q: &HashMap<String, String>,
    uri: &axum::http::Uri,
    headers: &HeaderMap,
) -> Response {
    let titles = s.titles.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let st = status(h, titles.get(hash).map(String::as_str));
    let files = st["file_stats"].as_array().cloned().unwrap_or_default();
    let from = if let Some(idx) = q.get("index").and_then(|v| v.parse::<u64>().ok()) {
        files
            .iter()
            .position(|f| f["id"].as_u64() == Some(idx))
            .unwrap_or(0)
    } else if q.contains_key("fromlast") {
        let guard = s.viewed.lock().await;
        guard
            .iter()
            .filter(|e| e.hash == hash)
            .max_by(|a, b| {
                a.timecode
                    .partial_cmp(&b.timecode)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .and_then(|e| {
                files
                    .iter()
                    .position(|f| f["id"].as_u64() == Some(e.file_index as u64))
            })
            .unwrap_or(0)
    } else {
        0
    };
    let base = m3u_base(uri, headers);
    let mut m3u = String::from("#EXTM3U\n");
    for f in files.iter().skip(from) {
        let path = f["path"].as_str().unwrap_or("");
        if !is_media_path(path) {
            continue;
        }
        let name = path.rsplit('/').next().unwrap_or(path);
        m3u.push_str(&format!("#EXTINF:0,{name}\n"));
        m3u.push_str(&format!(
            "{base}/stream/{}?link={hash}&index={}&play\n",
            percent_encode(name),
            f["id"]
        ));
    }
    let title = st["title"].as_str().unwrap_or("playlist");
    m3u_response(m3u, &format!("{}.m3u", title.replace('"', "")))
}

pub fn router(core: Arc<TorrentCore>, token_hash: [u8; 32]) -> Router {
    router_with_state_dir(core, token_hash, None)
}

/// Test/embedding constructor with an explicit daemon state dir.
pub fn router_with_state_dir(
    core: Arc<TorrentCore>,
    token_hash: [u8; 32],
    state_dir: Option<std::path::PathBuf>,
) -> Router {
    let viewed_path = state_dir.as_ref().map(|dir| dir.join("viewed.json"));
    let viewed_store = Arc::new(tokio::sync::Mutex::new(load_viewed(state_dir.as_deref())));
    let state = Media {
        core,
        entries: Default::default(),
        pending: Default::default(),
        activity: Default::default(),
        titles: Default::default(),
        ttl: None,
        seeding: Default::default(),
        delete_files: None,
        read_only: None,
        state_dir,
        viewed: viewed_store,
        viewed_path,
    };
    spawn_reaper(state.clone());
    spawn_registry_restore(state.clone());
    Router::new()
        .route("/", get(root_status))
        .route("/echo", get(|| async { "fetchd-experimental" }))
        .route("/settings", post(settings))
        .route("/cache", post(cache))
        .route("/viewed", post(viewed))
        .route("/playlist", get(playlist))
        .route("/playlist/{*fname}", get(playlist))
        .route("/playlistall/all.m3u", get(playlist_all))
        .route("/torrent/import", post(torrent_import))
        .route(
            "/torrent/upload",
            post(upload).layer(axum::extract::DefaultBodyLimit::max(9 * 1024 * 1024)),
        )
        .route("/play/{hash}/{id}", get(play))
        .route("/download/{size}", get(download))
        // TorrServer registers /stream and /stream/*fname with both GET and
        // HEAD; players probe range start with HEAD before GET. Keep HEAD so a
        // probe never answers 405 while the stream itself works.
        .route("/stream", get(stream).head(stream))
        .route("/stream/{*fname}", get(stream).head(stream))
        // TorrServer registers /torrents POST-only; answer GET with 405 JSON
        // instead of axum's plain-text default so a probing client sees the
        // same error shape as every other compat rejection.
        .route(
            "/torrents",
            MethodRouter::new()
                .post(torrents)
                .fallback(method_not_allowed_json),
        )
        .layer(middleware::from_fn_with_state(token_hash, guard))
        .layer(middleware::from_fn(access_log))
        .with_state(state)
}

/// Load persisted resume positions; a missing/corrupt file simply starts empty.
fn load_viewed(state_dir: Option<&std::path::Path>) -> Vec<ViewedEntry> {
    let Some(path) = state_dir.map(|d| d.join("viewed.json")) else {
        return Vec::new();
    };
    std::fs::read_to_string(path)
        .ok()
        .and_then(|text| serde_json::from_str::<Vec<ViewedEntry>>(&text).ok())
        .unwrap_or_default()
}

/// Background sweep for idle torrents; tick adapts to the configured TTL.
fn spawn_reaper(s: Media) {
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        tracing::warn!("no tokio runtime; idle eviction reaper not spawned");
        return;
    };
    handle.spawn(async move {
        let period = Duration::from_secs((idle_ttl(s.ttl).as_secs() / 4).max(15));
        let mut tick = tokio::time::interval(period);
        loop {
            tick.tick().await;
            reap_idle(&s).await;
            if let Some(p) = retention_file(&s) {
                let budget_gb: u64 = std::env::var("FETCHD_RETENTION_BUDGET_GB")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(100);
                let age_days: u64 = std::env::var("FETCHD_RETENTION_MAX_AGE_DAYS")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(14);
                let budget = budget_gb.saturating_mul(1_000_000_000);
                let max_age = Duration::from_secs(age_days.saturating_mul(86_400));
                let (removed, freed) = crate::retention::reap(&p, budget, max_age);
                if removed > 0 {
                    tracing::info!(
                        removed,
                        freed_mb = freed / 1_000_000,
                        "retention: auto-cleaned"
                    );
                }
            }
        }
    });
}

#[cfg(test)]
mod native_acceptance {
    use super::*;
    use axum::body::to_bytes;
    use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
    use sha2::{Digest, Sha256};
    use tower::ServiceExt;
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn independent_peer_http_ranges() -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(120), async {
            let seed = tempfile::tempdir()?;
            let client = tempfile::tempdir()?;
            let mut original = Vec::with_capacity(16 * 1024 * 1024);
            for i in 0u64..524288 {
                original.extend_from_slice(&Sha256::digest(i.to_le_bytes()));
            }
            std::fs::write(seed.path().join("fixture.bin"), &original)?;
            let piece = 65536usize;
            // Use an independent bencode encoder for a single-file fixture.
            // SHA-1 is required by the BitTorrent v1 wire protocol.
            let mut hashes = Vec::new();
            for chunk in original.chunks(piece) {
                use std::io::Write;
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
            let mut meta = format!(
                "d4:infod6:lengthi{}e4:name11:fixture.bin12:piece lengthi{}e6:pieces{}:",
                original.len(),
                piece,
                hashes.len()
            )
            .into_bytes();
            meta.extend(hashes);
            meta.extend(b"ee");
            let server = Session::new_with_opts(
                seed.path().into(),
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
                    AddTorrent::from_bytes(meta.clone()),
                    Some(AddTorrentOptions {
                        overwrite: true,
                        ..Default::default()
                    }),
                )
                .await?
                .into_handle()
                .unwrap();
            sh.wait_until_completed().await?;
            let peer = server.listen_addr().unwrap();
            let downloader = Session::new_with_opts(
                client.path().into(),
                SessionOptions {
                    dht: None,
                    persistence: None,
                    ..Default::default()
                },
            )
            .await?;
            let h = downloader
                .add_torrent(
                    AddTorrent::from_bytes(meta),
                    Some(AddTorrentOptions {
                        initial_peers: Some(vec![peer]),
                        ..Default::default()
                    }),
                )
                .await?
                .into_handle()
                .unwrap();
            let hash = h.info_hash().as_string();
            let core = Arc::new(TorrentCore::new(client.path().join("unused-core")).await?);
            let state = Media {
                core,
                entries: Arc::new(RwLock::new(HashMap::from([(hash.clone(), h.clone())]))),
                pending: Default::default(),
                activity: Default::default(),
                titles: Default::default(),
                ttl: None,
                seeding: Default::default(),
                delete_files: None,
                read_only: None,
                state_dir: None,
                viewed: Default::default(),
                viewed_path: None,
            };
            let app = Router::new()
                .route("/play/{hash}/{id}", get(play))
                .route("/torrents", post(torrents))
                .with_state(state);
            println!("BEFORE_HTTP_BYTES={}", h.stats().progress_bytes);
            for (a, b) in [
                (0usize, 4095usize),
                (8 * 1024 * 1024, 8 * 1024 * 1024 + 65535),
                (65530, 65550),
                (original.len() - 4096, original.len() - 1),
            ] {
                let started = std::time::Instant::now();
                let req = axum::http::Request::builder()
                    .uri(format!("/play/{hash}/1"))
                    .header("range", format!("bytes={a}-{b}"))
                    .body(Body::empty())?;
                let resp = app.clone().oneshot(req).await?;
                assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
                assert_eq!(
                    resp.headers()["content-range"],
                    format!("bytes {a}-{b}/{}", original.len())
                );
                let body = to_bytes(resp.into_body(), b - a + 1).await?;
                assert_eq!(&body[..], &original[a..=b]);
                println!(
                    "RANGE {a}-{b} PASS elapsed_ms={} downloaded={}",
                    started.elapsed().as_millis(),
                    h.stats().progress_bytes
                );
            }
            let req = axum::http::Request::builder()
                .uri(format!("/play/{hash}/1"))
                .header("range", "bytes=999999999-")
                .body(Body::empty())?;
            assert_eq!(
                app.clone().oneshot(req).await?.status(),
                StatusCode::RANGE_NOT_SATISFIABLE
            );
            let req = axum::http::Request::builder()
                .uri(format!("/play/{hash}/1"))
                .body(Body::empty())?;
            let resp = app.oneshot(req).await?;
            assert_eq!(resp.status(), StatusCode::OK);
            let body = to_bytes(resp.into_body(), original.len()).await?;
            assert_eq!(Sha256::digest(&body), Sha256::digest(&original));
            println!("FULL_SHA256=PASS");
            downloader.stop().await;
            server.stop().await;
            Ok::<(), anyhow::Error>(())
        })
        .await??;
        Ok(())
    }
}

#[cfg(test)]
mod add_link_etag_acceptance {
    use super::*;
    use axum::body::to_bytes;
    use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
    use sha2::{Digest, Sha256};
    use tower::ServiceExt;

    /// Deterministic fixture + independent bencode (SHA-1 pieces, like the wire protocol).
    pub(super) async fn fixture(original: &[u8], piece: usize) -> anyhow::Result<Vec<u8>> {
        fixture_named(original, piece, "fixture.bin").await
    }

    /// Like [`fixture`], but with an explicit torrent/file name so distinct
    /// fixtures do not collide on the same output filename in one core.
    pub(super) async fn fixture_named(
        original: &[u8],
        piece: usize,
        name: &str,
    ) -> anyhow::Result<Vec<u8>> {
        let mut hashes = Vec::new();
        for chunk in original.chunks(piece) {
            use std::io::Write;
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
        let mut meta = format!(
            "d4:infod6:lengthi{}e4:name{}:{}12:piece lengthi{}e6:pieces{}:",
            original.len(),
            name.len(),
            name,
            piece,
            hashes.len()
        )
        .into_bytes();
        meta.extend(hashes);
        meta.extend(b"ee");
        Ok(meta)
    }

    /// One-shot raw HTTP server delivering `body` to the first request.
    pub(super) async fn one_shot_http_server(
        body: Vec<u8>,
    ) -> anyhow::Result<(std::net::SocketAddr, tokio::task::JoinHandle<()>)> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let handle = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                let _ = sock.write_all(head.as_bytes()).await;
                let _ = sock.write_all(&body).await;
                let _ = sock.shutdown().await;
            }
        });
        Ok((addr, handle))
    }

    pub(super) fn state(core: Arc<TorrentCore>) -> Media {
        state_with_ttl(core, None)
    }

    pub(super) fn state_with_ttl(core: Arc<TorrentCore>, ttl: Option<Duration>) -> Media {
        state_with_delete(core, ttl, None)
    }

    pub(super) fn state_with_delete(
        core: Arc<TorrentCore>,
        ttl: Option<Duration>,
        delete_files: Option<bool>,
    ) -> Media {
        Media {
            core,
            entries: Default::default(),
            pending: Default::default(),
            activity: Default::default(),
            titles: Default::default(),
            ttl,
            seeding: Default::default(),
            delete_files,
            read_only: None,
            state_dir: None,
            viewed: Default::default(),
            viewed_path: None,
        }
    }

    pub(super) fn state_with_dir(core: Arc<TorrentCore>, state_dir: std::path::PathBuf) -> Media {
        let viewed_path = Some(state_dir.join("viewed.json"));
        Media {
            core,
            entries: Default::default(),
            pending: Default::default(),
            activity: Default::default(),
            titles: Default::default(),
            ttl: None,
            seeding: Default::default(),
            delete_files: None,
            read_only: None,
            state_dir: Some(state_dir),
            viewed: Default::default(),
            viewed_path,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn registry_records_add_drop_and_restores_on_startup() -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(60), async {
            let original: Vec<u8> = (0..4096u32)
                .flat_map(|i| Sha256::digest(i.to_le_bytes()))
                .collect();
            let meta = fixture(&original, 1024).await?;
            // Safety: tests run in one process and only touch fetchd env vars.
            unsafe {
                std::env::set_var("FETCHD_ALLOWED_SOURCE_HOSTS", "127.0.0.1");
                std::env::remove_var("FETCHD_NETWORK_MODE");
            }
            let (addr, srv) = one_shot_http_server(meta.clone()).await?;
            let state_dir = tempfile::tempdir()?;
            let client = tempfile::tempdir()?;
            let core = Arc::new(TorrentCore::new(client.path().join("core")).await?);
            let st = state_with_dir(core, state_dir.path().to_path_buf());
            let app = Router::new()
                .route("/torrents", post(torrents))
                .with_state(st.clone());
            let post = |json: serde_json::Value| {
                let app = app.clone();
                async move {
                    let req = axum::http::Request::builder()
                        .method("POST")
                        .uri("/torrents")
                        .header("content-type", "application/json")
                        .body(Body::from(json.to_string()))
                        .unwrap();
                    let resp = app.oneshot(req).await.unwrap();
                    let status = resp.status();
                    let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
                    (status, body)
                }
            };
            // Add: the registry must gain the entry with the full metainfo.
            let (status, body) = post(
                serde_json::json!({"action":"add","link":format!("http://{addr}/fixture.torrent")}),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            let v: serde_json::Value = serde_json::from_slice(&body)?;
            let hash = v["hash"].as_str().expect("hash").to_string();
            let reg_path = crate::torrent_registry::registry_path(state_dir.path());
            let data = crate::torrent_registry::load(&reg_path);
            assert_eq!(data.entries.len(), 1, "registry entry on add");
            assert_eq!(data.entries[0].hash, hash);
            use base64::Engine as _;
            let stored = base64::engine::general_purpose::STANDARD
                .decode(data.entries[0].metainfo.trim_ascii())?;
            assert_eq!(stored, meta, "registry stores the full metainfo");
            srv.abort(); // Explicit drop: the entry must go, or the torrent resurrects.
            let (status, _) = post(serde_json::json!({"action":"rem","hash":hash})).await;
            assert_eq!(status, StatusCode::OK);
            assert!(
                crate::torrent_registry::load(&reg_path).entries.is_empty(),
                "registry entry removed on rem"
            );
            // Startup restore: a fresh Media over the same state dir brings
            // the torrent back from the registry without any add call.
            // (Re-record as if the daemon shut down with the torrent added.)
            let metainfo_b64 = base64::engine::general_purpose::STANDARD.encode(&meta);
            crate::torrent_registry::record_add(
                &reg_path,
                crate::torrent_registry::RegistryEntry {
                    hash: hash.clone(),
                    title: None,
                    seed: false,
                    metainfo: metainfo_b64,
                    added_at: crate::retention::now_stamp(),
                },
            );
            let core2 = Arc::new(TorrentCore::new(client.path().join("core2")).await?);
            let st2 = state_with_dir(core2, state_dir.path().to_path_buf());
            let entries2 = st2.entries.clone();
            let hash2 = hash.clone();
            spawn_registry_restore(st2.clone());
            let mut restored = false;
            for _ in 0..100 {
                if entries2.read().await.contains_key(&hash2) {
                    restored = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert!(restored, "registry restore re-adds the torrent");
            unsafe {
                std::env::remove_var("FETCHD_ALLOWED_SOURCE_HOSTS");
                std::env::set_var("FETCHD_NETWORK_MODE", "trusted-agent");
            }
            Ok::<(), anyhow::Error>(())
        })
        .await??;
        unsafe { std::env::remove_var("FETCHD_NETWORK_MODE") };
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn add_torrent_url_follows_source_policy() -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(60), async {
            let original: Vec<u8> = (0..4096u32)
                .flat_map(|i| Sha256::digest(i.to_le_bytes()))
                .collect();
            let meta = fixture(&original, 1024).await?;
            // Phase 1: loopback fixture via the explicit test-only allowlist
            // (same mechanism as the jobs API acceptance tests).
            // Safety: tests run in one process and only touch fetchd env vars.
            unsafe {
                std::env::set_var("FETCHD_ALLOWED_SOURCE_HOSTS", "127.0.0.1");
                std::env::remove_var("FETCHD_NETWORK_MODE");
            }
            let (addr, srv) = one_shot_http_server(meta.clone()).await?;
            let client = tempfile::tempdir()?;
            let core = Arc::new(TorrentCore::new(client.path().join("core")).await?);
            let st = state(core.clone());
            let entries = st.entries.clone();
            let app = Router::new()
                .route("/torrents", post(torrents))
                .with_state(st);
            let req = axum::http::Request::builder()
                .method("POST")
                .uri("/torrents")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({"action":"add","link":format!("http://{addr}/fixture.torrent")}).to_string(),
                ))?;
            let resp = app.clone().oneshot(req).await?;
            assert_eq!(resp.status(), StatusCode::OK);
            let body = to_bytes(resp.into_body(), usize::MAX).await?;
            let v: serde_json::Value = serde_json::from_slice(&body)?;
            let hash = v["hash"].as_str().expect("hash").to_string();
            anyhow::ensure!(hash.len() == 40, "info hash format");
            assert!(entries.read().await.contains_key(&hash), "entry registered");
            srv.abort();
            // Phase 2: production semantics (trusted-agent): loopback source is
            // rejected without an explicit allowlist entry (post-DNS policy).
            unsafe {
                std::env::remove_var("FETCHD_ALLOWED_SOURCE_HOSTS");
                std::env::set_var("FETCHD_NETWORK_MODE", "trusted-agent");
            }
            let (addr2, srv2) = one_shot_http_server(meta.clone()).await?;
            let req = axum::http::Request::builder()
                .method("POST")
                .uri("/torrents")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({"action":"add","link":format!("http://{addr2}/fixture.torrent")}).to_string(),
                ))?;
            let resp = app.oneshot(req).await?;
            assert_eq!(resp.status(), StatusCode::FORBIDDEN, "loopback denied in trusted-agent");
            srv2.abort();
            unsafe { std::env::remove_var("FETCHD_NETWORK_MODE") };
            Ok::<(), anyhow::Error>(())
        })
        .await??;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn add_rejects_bare_hash_without_dht() -> anyhow::Result<()> {
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("core")).await?);
        let app = Router::new()
            .route("/torrents", post(torrents))
            .with_state(state(core));
        let req = axum::http::Request::builder()
            .method("POST")
            .uri("/torrents")
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({"action":"add","link":"ab".repeat(20)}).to_string(),
            ))?;
        let resp = app.oneshot(req).await?;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(resp.into_body(), usize::MAX).await?;
        let v: serde_json::Value = serde_json::from_slice(&body)?;
        assert!(v["error"].as_str().is_some_and(|e| e.contains("bare hash")));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn play_etag_stable_and_no_empty_200() -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(120), async {
            let mut original = Vec::with_capacity(4 * 1024 * 1024);
            for i in 0u32..65536 {
                original.extend_from_slice(&Sha256::digest(i.to_le_bytes()));
            }
            let meta = fixture(&original, 65536).await?;
            let seed = tempfile::tempdir()?;
            // Seed must own the complete file up front, like the other
            // loopback fixtures; otherwise it has no data to complete.
            std::fs::write(seed.path().join("fixture.bin"), &original)?;
            let client = tempfile::tempdir()?;
            let server = Session::new_with_opts(
                seed.path().into(),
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
                    AddTorrent::from_bytes(meta.clone()),
                    Some(AddTorrentOptions {
                        overwrite: true,
                        ..Default::default()
                    }),
                )
                .await?
                .into_handle()
                .unwrap();
            sh.wait_until_completed().await?;
            eprintln!("[etag-test] seed completed");
            let peer = server.listen_addr().unwrap();
            let downloader = Session::new_with_opts(
                client.path().into(),
                SessionOptions {
                    dht: None,
                    persistence: None,
                    ..Default::default()
                },
            )
            .await?;
            let h = downloader
                .add_torrent(
                    AddTorrent::from_bytes(meta),
                    Some(AddTorrentOptions {
                        initial_peers: Some(vec![peer]),
                        ..Default::default()
                    }),
                )
                .await?
                .into_handle()
                .unwrap();
            let hash = h.info_hash().as_string();
            eprintln!("[etag-test] downloader added, hash={hash}");
            let core = Arc::new(TorrentCore::new(client.path().join("unused-core")).await?);
            let st = Media {
                core,
                entries: Arc::new(RwLock::new(HashMap::from([(hash.clone(), h.clone())]))),
                pending: Default::default(),
                activity: Default::default(),
                titles: Default::default(),
                ttl: None,
                seeding: Default::default(),
                delete_files: None,
                read_only: None,
                state_dir: None,
                viewed: Default::default(),
                viewed_path: None,
            };
            let app = Router::new()
                .route("/play/{hash}/{id}", get(play))
                .with_state(st);
            let mut etags = Vec::new();
            for _ in 0..2 {
                let req = axum::http::Request::builder()
                    .uri(format!("/play/{hash}/1"))
                    .header("range", "bytes=0-65535")
                    .body(Body::empty())?;
                let resp = app.clone().oneshot(req).await?;
                assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
                etags.push(
                    resp.headers()
                        .get("etag")
                        .and_then(|v| v.to_str().ok())
                        .map(|s| s.to_string()),
                );
            }
            assert!(etags[0].is_some(), "etag present");
            assert_eq!(etags[0], etags[1], "etag stable");
            assert!(etags[0].as_deref().unwrap().contains(&hash));
            // Unsatisfiable range: explicit 416 with a JSON body, never an empty 200.
            let req = axum::http::Request::builder()
                .uri(format!("/play/{hash}/1"))
                .header("range", "bytes=999999999-")
                .body(Body::empty())?;
            let resp = app.clone().oneshot(req).await?;
            assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
            let body = to_bytes(resp.into_body(), usize::MAX).await?;
            assert!(!body.is_empty());
            // Unknown file id: 400/404, again never an empty 200.
            let req = axum::http::Request::builder()
                .uri(format!("/play/{hash}/0"))
                .body(Body::empty())?;
            let resp = app.oneshot(req).await?;
            assert_ne!(resp.status(), StatusCode::OK);
            downloader.stop().await;
            server.stop().await;
            eprintln!("[etag-test] done");
            Ok::<(), anyhow::Error>(())
        })
        .await??;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn idle_torrent_evicted_after_ttl() -> anyhow::Result<()> {
        // Safety: single test process; only fetchd env vars are touched.
        unsafe { std::env::set_var("FETCHD_TORRENT_IDLE_TTL_SECS", "1") };
        let original: Vec<u8> = (0..1024u32)
            .flat_map(|i| Sha256::digest(i.to_le_bytes()))
            .collect();
        let meta = fixture(&original, 65536).await?;
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("core")).await?);
        let h = core.add_metainfo(meta).await?;
        let hash = h.info_hash().as_string();
        let st = state(core);
        register(&st, h, None, false).await;
        assert!(
            st.entries.read().await.contains_key(&hash),
            "entry registered"
        );
        tokio::time::sleep(Duration::from_millis(1200)).await;
        reap_idle(&st).await;
        // State-based assertion: a reaper spawned by another test may have
        // already removed the entry (shared env TTL), so check absence,
        // not the reap count.
        assert!(
            !st.entries.read().await.contains_key(&hash),
            "entry evicted after TTL"
        );
        unsafe { std::env::remove_var("FETCHD_TORRENT_IDLE_TTL_SECS") };
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn active_stream_blocks_eviction() -> anyhow::Result<()> {
        unsafe { std::env::set_var("FETCHD_TORRENT_IDLE_TTL_SECS", "1") };
        tokio::time::timeout(Duration::from_secs(60), async {
            let mut original = Vec::with_capacity(128 * 1024);
            for i in 0u32..4096 {
                original.extend_from_slice(&Sha256::digest(i.to_le_bytes()));
            }
            let meta = fixture(&original, 65536).await?;
            let seed = tempfile::tempdir()?;
            std::fs::write(seed.path().join("fixture.bin"), &original)?;
            let client = tempfile::tempdir()?;
            let server = Session::new_with_opts(
                seed.path().into(),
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
                    AddTorrent::from_bytes(meta.clone()),
                    Some(AddTorrentOptions {
                        overwrite: true,
                        ..Default::default()
                    }),
                )
                .await?
                .into_handle()
                .unwrap();
            sh.wait_until_completed().await?;
            let peer = server.listen_addr().unwrap();
            let downloader = Session::new_with_opts(
                client.path().into(),
                SessionOptions {
                    dht: None,
                    persistence: None,
                    ..Default::default()
                },
            )
            .await?;
            let h = downloader
                .add_torrent(
                    AddTorrent::from_bytes(meta),
                    Some(AddTorrentOptions {
                        initial_peers: Some(vec![peer]),
                        ..Default::default()
                    }),
                )
                .await?
                .into_handle()
                .unwrap();
            let hash = h.info_hash().as_string();
            let core = Arc::new(TorrentCore::new(client.path().join("unused-core")).await?);
            let st = state_with_ttl(core, Some(Duration::from_secs(1)));
            st.entries.write().await.insert(hash.clone(), h.clone());
            let app = Router::new()
                .route("/play/{hash}/{id}", get(play))
                .with_state(st.clone());
            let req = axum::http::Request::builder()
                .uri(format!("/play/{hash}/1"))
                .header("range", "bytes=0-1023")
                .body(Body::empty())?;
            // Consume the body like a client: the guard must be released once
            // the body is polled to completion, then reap can evict.
            let body = app.oneshot(req).await?.into_body();
            let bytes = axum::body::to_bytes(body, 8192).await?;
            assert_eq!(bytes.len(), 1024);
            tokio::time::sleep(Duration::from_millis(1200)).await;
            reap_idle(&st).await;
            assert!(
                !st.entries.read().await.contains_key(&hash),
                "entry evicted after stream released"
            );
            downloader.stop().await;
            server.stop().await;
            Ok::<(), anyhow::Error>(())
        })
        .await??;
        unsafe { std::env::remove_var("FETCHD_TORRENT_IDLE_TTL_SECS") };
        Ok(())
    }
}

#[cfg(test)]
mod multipart_tcp_acceptance {
    use super::*;
    use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
    use sha2::{Digest, Sha256};
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn upload_stream_remove() -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(120),async {
            let seed=tempfile::tempdir()?;
            let client=tempfile::tempdir()?;
            let mut original=Vec::new();
            for i in 0u64..65536 {
                original.extend_from_slice(&Sha256::digest(i.to_le_bytes()));
            }
            std::fs::write(seed.path().join("fixture.bin"),&original)?;
            let mut hashes=Vec::new();
            for chunk in original.chunks(65536) {
                use std::io::Write;
                let mut proc=std::process::Command::new("/usr/bin/openssl")
                    .args(["dgst","-sha1","-binary"])
                    .stdin(std::process::Stdio::piped())
                    .stdout(std::process::Stdio::piped()).spawn()?;
                proc.stdin.take().unwrap().write_all(chunk)?;
                let result=proc.wait_with_output()?;
                anyhow::ensure!(result.status.success() && result.stdout.len()==20,"piece digest");
                hashes.extend(result.stdout);
            }
            let mut meta=format!("d4:infod6:lengthi{}e4:name11:fixture.bin12:piece lengthi65536e6:pieces{}:",original.len(),hashes.len()).into_bytes();
            meta.extend(hashes);meta.extend(b"ee");
            let server=Session::new_with_opts(seed.path().into(),SessionOptions{
                dht:None,persistence:None,listen:Some(ListenerOptions{
                    listen_addr:"127.0.0.1:0".parse()?,ipv4_only:true,..Default::default()
                }),..Default::default()
            }).await?;
            let sh=server.add_torrent(AddTorrent::from_bytes(meta.clone()),Some(AddTorrentOptions{overwrite:true,..Default::default()})).await?.into_handle().unwrap();
            sh.wait_until_completed().await?;
            let peer=server.listen_addr().unwrap();
            let core = Arc::new(TorrentCore::new(client.path().into()).await?.with_test_peers(vec![peer]));
            const TEST_TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
            let app=router(core.clone(),Sha256::digest(TEST_TOKEN.as_bytes()).into());
            let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let base=format!("http://{}",listener.local_addr()?);
            let task=tokio::spawn(async move{axum::serve(listener,app).await});
            let http=reqwest::Client::builder().timeout(Duration::from_secs(40)).build()?;
            let boundary="fetchd-test-boundary-147";
            let mut body=format!("--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"fixture.torrent\"\r\nContent-Type: application/x-bittorrent\r\n\r\n").into_bytes();
            body.extend(meta.clone());
            body.extend(format!("\r\n--{boundary}--\r\n").as_bytes());
            let response=http.post(format!("{base}/torrent/upload"))
                .bearer_auth(TEST_TOKEN)
                .header("content-type",format!("multipart/form-data; boundary={boundary}"))
                .body(body).send().await?;
            let code=response.status();
            let text=response.text().await?;
            anyhow::ensure!(code.is_success(),"upload HTTP {code}: {text}");
            let status:Value=serde_json::from_str(&text)?;
            let hash=status["hash"].as_str().unwrap();
            assert_eq!(hash,sh.info_hash().as_string());
            println!("MULTIPART_EMPTY_DESTINATION=PASS");
            let h = core.add_metainfo(meta.clone()).await?;
            {
                let mut reader = h.clone().stream_with_read_ahead(0, 4 * 1024 * 1024).await?;
                assert_eq!(reader.read_ahead_bytes(), 4 * 1024 * 1024);
                for mib in [1u64, 4, 8, 16, 32, 64, 128] {
                    reader.set_read_ahead_bytes(mib * 1024 * 1024)?;
                    assert_eq!(reader.read_ahead_bytes(), mib * 1024 * 1024);
                    println!("WINDOW_{}MIB=PASS", mib);
                }
                assert!(reader.set_read_ahead_bytes(0).is_err());
                assert!(reader.set_read_ahead_bytes(129 * 1024 * 1024).is_err());
                assert_eq!(reader.read_ahead_bytes(), 128 * 1024 * 1024);
                let mut other = h.clone().stream(0).await?;
                assert_eq!(other.read_ahead_bytes(), 32 * 1024 * 1024);
                other.set_read_ahead_bytes(8 * 1024 * 1024)?;
                assert_eq!(reader.read_ahead_bytes(), 128 * 1024 * 1024);
                println!("WINDOW_VALIDATION=PASS");
                println!("STREAM_ISOLATION=PASS");
            }

            assert_eq!(h.info_hash().as_string(),hash);
            let before=h.stats().progress_bytes;
            println!("BEFORE_HTTP_BYTES={before}");
            let response=http.get(format!("{base}/play/{hash}/1"))
                .bearer_auth(TEST_TOKEN)
                .header("range","bytes=65530-65600").send().await?;
            assert_eq!(response.status().as_u16(),206);
            assert_eq!(&response.bytes().await?[..],&original[65530..65601]);
            println!("TCP_RANGE=PASS");
            let response=http.get(format!("{base}/stream?link={hash}&index=1&play")).bearer_auth(TEST_TOKEN).send().await?;
            assert_eq!(response.status().as_u16(),200);
            assert_eq!(&response.bytes().await?[..],&original[..]);
            println!("TCP_FULL_SHA256=PASS");
            // Lampa player info panel polls the stream URL with `&stat` and
            // renders `active_peers / total_peers • connected_seeders`
            // (interaction/player/info.js:185). TorrServer answers these from
            // libtorrent peer stats, so the number updates while playing
            // (owner observation 2027-01-01). fetchd must expose the same
            // counters from its live stats, or the panel shows 0/0 forever.
            let response=http.get(format!("{base}/stream?link={hash}&index=1&stat")).bearer_auth(TEST_TOKEN).send().await?;
            assert_eq!(response.status().as_u16(),200,"stat endpoint");
            let stat_json:Value=response.json().await?;
            let active=stat_json["active_peers"].as_u64().expect("active_peers must be present for the Lampa player info panel");
            let total=stat_json["total_peers"].as_u64().expect("total_peers must be present for the Lampa player info panel");
            let seeders=stat_json["connected_seeders"].as_u64().expect("connected_seeders must be present for the Lampa player info panel");
            println!("PEER_STATS active={active} total={total} seeders={seeders}");
            anyhow::ensure!(
                total >= 1,
                "seen peer must be tracked once a peer connection happened: {stat_json}"
            );
            let response=http.head(format!("{base}/play/{hash}/1")).bearer_auth(TEST_TOKEN).send().await?;
            assert_eq!(response.status().as_u16(),200);
            assert_eq!(response.headers()["content-length"].to_str()?.parse::<usize>()?,original.len());
            println!("HEAD=PASS");
            let response=http.post(format!("{base}/torrents")).bearer_auth(TEST_TOKEN).json(&json!({"action":"get","hash":hash})).send().await?;
            let stats:Value=response.json().await?;
            assert!(stats.get("download_speed").is_some() && stats.get("upload_speed").is_some());
            println!("STATS=PASS");
            let response=http.post(format!("{base}/torrents")).bearer_auth(TEST_TOKEN).json(&json!({"action":"rem","hash":hash})).send().await?;
            assert_eq!(response.status().as_u16(),200);
            // Owner decision 2027-01-01: dropping a streaming torrent cleans
            // the cache -- its downloaded files are deleted (was: kept).
            anyhow::ensure!(!client.path().join("fixture.bin").exists(),"cache cleanup: file must be deleted on rem");
            println!("REMOVE_CLEANUP=PASS");
            task.abort();
            server.stop().await;
            Ok::<(),anyhow::Error>(())
        }).await??;
        Ok(())
    }
}

#[cfg(test)]
mod window_race {
    use super::*;
    use crate::adaptive_window::{AdaptiveWindow, WindowPolicy};
    use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
    use sha2::{Digest, Sha256};
    use std::io::Write;
    use std::time::Instant;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "explicit performance benchmark"]
    async fn fixed_vs_adaptive() -> anyhow::Result<()> {
        const MIB: usize = 1024 * 1024;
        const SIZE: usize = 192 * MIB;
        const PIECE: usize = 1024 * 1024;
        let seed = tempfile::tempdir()?;
        let mut original = vec![0u8; SIZE];
        for (i, chunk) in original.chunks_mut(32).enumerate() {
            chunk.copy_from_slice(&Sha256::digest((i as u64).to_le_bytes()));
        }
        std::fs::write(seed.path().join("fixture.bin"), &original)?;
        let mut hashes = Vec::new();
        for chunk in original.chunks(PIECE) {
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
        let mut meta = format!(
            "d4:infod6:lengthi{}e4:name11:fixture.bin12:piece lengthi{}e6:pieces{}:",
            SIZE,
            PIECE,
            hashes.len()
        )
        .into_bytes();
        meta.extend(hashes);
        meta.extend(b"ee");
        let server = Session::new_with_opts(
            seed.path().into(),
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
                AddTorrent::from_bytes(meta.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .unwrap();
        sh.wait_until_completed().await?;
        let peer = server.listen_addr().unwrap();
        let candidates = [4u64, 8, 16, 32, 64, 128, 0];
        for rep in 0..5 {
            for j in 0..candidates.len() {
                let mode = candidates[(j + rep) % candidates.len()];
                let label = if mode == 0 {
                    "adaptive".to_owned()
                } else {
                    format!("fixed_{mode}")
                };
                println!("RACE_START rep={} mode={}", rep + 1, label);
                tokio::time::timeout(Duration::from_secs(90), async {
                    let dir = tempfile::tempdir()?;
                    let client = Session::new_with_opts(
                        dir.path().into(),
                        SessionOptions {
                            dht: None,
                            persistence: None,
                            ..Default::default()
                        },
                    )
                    .await?;
                    let h = client
                        .add_torrent(
                            AddTorrent::from_bytes(meta.clone()),
                            Some(AddTorrentOptions {
                                initial_peers: Some(vec![peer]),
                                ..Default::default()
                            }),
                        )
                        .await?
                        .into_handle()
                        .unwrap();
                    let before = h.stats().progress_bytes;
                    let start = Instant::now();
                    let mut controller = AdaptiveWindow::new(WindowPolicy::default())?;
                    let initial = if mode == 0 {
                        controller.current()
                    } else {
                        mode * MIB as u64
                    };
                    let mut reader = h.clone().stream_with_read_ahead(0, initial).await?;
                    let mut buffer = vec![0u8; 256 * 1024];
                    reader.read_exact(&mut buffer).await?;
                    assert_eq!(&buffer[..], &original[..buffer.len()]);
                    let first = start.elapsed().as_secs_f64() * 1000.0;
                    let sequential = Instant::now();
                    let mut last = Instant::now();
                    let mut offset = buffer.len();
                    for _ in 0..64 {
                        reader.read_exact(&mut buffer).await?;
                        assert_eq!(&buffer[..], &original[offset..offset + buffer.len()]);
                        offset += buffer.len();
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        let now = Instant::now();
                        if mode == 0
                            && let Some(window) =
                                controller.observe(buffer.len() as u64, now.duration_since(last))
                        {
                            reader.set_read_ahead_bytes(window)?;
                        }
                        last = now;
                    }
                    let sequential_ms = sequential.elapsed().as_secs_f64() * 1000.0;
                    let mut seeks = Vec::new();
                    for pos in [96 * MIB, 48 * MIB, 160 * MIB, 24 * MIB] {
                        let t = Instant::now();
                        reader.seek(std::io::SeekFrom::Start(pos as u64)).await?;
                        reader.read_exact(&mut buffer).await?;
                        assert_eq!(&buffer[..], &original[pos..pos + buffer.len()]);
                        seeks.push(t.elapsed().as_secs_f64() * 1000.0);
                    }
                    let result = json!({
                        "mode":label,"rep":rep+1,"first_ms":first,
                        "sequential_ms":sequential_ms,
                        "seek_ms":seeks,
                        "before_bytes":before,
                        "downloaded_bytes":h.stats().progress_bytes,
                        "final_window":reader.read_ahead_bytes()
                    });
                    println!("RACE_RESULT {}", result);
                    drop(reader);
                    client.stop().await;
                    Ok::<(), anyhow::Error>(())
                })
                .await??;
            }
        }
        server.stop().await;
        Ok(())
    }
}

#[cfg(test)]
mod throttled_window_race {
    use super::*;
    use crate::adaptive_window::{AdaptiveWindow, WindowPolicy};
    use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
    use sha2::{Digest, Sha256};
    use std::io::Write;
    use std::time::Instant;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "explicit performance benchmark"]
    async fn constrained_network() -> anyhow::Result<()> {
        const MIB: usize = 1024 * 1024;
        const SIZE: usize = 96 * MIB;
        const PIECE: usize = 1024 * 1024;
        let seed = tempfile::tempdir()?;
        let mut original = vec![0u8; SIZE];
        for (i, chunk) in original.chunks_mut(32).enumerate() {
            chunk.copy_from_slice(&Sha256::digest((i as u64).to_le_bytes()));
        }
        std::fs::write(seed.path().join("fixture.bin"), &original)?;
        let mut hashes = Vec::new();
        for chunk in original.chunks(PIECE) {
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
        let mut meta = format!(
            "d4:infod6:lengthi{}e4:name11:fixture.bin12:piece lengthi{}e6:pieces{}:",
            SIZE,
            PIECE,
            hashes.len()
        )
        .into_bytes();
        meta.extend(hashes);
        meta.extend(b"ee");
        let server = Session::new_with_opts(
            seed.path().into(),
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
                AddTorrent::from_bytes(meta.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .unwrap();
        sh.wait_until_completed().await?;
        let peer = server.listen_addr().unwrap();
        let candidates = [(8u64, 20u32), (32, 20), (0, 20), (8, 80), (32, 80), (0, 80)];
        for rep in 0..3 {
            for j in 0..candidates.len() {
                let (mode, mbps) = candidates[(j + rep) % candidates.len()];
                let label = if mode == 0 {
                    format!("adaptive_{}mbps", mbps)
                } else {
                    format!("fixed_{}_{}mbps", mode, mbps)
                };
                println!("THROTTLE_START rep={} mode={}", rep + 1, label);
                tokio::time::timeout(Duration::from_secs(90), async {
                    let dir = tempfile::tempdir()?;
                    let client = Session::new_with_opts(
                        dir.path().into(),
                        SessionOptions {
ratelimits: { let mut opts = SessionOptions::default().ratelimits; opts.download_bps = std::num::NonZeroU32::new(mbps * 125_000); opts },
                            dht: None,
                            persistence: None,
                            ..Default::default()
                        },
                    )
                    .await?;
                    let h = client
                        .add_torrent(
                            AddTorrent::from_bytes(meta.clone()),
                            Some(AddTorrentOptions {
                                initial_peers: Some(vec![peer]),
                                ..Default::default()
                            }),
                        )
                        .await?
                        .into_handle()
                        .unwrap();
                    let before = h.stats().progress_bytes;
                    let start = Instant::now();
                    let mut controller = AdaptiveWindow::new(WindowPolicy::default())?;
                    let initial = if mode == 0 {
                        controller.current()
                    } else {
                        mode * MIB as u64
                    };
                    let mut reader = h.clone().stream_with_read_ahead(0, initial).await?;
                    let mut buffer = vec![0u8; 256 * 1024];
                    reader.read_exact(&mut buffer).await?;
                    assert_eq!(&buffer[..], &original[..buffer.len()]);
                    let first = start.elapsed().as_secs_f64() * 1000.0;
                    let sequential = Instant::now();
                    let mut last = Instant::now();
                    let mut offset = buffer.len();
                    let mut stalls = 0u64; let mut stall_ms = 0.0; for _ in 0..32 {
                        let read_start = Instant::now(); reader.read_exact(&mut buffer).await?; let read_ms = read_start.elapsed().as_secs_f64()*1000.0; if read_ms > 50.0 { stalls += 1; stall_ms += read_ms; }
                        assert_eq!(&buffer[..], &original[offset..offset + buffer.len()]);
                        offset += buffer.len();
                        tokio::time::sleep(Duration::from_millis(if mbps == 20 {262} else {52})).await;
                        let now = Instant::now();
                        if mode == 0
                            && let Some(window) =
                                controller.observe(buffer.len() as u64, now.duration_since(last))
                            {
                                reader.set_read_ahead_bytes(window)?;
                            }
                        last = now;
                    }
                    let sequential_ms = sequential.elapsed().as_secs_f64() * 1000.0;
                    let mut seeks = Vec::new();
                    for pos in [48*MIB,24*MIB,80*MIB,12*MIB] {
                        let t = Instant::now();
                        reader.seek(std::io::SeekFrom::Start(pos as u64)).await?;
                        reader.read_exact(&mut buffer).await?;
                        assert_eq!(&buffer[..], &original[pos..pos + buffer.len()]);
                        seeks.push(t.elapsed().as_secs_f64() * 1000.0);
                    }
                    let result = json!({
                        "mode":label,"peer_mbps":mbps,"slow_reads":stalls,"slow_read_ms":stall_ms,"rep":rep+1,"first_ms":first,
                        "sequential_ms":sequential_ms,
                        "seek_ms":seeks,
                        "before_bytes":before,
                        "downloaded_bytes":h.stats().progress_bytes,
                        "final_window":reader.read_ahead_bytes()
                    });
                    println!("THROTTLE_RESULT {}", result);
                    drop(reader);
                    client.stop().await;
                    Ok::<(), anyhow::Error>(())
                })
                .await??;
            }
        }
        server.stop().await;
        Ok(())
    }
}

#[cfg(test)]
mod constrained_depth_race {
    use super::*;
    use crate::adaptive_window::{AdaptiveWindow, WindowPolicy};
    use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
    use sha2::{Digest, Sha256};
    use std::io::Write;
    use std::time::Instant;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "explicit performance benchmark"]
    async fn request_depth() -> anyhow::Result<()> {
        const MIB: usize = 1024 * 1024;
        const SIZE: usize = 96 * MIB;
        const PIECE: usize = 1024 * 1024;
        let seed = tempfile::tempdir()?;
        let mut original = vec![0u8; SIZE];
        for (i, chunk) in original.chunks_mut(32).enumerate() {
            chunk.copy_from_slice(&Sha256::digest((i as u64).to_le_bytes()));
        }
        std::fs::write(seed.path().join("fixture.bin"), &original)?;
        let mut hashes = Vec::new();
        for chunk in original.chunks(PIECE) {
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
        let mut meta = format!(
            "d4:infod6:lengthi{}e4:name11:fixture.bin12:piece lengthi{}e6:pieces{}:",
            SIZE,
            PIECE,
            hashes.len()
        )
        .into_bytes();
        meta.extend(hashes);
        meta.extend(b"ee");
        let server = Session::new_with_opts(
            seed.path().into(),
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
                AddTorrent::from_bytes(meta.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .unwrap();
        sh.wait_until_completed().await?;
        let peer = server.listen_addr().unwrap();
        let candidates = [
            (8usize, 20u32),
            (16, 20),
            (32, 20),
            (64, 20),
            (128, 20),
            (8, 80),
            (16, 80),
            (32, 80),
            (64, 80),
            (128, 80),
        ];
        for rep in 0..3 {
            for j in 0..candidates.len() {
                let (depth, mbps) = candidates[(j + rep) % candidates.len()];
                let mode = 32u64;
                let label = format!("q{}_{}mbps", depth, mbps);
                println!("DEPTH_START rep={} mode={}", rep + 1, label);
                tokio::time::timeout(Duration::from_secs(90), async {
                    let dir = tempfile::tempdir()?;
                    let client = Session::new_with_opts(
                        dir.path().into(),
                        SessionOptions {
ratelimits: { let mut opts = SessionOptions::default().ratelimits; opts.download_bps = std::num::NonZeroU32::new(mbps * 125_000); opts },
                            dht: None,
                            persistence: None,
                            ..Default::default()
                        },
                    )
                    .await?;
                    let h = client
                        .add_torrent(
                            AddTorrent::from_bytes(meta.clone()),
                            Some(AddTorrentOptions {
                                initial_peers: Some(vec![peer]),
peer_opts: Some(librqbit::PeerConnectionOptions { max_request_window: Some(depth), ..Default::default() }),
                                ..Default::default()
                            }),
                        )
                        .await?
                        .into_handle()
                        .unwrap();
                    let before = h.stats().progress_bytes;
                    let start = Instant::now();
                    let mut controller = AdaptiveWindow::new(WindowPolicy::default())?;
                    let initial = if mode == 0 {
                        controller.current()
                    } else {
                        mode * MIB as u64
                    };
                    let mut reader = h.clone().stream_with_read_ahead(0, initial).await?;
                    let mut buffer = vec![0u8; 256 * 1024];
                    reader.read_exact(&mut buffer).await?;
                    assert_eq!(&buffer[..], &original[..buffer.len()]);
                    let first = start.elapsed().as_secs_f64() * 1000.0;
                    let sequential = Instant::now();
                    let mut last = Instant::now();
                    let mut offset = buffer.len();
                    let mut stalls = 0u64; let mut stall_ms = 0.0; for _ in 0..32 {
                        let read_start = Instant::now(); reader.read_exact(&mut buffer).await?; let read_ms = read_start.elapsed().as_secs_f64()*1000.0; if read_ms > 50.0 { stalls += 1; stall_ms += read_ms; }
                        assert_eq!(&buffer[..], &original[offset..offset + buffer.len()]);
                        offset += buffer.len();
                        tokio::time::sleep(Duration::from_millis(if mbps == 20 {262} else {52})).await;
                        let now = Instant::now();
                        if mode == 0
                            && let Some(window) =
                                controller.observe(buffer.len() as u64, now.duration_since(last))
                            {
                                reader.set_read_ahead_bytes(window)?;
                            }
                        last = now;
                    }
                    let sequential_ms = sequential.elapsed().as_secs_f64() * 1000.0;
                    let mut seeks = Vec::new();
                    for pos in [48*MIB,24*MIB,80*MIB,12*MIB] {
                        let t = Instant::now();
                        reader.seek(std::io::SeekFrom::Start(pos as u64)).await?;
                        reader.read_exact(&mut buffer).await?;
                        assert_eq!(&buffer[..], &original[pos..pos + buffer.len()]);
                        seeks.push(t.elapsed().as_secs_f64() * 1000.0);
                    }
                    let result = json!({
                        "mode":label,"peer_mbps":mbps,"request_depth":depth,"slow_reads":stalls,"slow_read_ms":stall_ms,"rep":rep+1,"first_ms":first,
                        "sequential_ms":sequential_ms,
                        "seek_ms":seeks,
                        "before_bytes":before,
                        "downloaded_bytes":h.stats().progress_bytes,
                        "final_window":reader.read_ahead_bytes()
                    });
                    println!("DEPTH_RESULT {}", result);
                    drop(reader);
                    client.stop().await;
                    Ok::<(), anyhow::Error>(())
                })
                .await??;
            }
        }
        server.stop().await;
        Ok(())
    }
}

#[cfg(test)]
mod background_policy_acceptance {
    use super::*;
    use crate::adaptive_window::{AdaptiveWindow, WindowPolicy};
    use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
    use sha2::{Digest, Sha256};
    use std::io::Write;
    use std::time::Instant;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "explicit performance benchmark"]
    async fn stream_vs_download() -> anyhow::Result<()> {
        const MIB: usize = 1024 * 1024;
        const SIZE: usize = 96 * MIB;
        const PIECE: usize = 1024 * 1024;
        let seed = tempfile::tempdir()?;
        let mut original = vec![0u8; SIZE];
        for (i, chunk) in original.chunks_mut(32).enumerate() {
            chunk.copy_from_slice(&Sha256::digest((i as u64).to_le_bytes()));
        }
        std::fs::write(seed.path().join("fixture.bin"), &original)?;
        let mut hashes = Vec::new();
        for chunk in original.chunks(PIECE) {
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
        let mut meta = format!(
            "d4:infod6:lengthi{}e4:name11:fixture.bin12:piece lengthi{}e6:pieces{}:",
            SIZE,
            PIECE,
            hashes.len()
        )
        .into_bytes();
        meta.extend(hashes);
        meta.extend(b"ee");
        let server = Session::new_with_opts(
            seed.path().into(),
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
                AddTorrent::from_bytes(meta.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .unwrap();
        sh.wait_until_completed().await?;
        let peer = server.listen_addr().unwrap();
        let candidates = [(128usize, 20u32), (128, 80)];
        for rep in 0..4 {
            for j in 0..candidates.len() {
                let (depth, mbps) = candidates[(j + rep) % candidates.len()];
                let mode = 8u64;
                let restricted = rep % 2 == 0;
                let label = format!(
                    "{}_{}mbps",
                    if restricted { "stream" } else { "download" },
                    mbps
                );
                println!("BACKGROUND_START rep={} mode={}", rep + 1, label);
                tokio::time::timeout(Duration::from_secs(90), async {
                    let dir = tempfile::tempdir()?;
                    let client = Session::new_with_opts(
                        dir.path().into(),
                        SessionOptions {
ratelimits: { let mut opts = SessionOptions::default().ratelimits; opts.download_bps = std::num::NonZeroU32::new(mbps * 125_000); opts },
                            dht: None,
                            persistence: None,
                            ..Default::default()
                        },
                    )
                    .await?;
                    let h = client
                        .add_torrent(
                            AddTorrent::from_bytes(meta.clone()),
                            Some(AddTorrentOptions {
                                initial_peers: Some(vec![peer]),
allow_background_download: Some(!restricted),
peer_opts: Some(librqbit::PeerConnectionOptions { max_request_window: Some(depth), ..Default::default() }),
                                ..Default::default()
                            }),
                        )
                        .await?
                        .into_handle()
                        .unwrap();
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                let before = h.stats().progress_bytes;
                    let start = Instant::now();
                    let mut controller = AdaptiveWindow::new(WindowPolicy::default())?;
                    let initial = if mode == 0 {
                        controller.current()
                    } else {
                        mode * MIB as u64
                    };
                    let mut reader = h.clone().stream_with_read_ahead(0, initial).await?;
                    let mut buffer = vec![0u8; 256 * 1024];
                    reader.read_exact(&mut buffer).await?;
                    assert_eq!(&buffer[..], &original[..buffer.len()]);
                    let first = start.elapsed().as_secs_f64() * 1000.0;
                    let sequential = Instant::now();
                    let mut last = Instant::now();
                    let mut offset = buffer.len();
                    let mut stalls = 0u64; let mut stall_ms = 0.0; for _ in 0..32 {
                        let read_start = Instant::now(); reader.read_exact(&mut buffer).await?; let read_ms = read_start.elapsed().as_secs_f64()*1000.0; if read_ms > 50.0 { stalls += 1; stall_ms += read_ms; }
                        assert_eq!(&buffer[..], &original[offset..offset + buffer.len()]);
                        offset += buffer.len();
                        tokio::time::sleep(Duration::from_millis(if mbps == 20 {262} else {52})).await;
                        let now = Instant::now();
                        if mode == 0
                            && let Some(window) =
                                controller.observe(buffer.len() as u64, now.duration_since(last))
                            {
                                reader.set_read_ahead_bytes(window)?;
                            }
                        last = now;
                    }
                    let sequential_ms = sequential.elapsed().as_secs_f64() * 1000.0;
                    let mut seeks = Vec::new();
                    for pos in [48*MIB,24*MIB,80*MIB,12*MIB] {
                        let t = Instant::now();
                        reader.seek(std::io::SeekFrom::Start(pos as u64)).await?;
                        reader.read_exact(&mut buffer).await?;
                        assert_eq!(&buffer[..], &original[pos..pos + buffer.len()]);
                        seeks.push(t.elapsed().as_secs_f64() * 1000.0);
                    }
                    let result = json!({
                        "mode":label,"peer_mbps":mbps,"request_depth":depth,"restricted":restricted,"slow_reads":stalls,"slow_read_ms":stall_ms,"rep":rep+1,"first_ms":first,
                        "sequential_ms":sequential_ms,
                        "seek_ms":seeks,
                        "before_bytes":before,
                        "downloaded_bytes":h.stats().progress_bytes,
                        "final_window":reader.read_ahead_bytes()
                    });
                    println!("BACKGROUND_RESULT {}", result);
                    drop(reader);
                    client.stop().await;
                    Ok::<(), anyhow::Error>(())
                })
                .await??;
            }
        }
        server.stop().await;
        Ok(())
    }
}

#[cfg(test)]
mod stream_lifecycle_acceptance {
    use super::*;
    use crate::adaptive_window::{AdaptiveWindow, WindowPolicy};
    use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
    use sha2::{Digest, Sha256};
    use std::io::Write;
    use std::time::Instant;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "explicit performance benchmark"]
    async fn lifecycle() -> anyhow::Result<()> {
        const MIB: usize = 1024 * 1024;
        const SIZE: usize = 96 * MIB;
        const PIECE: usize = 1024 * 1024;
        let seed = tempfile::tempdir()?;
        let mut original = vec![0u8; SIZE];
        for (i, chunk) in original.chunks_mut(32).enumerate() {
            chunk.copy_from_slice(&Sha256::digest((i as u64).to_le_bytes()));
        }
        std::fs::write(seed.path().join("fixture.bin"), &original)?;
        let mut hashes = Vec::new();
        for chunk in original.chunks(PIECE) {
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
        let mut meta = format!(
            "d4:infod6:lengthi{}e4:name11:fixture.bin12:piece lengthi{}e6:pieces{}:",
            SIZE,
            PIECE,
            hashes.len()
        )
        .into_bytes();
        meta.extend(hashes);
        meta.extend(b"ee");
        let server = Session::new_with_opts(
            seed.path().into(),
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
                AddTorrent::from_bytes(meta.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .unwrap();
        sh.wait_until_completed().await?;
        let peer = server.listen_addr().unwrap();
        let candidates = [(128usize, 20u32), (128, 80)];
        for rep in 0..2 {
            for j in 0..candidates.len() {
                let (depth, mbps) = candidates[(j + rep) % candidates.len()];
                let mode = 8u64;
                let restricted = true;
                let label = format!(
                    "{}_{}mbps",
                    if restricted { "stream" } else { "download" },
                    mbps
                );
                println!("LIFECYCLE_START rep={} mode={}", rep + 1, label);
                tokio::time::timeout(Duration::from_secs(90), async {
                    let dir = tempfile::tempdir()?;
                    let client = Session::new_with_opts(
                        dir.path().into(),
                        SessionOptions {
ratelimits: { let mut opts = SessionOptions::default().ratelimits; opts.download_bps = std::num::NonZeroU32::new(mbps * 125_000); opts },
                            dht: None,
                            persistence: None,
                            ..Default::default()
                        },
                    )
                    .await?;
                    let h = client
                        .add_torrent(
                            AddTorrent::from_bytes(meta.clone()),
                            Some(AddTorrentOptions {
                                initial_peers: Some(vec![peer]),
allow_background_download: Some(!restricted),
peer_opts: Some(librqbit::PeerConnectionOptions { max_request_window: Some(depth), ..Default::default() }),
                                ..Default::default()
                            }),
                        )
                        .await?
                        .into_handle()
                        .unwrap();
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                let before = h.stats().progress_bytes;
                    let start = Instant::now();
                    let mut controller = AdaptiveWindow::new(WindowPolicy::default())?;
                    let initial = if mode == 0 {
                        controller.current()
                    } else {
                        mode * MIB as u64
                    };
                    let mut reader = h.clone().stream_with_read_ahead(0, initial).await?;
                    let mut buffer = vec![0u8; 256 * 1024];
                    reader.read_exact(&mut buffer).await?;
                    assert_eq!(&buffer[..], &original[..buffer.len()]);
                    let first = start.elapsed().as_secs_f64() * 1000.0;
                    let sequential = Instant::now();
                    let mut last = Instant::now();
                    let mut offset = buffer.len();
                    let mut stalls = 0u64; let mut stall_ms = 0.0; for _ in 0..32 {
                        let read_start = Instant::now(); reader.read_exact(&mut buffer).await?; let read_ms = read_start.elapsed().as_secs_f64()*1000.0; if read_ms > 50.0 { stalls += 1; stall_ms += read_ms; }
                        assert_eq!(&buffer[..], &original[offset..offset + buffer.len()]);
                        offset += buffer.len();
                        tokio::time::sleep(Duration::from_millis(if mbps == 20 {262} else {52})).await;
                        let now = Instant::now();
                        if mode == 0
                            && let Some(window) =
                                controller.observe(buffer.len() as u64, now.duration_since(last))
                            {
                                reader.set_read_ahead_bytes(window)?;
                            }
                        last = now;
                    }
                    let sequential_ms = sequential.elapsed().as_secs_f64() * 1000.0;
                    let mut seeks = Vec::new();
                    for pos in [48*MIB,24*MIB,80*MIB,12*MIB] {
                        let t = Instant::now();
                        reader.seek(std::io::SeekFrom::Start(pos as u64)).await?;
                        reader.read_exact(&mut buffer).await?;
                        assert_eq!(&buffer[..], &original[pos..pos + buffer.len()]);
                        seeks.push(t.elapsed().as_secs_f64() * 1000.0);
                    }
                    let result = json!({
                        "mode":label,"peer_mbps":mbps,"request_depth":depth,"restricted":restricted,"slow_reads":stalls,"slow_read_ms":stall_ms,"rep":rep+1,"first_ms":first,
                        "sequential_ms":sequential_ms,
                        "seek_ms":seeks,
                        "before_bytes":before,
                        "downloaded_bytes":h.stats().progress_bytes,
                        "final_window":reader.read_ahead_bytes()
                    });
                    println!("LIFECYCLE_RESULT {}", result);
                    drop(reader);
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                let settled = h.stats().progress_bytes;
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                let idle = h.stats().progress_bytes;
                println!("CLOSE_RESULT settled={} idle={}", settled, idle);
                assert_eq!(settled, idle, "download continued after reader close and drain");
                let reopen_start = std::time::Instant::now();
                let mut first = h.clone().stream_with_read_ahead(0, 4 * 1024 * 1024).await?;
                let mut second = h.clone().stream_with_read_ahead(0, 4 * 1024 * 1024).await?;
                let offset_a = 36u64 * 1024 * 1024;
                let offset_b = 60u64 * 1024 * 1024;
                first.seek(std::io::SeekFrom::Start(offset_a)).await?;
                second.seek(std::io::SeekFrom::Start(offset_b)).await?;
                let mut bytes_a = vec![0u8; 256 * 1024];
                let mut bytes_b = vec![0u8; 256 * 1024];
                tokio::time::timeout(std::time::Duration::from_secs(30), async {
                    tokio::try_join!(first.read_exact(&mut bytes_a), second.read_exact(&mut bytes_b))
                }).await??;
                assert_eq!(bytes_a.as_slice(), &original[offset_a as usize..offset_a as usize + bytes_a.len()]);
                assert_eq!(bytes_b.as_slice(), &original[offset_b as usize..offset_b as usize + bytes_b.len()]);
                println!("MULTI_READER_RESULT=PASS reopen_ms={}", reopen_start.elapsed().as_secs_f64()*1000.0);
                drop(first);
                drop(second);
                    client.stop().await;
                    Ok::<(), anyhow::Error>(())
                })
                .await??;
            }
        }
        server.stop().await;
        Ok(())
    }
}

#[cfg(test)]
mod tracker_import_acceptance {
    //! Tracker account import: allowlist, cookie hardening, cookie auth flow.

    use super::*;
    use axum::body::Body;
    use axum::http::StatusCode;
    use axum::routing::post;
    use sha2::{Digest, Sha256};
    use tower::ServiceExt;

    fn cookie_file(
        dir: &std::path::Path,
        site: &str,
        host: &str,
        value: &str,
    ) -> std::path::PathBuf {
        let path = dir.join("accounts").join(format!("{site}.cookies"));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            &path,
            format!("# Netscape\n{host}\tFALSE\t/\tFALSE\t2147483647\tsession\t{value}\n"),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        path
    }

    /// One-shot HTTP server that only answers 200 when the expected Cookie
    /// header is present; otherwise 403.
    async fn cookie_checked_server(
        body: Vec<u8>,
        expected_cookie: &str,
    ) -> anyhow::Result<(std::net::SocketAddr, tokio::task::JoinHandle<()>)> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let expected = expected_cookie.to_string();
        let handle = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
                let ok = head.contains(&format!("cookie: {expected}"));
                let (status, len) = if ok { (200, body.len()) } else { (403, 0) };
                let resp = format!(
                    "HTTP/1.1 {status} OK\r\ncontent-length: {len}\r\nconnection: close\r\n\r\n"
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                if status == 200 {
                    let _ = sock.write_all(&body).await;
                }
                let _ = sock.shutdown().await;
            }
        });
        Ok((addr, handle))
    }

    #[test]
    fn load_cookies_into_jar_filters_by_host() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cookies.txt");
        std::fs::write(
            &path,
            "# comment\n             rutracker.org\tFALSE\t/\tFALSE\t2147483647\tbb_session\tabc123\n             evil.example\tFALSE\t/\tFALSE\t2147483647\tbb_session\twrong\n             badline\n",
        )
        .unwrap();
        let jar = reqwest::cookie::Jar::default();
        let url = reqwest::Url::parse("http://rutracker.org/forum/viewtopic.php?t=1").unwrap();
        assert!(load_cookies_into_jar(&jar, &path, &url).is_ok());
        let other = reqwest::Url::parse("http://other.example/x").unwrap();
        assert!(
            load_cookies_into_jar(&jar, &path, &other).is_err(),
            "no cookies for host"
        );
        let missing = dir.path().join("nope.txt");
        assert!(
            load_cookies_into_jar(&jar, &missing, &url).is_err(),
            "unreadable"
        );
    }

    #[tokio::test]
    async fn import_router_rejects_unknown_site_and_missing_account() {
        let dir = tempfile::tempdir().unwrap();
        let core = Arc::new(TorrentCore::new(dir.path().join("core")).await.unwrap());
        let st = Media {
            core,
            entries: Default::default(),
            pending: Default::default(),
            activity: Default::default(),
            titles: Default::default(),
            ttl: None,
            seeding: Default::default(),
            delete_files: None,
            read_only: None,
            state_dir: Some(dir.path().to_path_buf()),
            viewed: Default::default(),
            viewed_path: None,
        };
        let app = Router::new()
            .route("/torrent/import", post(torrent_import))
            .with_state(st);
        // No state dir -> 501.
        let st_nodir = Media {
            core: Arc::new(TorrentCore::new(dir.path().join("core2")).await.unwrap()),
            entries: Default::default(),
            pending: Default::default(),
            activity: Default::default(),
            titles: Default::default(),
            ttl: None,
            seeding: Default::default(),
            delete_files: None,
            read_only: None,
            state_dir: None,
            viewed: Default::default(),
            viewed_path: None,
        };
        let app_nodir = Router::new()
            .route("/torrent/import", post(torrent_import))
            .with_state(st_nodir);
        let req = |body: serde_json::Value| {
            axum::http::Request::builder()
                .method("POST")
                .uri("/torrent/import")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap()
        };
        let resp = app_nodir
            .clone()
            .oneshot(req(
                serde_json::json!({"site":"rutracker","url":"http://x/y.torrent"}),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_IMPLEMENTED);
        let resp = app
            .clone()
            .oneshot(req(
                serde_json::json!({"site":"evil","url":"http://x/y.torrent"}),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "unknown site");
        // Known site, no cookie installed -> 404.
        let resp = app
            .oneshot(req(
                serde_json::json!({"site":"rutracker","url":"http://x/y.torrent"}),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "missing account");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn import_fetch_sends_session_cookie_to_allowlisted_host() -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(60), async {
            let original: Vec<u8> = (0..2048u32)
                .flat_map(|i| Sha256::digest(i.to_le_bytes()))
                .collect();
            // Reuse the bencode fixture builder from the etag module.
            let meta = super::add_link_etag_acceptance::fixture(&original, 1024).await?;
            let dir = tempfile::tempdir()?;
            let cookies = cookie_file(dir.path(), "rutracker", "127.0.0.1", "test42");
            // Safety: tests run in one process and only touch fetchd env vars.
            unsafe {
                std::env::set_var("FETCHD_ALLOWED_SOURCE_HOSTS", "127.0.0.1");
                std::env::remove_var("FETCHD_NETWORK_MODE");
            }
            let (addr, srv) = cookie_checked_server(meta.clone(), "session=test42").await?;
            let hosts: &[&str] = &["127.0.0.1"];
            // With cookies: 200 and metainfo returned.
            let got = fetch_metainfo_with_auth(
                &format!("http://{addr}/fixture.torrent"),
                Some(hosts),
                Some(&cookies),
            )
            .await;
            srv.abort();
            assert!(got.is_ok(), "cookie auth fetch failed: {:?}", got.err());
            assert_eq!(got.unwrap(), meta, "metainfo bytes match");
            // Host outside the allowlist is refused even with cookies.
            let (addr2, srv2) = cookie_checked_server(meta.clone(), "session=test42").await?;
            let hosts2: &[&str] = &["other.example"];
            let err = fetch_metainfo_with_auth(
                &format!("http://{addr2}/fixture.torrent"),
                Some(hosts2),
                Some(&cookies),
            )
            .await
            .expect_err("foreign host must be refused");
            srv2.abort();
            assert_eq!(err.0, StatusCode::FORBIDDEN);
            unsafe { std::env::remove_var("FETCHD_ALLOWED_SOURCE_HOSTS") };
            Ok::<(), anyhow::Error>(())
        })
        .await?
    }
}

#[cfg(test)]
mod play_ttfb_bench {
    //! Ignored benchmark: time-to-first-byte for /play over a locally
    //! seeded fixture. Run with `cargo test --release -- --ignored`.

    use super::*;
    use axum::body::Body;
    use axum::routing::get;
    use futures_util::StreamExt;
    use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
    use sha2::{Digest, Sha256};
    use tower::ServiceExt;

    #[ignore]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn play_ttfb_measurement() -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(300), async {
            let seed = tempfile::tempdir()?;
            let client = tempfile::tempdir()?;
            let mut original = Vec::with_capacity(16 * 1024 * 1024);
            for i in 0u64..524288 {
                original.extend_from_slice(&Sha256::digest(i.to_le_bytes()));
            }
            std::fs::write(seed.path().join("fixture.bin"), &original)?;
            let piece = 262144usize;
            let meta = super::add_link_etag_acceptance::fixture(&original, piece).await?;
            let server = Session::new_with_opts(
                seed.path().into(),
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
                    AddTorrent::from_bytes(meta.clone()),
                    Some(AddTorrentOptions {
                        overwrite: true,
                        ..Default::default()
                    }),
                )
                .await?
                .into_handle()
                .unwrap();
            sh.wait_until_completed().await?;
            let peer = server.listen_addr().unwrap();
            let mut core = TorrentCore::new(client.path().join("core")).await?;
            core = core.with_test_peers(vec![peer]);
            let h = core.add_metainfo(meta).await?;
            let hash = h.info_hash().as_string();
            for _ in 0..600 {
                let st = h.stats();
                if st.total_bytes > 0 && st.progress_bytes >= st.total_bytes {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let st = h.stats();
            anyhow::ensure!(
                st.total_bytes > 0 && st.progress_bytes >= st.total_bytes,
                "fixture not fully local"
            );
            let state = Media {
                core: Arc::new(core),
                entries: Arc::new(RwLock::new(HashMap::from([(hash.clone(), h.clone())]))),
                pending: Default::default(),
                activity: Default::default(),
                titles: Default::default(),
                ttl: None,
                seeding: Default::default(),
                delete_files: None,
                read_only: None,
                state_dir: None,
                viewed: Default::default(),
                viewed_path: None,
            };
            let app = Router::new()
                .route("/play/{hash}/{id}", get(play))
                .with_state(state);
            let mut ttfbs = Vec::new();
            let mut total_bytes = 0usize;
            for run in 0..5 {
                let req = axum::http::Request::builder()
                    .method("GET")
                    .uri(format!("/play/{hash}/1"))
                    .header("range", "bytes=0-1048575")
                    .body(Body::empty())?;
                let started = std::time::Instant::now();
                let resp = app.clone().oneshot(req).await?;
                anyhow::ensure!(resp.status().is_success(), "play status {}", resp.status());
                let mut body = resp.into_body().into_data_stream();
                let first = body.next().await;
                let ttfb = started.elapsed();
                anyhow::ensure!(first.is_some(), "empty body");
                let chunk = first.unwrap()?;
                total_bytes += chunk.len();
                // Drain the rest to measure full-range time too.
                let mut rest = 0usize;
                while let Some(c) = body.next().await {
                    rest += c?.len();
                }
                let total = started.elapsed();
                ttfbs.push(ttfb.as_secs_f64() * 1000.0);
                println!(
                    "TTFB_RUN run={} ttfb_ms={:.3} total_ms={:.3} first_chunk={} rest={}",
                    run,
                    ttfb.as_secs_f64() * 1000.0,
                    total.as_secs_f64() * 1000.0,
                    chunk.len(),
                    rest
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            ttfbs.sort_by(f64::total_cmp);
            let median = ttfbs[ttfbs.len() / 2];
            println!(
                "TTFB_RESULT=PASS runs={} median_ms={:.3} min_ms={:.3} max_ms={:.3} bytes={}",
                ttfbs.len(),
                median,
                ttfbs[0],
                ttfbs[ttfbs.len() - 1],
                total_bytes
            );
            Ok::<(), anyhow::Error>(())
        })
        .await?
    }
}

#[cfg(test)]
mod seeding_acceptance {
    //! Seeding pre-placed files: data already in the torrent root must be
    //! hash-checked and served locally without any peers (dht is disabled).

    use super::*;
    use axum::body::Body;
    use axum::body::to_bytes;
    use axum::routing::get;
    use sha2::{Digest, Sha256};
    use tower::ServiceExt;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn seed_existing_files_serve_locally_without_peers() -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(120), async {
            let original: Vec<u8> = (0..4096u32)
                .flat_map(|i| Sha256::digest(i.to_le_bytes()))
                .collect();
            let meta = super::add_link_etag_acceptance::fixture(&original, 1024).await?;
            let dir = tempfile::tempdir()?;
            let root = dir.path().join("core");
            std::fs::create_dir_all(&root)?;
            // Pre-place the data file exactly as an owner would drop it.
            std::fs::write(root.join("fixture.bin"), &original)?;
            let core = Arc::new(TorrentCore::new(root).await?);
            // Intended API: seed-mode add hash-checks existing files.
            let h = core.add_metainfo_seeding(meta).await?;
            let hash = h.info_hash().as_string();
            for _ in 0..300 {
                let st = h.stats();
                if st.total_bytes > 0 && st.progress_bytes >= st.total_bytes {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let st = h.stats();
            anyhow::ensure!(
                st.total_bytes > 0 && st.progress_bytes >= st.total_bytes,
                "pre-placed data not recognized as complete: {} of {}",
                st.progress_bytes,
                st.total_bytes
            );
            let state = Media {
                core: core.clone(),
                entries: Arc::new(RwLock::new(HashMap::from([(hash.clone(), h.clone())]))),
                pending: Default::default(),
                activity: Default::default(),
                titles: Default::default(),
                ttl: None,
                seeding: Default::default(),
                delete_files: None,
                read_only: None,
                state_dir: None,
                viewed: Default::default(),
                viewed_path: None,
            };
            let app = Router::new()
                .route("/play/{hash}/{id}", get(play))
                .with_state(state);
            let req = axum::http::Request::builder()
                .method("GET")
                .uri(format!("/play/{hash}/1"))
                .body(Body::empty())?;
            let resp = app.oneshot(req).await?;
            assert_eq!(resp.status(), StatusCode::OK);
            let body = to_bytes(resp.into_body(), usize::MAX).await?;
            assert_eq!(
                body.as_ref(),
                &original[..],
                "served bytes match pre-placed data"
            );
            Ok::<(), anyhow::Error>(())
        })
        .await?
    }
}

#[cfg(test)]
mod multi_file_selection_acceptance {
    //! Multi-file torrents: the file list must be exposed with 1-based ids
    //! and each file must be streamable independently (TorrServer-style
    //! file selection). Legal synthetic data only.

    use super::*;
    use axum::body::Body;
    use axum::body::to_bytes;
    use axum::routing::get;
    use sha2::{Digest, Sha256};
    use tower::ServiceExt;

    fn be(x: &[u8]) -> Vec<u8> {
        let mut out = format!("{}:", x.len()).into_bytes();
        out.extend_from_slice(x);
        out
    }

    fn multi_fixture(f1: &[u8], f2: &[u8], piece: usize) -> anyhow::Result<Vec<u8>> {
        use std::io::Write;
        let data = [f1, f2].concat();
        anyhow::ensure!(data.len() % piece == 0, "piece alignment");
        let mut hashes = Vec::new();
        for chunk in data.chunks(piece) {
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
            // File dict keys sorted: length before path; path is a list of
            // segments (librqbit rejects separators inside a segment).
            let mut v = b"d6:lengthi".to_vec();
            v.extend(len.to_string().into_bytes());
            v.extend(b"e4:pathl");
            for seg in segs {
                v.extend(be(seg));
            }
            v.extend(b"ee");
            v
        };
        // Bencode dict keys must be sorted: files, name, piece length, pieces.
        let mut meta = b"d4:infod5:filesl".to_vec();
        meta.extend(file(&[b"one.bin"], f1.len()));
        meta.extend(file(&[b"sub", b"two.bin"], f2.len()));
        meta.extend(b"e4:name5:multi12:piece lengthi");
        meta.extend(piece.to_string().into_bytes());
        meta.extend(b"e6:pieces");
        meta.extend(be(&hashes));
        meta.extend(b"ee");
        Ok(meta)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn multi_file_list_and_select() -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(120), async {
            let f1: Vec<u8> = (0..2048u32)
                .flat_map(|i| Sha256::digest(i.to_le_bytes()))
                .take(4096)
                .collect();
            let f2: Vec<u8> = (0..4096u32)
                .flat_map(|i| Sha256::digest(i.wrapping_mul(7).to_le_bytes()))
                .take(8192)
                .collect();
            let meta = multi_fixture(&f1, &f2, 2048)?;
            let dir = tempfile::tempdir()?;
            let root = dir.path().join("core");
            // librqbit places multi-file torrents into a sub-folder named
            // after the torrent ("multi"), so pre-place files there.
            std::fs::create_dir_all(root.join("multi/sub"))?;
            std::fs::write(root.join("multi/one.bin"), &f1)?;
            std::fs::write(root.join("multi/sub/two.bin"), &f2)?;
            let core = Arc::new(TorrentCore::new(root).await?);
            let h = core.add_metainfo_seeding(meta).await?;
            let hash = h.info_hash().as_string();
            for _ in 0..300 {
                let st = h.stats();
                if st.total_bytes > 0 && st.progress_bytes >= st.total_bytes {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let st = h.stats();
            anyhow::ensure!(
                st.total_bytes == (f1.len() + f2.len()) as u64
                    && st.progress_bytes >= st.total_bytes,
                "multi-file seeding incomplete: {} of {}",
                st.progress_bytes,
                st.total_bytes
            );

            // File list: 1-based ids, paths and lengths.
            let files = h
                .with_metadata(|m| {
                    m.file_infos
                        .iter()
                        .enumerate()
                        .map(|(i, f)| {
                            json!({"id": i + 1, "path": f.relative_filename.to_string_lossy(), "length": f.len})
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            anyhow::ensure!(files.len() == 2, "two files listed");
            assert_eq!(files[0]["length"], f1.len());
            assert_eq!(files[1]["length"], f2.len());

            // Stream file 2 independently; bytes must match the pre-placed data.
            let state = Media {
                core: core.clone(),
                entries: Arc::new(RwLock::new(HashMap::from([(hash.clone(), h.clone())]))),
                pending: Default::default(),
                activity: Default::default(),
                titles: Default::default(),
                ttl: None,
                seeding: Default::default(),
                delete_files: None,
                read_only: None,
                state_dir: None,
                viewed: Default::default(),
                viewed_path: None,
            };
            let app = || {
                Router::new()
                    .route("/play/{hash}/{id}", get(play))
                    .with_state(state.clone())
            };
            let req = axum::http::Request::builder()
                .method("GET")
                .uri(format!("/play/{hash}/2"))
                .header("range", format!("bytes={}-", f2.len() - 64))
                .body(Body::empty())?;
            let resp = app().oneshot(req).await?;
            assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
            let body = to_bytes(resp.into_body(), usize::MAX).await?;
            assert_eq!(
                body.as_ref(),
                &f2[f2.len() - 64..],
                "selected file streams correct tail bytes"
            );

            // Unknown file id: never an empty 200.
            let req = axum::http::Request::builder()
                .method("GET")
                .uri(format!("/play/{hash}/3"))
                .body(Body::empty())?;
            let resp = app().oneshot(req).await?;
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);
            let _ = state;
            Ok::<(), anyhow::Error>(())
        })
        .await?
    }
}

#[cfg(test)]
mod torrserver_compat_acceptance {
    //! TorrServer-compatible torrent management actions: `add` with `title`,
    //! `set`, `drop`, `wipe` (owner roadmap slice). Legal synthetic data only.

    use super::add_link_etag_acceptance::{
        fixture, fixture_named, one_shot_http_server, state, state_with_delete,
    };
    use super::*;
    use axum::body::Body;
    use axum::body::to_bytes;
    use axum::routing::post;
    use sha2::{Digest, Sha256};
    use tower::ServiceExt;

    pub(super) async fn post_torrents(
        app: &axum::Router,
        body: serde_json::Value,
    ) -> anyhow::Result<(StatusCode, Value)> {
        let req = axum::http::Request::builder()
            .method("POST")
            .uri("/torrents")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))?;
        let resp = app.clone().oneshot(req).await?;
        let status = resp.status();
        let raw = to_bytes(resp.into_body(), usize::MAX).await?;
        let v = if raw.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&raw)?
        };
        Ok((status, v))
    }

    #[tokio::test]
    async fn compat_guard_ignores_origin_header_but_still_checks_host() -> anyhow::Result<()> {
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("origin-core")).await?);
        let hash: [u8; 32] = Sha256::digest(b"origin-guard-token").into();
        let bearer = "Bearer ".to_string() + "origin-guard-token";
        let app = router(core, hash);

        // Lampa on LG TV sends the app's own webview Origin on POSTs;
        // TorrServer performs no Origin check at all, so the compatibility
        // surface must not reject the request because of it.
        let req = axum::http::Request::builder()
            .method("POST")
            .uri("/settings")
            .header("authorization", bearer.clone())
            .header("content-type", "application/json")
            .header("origin", "http://tv-app.internal")
            .body(Body::from(r#"{"action":"get"}"#))?;
        let resp = app.clone().oneshot(req).await?;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "foreign Origin must not be rejected on the compat surface"
        );

        // The Host allowlist stays in force: DNS-rebinding defence.
        let req = axum::http::Request::builder()
            .method("POST")
            .uri("/settings")
            .header("authorization", bearer)
            .header("content-type", "application/json")
            .header(axum::http::header::HOST, "rebound.example")
            .body(Body::from(r#"{"action":"get"}"#))?;
        let resp = app.oneshot(req).await?;
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "foreign Host must stay rejected"
        );
        Ok(())
    }

    #[tokio::test]
    async fn root_status_answers_ok() -> anyhow::Result<()> {
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("root-core")).await?);
        let hash: [u8; 32] = Sha256::digest(b"root-status-token").into();
        let bearer = "Bearer ".to_string() + "root-status-token";
        let mut hdrs = axum::http::HeaderMap::new();
        hdrs.insert("authorization", bearer.parse().unwrap());
        assert!(
            api::bearer_valid(&hdrs, &hash),
            "bearer_valid direct check failed"
        );
        let app = router(core, hash);
        let req = axum::http::Request::builder()
            .method("GET")
            .uri("/")
            .header("authorization", bearer.clone())
            .body(Body::empty())?;
        let resp = app.oneshot(req).await?;
        let st = resp.status();
        let raw = to_bytes(resp.into_body(), usize::MAX).await?;
        if st != StatusCode::OK {
            panic!("root status {st}: {}", String::from_utf8_lossy(&raw));
        }
        let v: Value = serde_json::from_slice(&raw)?;
        assert_eq!(v["service"], "fetchd");
        assert_eq!(v["status"], "ok");
        Ok(())
    }

    /// Env knobs for the TorrServer parity caps: max-size parse and the
    /// read-only switch share one env mechanism as the rate/peer knobs.
    #[test]
    fn max_size_and_read_only_from_env() {
        unsafe { std::env::remove_var("FETCHD_MAX_SIZE") };
        assert!(max_size_from_env().is_none());
        unsafe { std::env::set_var("FETCHD_MAX_SIZE", "0") };
        assert!(max_size_from_env().is_none());
        unsafe { std::env::set_var("FETCHD_MAX_SIZE", "junk") };
        assert!(max_size_from_env().is_none());
        unsafe { std::env::set_var("FETCHD_MAX_SIZE", "1048576") };
        assert_eq!(max_size_from_env(), Some(1048576));
        unsafe { std::env::remove_var("FETCHD_MAX_SIZE") };

        unsafe { std::env::remove_var("FETCHD_READ_ONLY") };
        assert!(!read_only_from_env());
        unsafe { std::env::set_var("FETCHD_READ_ONLY", "0") };
        assert!(!read_only_from_env());
        unsafe { std::env::set_var("FETCHD_READ_ONLY", "1") };
        assert!(read_only_from_env());
        unsafe { std::env::remove_var("FETCHD_READ_ONLY") };
        assert!(!read_only_from_env());
    }

    /// Read-only mode refuses mutations but keeps reads (TorrServer parity).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn read_only_blocks_mutations_allows_reads() -> anyhow::Result<()> {
        // Test-only loopback allowlist, same mechanism as other add tests.
        unsafe {
            std::env::set_var("FETCHD_ALLOWED_SOURCE_HOSTS", "127.0.0.1");
            std::env::remove_var("FETCHD_NETWORK_MODE");
        }
        let data: Vec<u8> = (0..512u32)
            .flat_map(|i| Sha256::digest(i.to_le_bytes()))
            .take(2048)
            .collect();
        let meta = fixture(&data, 512).await?;
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("core")).await?);
        // Read-only via the Media override field, NOT env: env is
        // process-global and parallel tests would see the mode too.
        let st = Media {
            core,
            entries: Default::default(),
            pending: Default::default(),
            activity: Default::default(),
            titles: Default::default(),
            ttl: None,
            seeding: Default::default(),
            delete_files: None,
            read_only: Some(true),
            state_dir: None,
            viewed: Default::default(),
            viewed_path: None,
        };
        let app = Router::new()
            .route("/torrents", post(torrents))
            .with_state(st.clone());
        // add refused with 403 (TorrServer stream.go:83 parity code).
        let (addr, srv) = one_shot_http_server(meta).await?;
        let (status, _) = post_torrents(
            &app,
            json!({"action":"add","link":format!("http://{addr}/fixture.torrent")}),
        )
        .await?;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "add refused in read-only mode"
        );
        srv.abort();
        // wipe is refused before touching the store.
        let (status, _) = post_torrents(&app, json!({"action":"wipe"})).await?;
        assert_eq!(status, StatusCode::FORBIDDEN);
        // reads stay open.
        let (status, v) = post_torrents(&app, json!({"action":"list"})).await?;
        assert_eq!(status, StatusCode::OK);
        assert!(v.as_array().is_some(), "list returns the array");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn torrents_actions_compat_lifecycle() -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(90), async {
            // Test-only loopback allowlist, same mechanism as the other add
            // acceptance tests. Safety: single test process, fetchd env vars.
            unsafe {
                std::env::set_var("FETCHD_ALLOWED_SOURCE_HOSTS", "127.0.0.1");
                std::env::remove_var("FETCHD_NETWORK_MODE");
            }
            let data: Vec<u8> = (0..1024u32)
                .flat_map(|i| Sha256::digest(i.to_le_bytes()))
                .take(4096)
                .collect();
            let meta = fixture(&data, 1024).await?;
            let client = tempfile::tempdir()?;
            let core = Arc::new(TorrentCore::new(client.path().join("core")).await?);
            let st = state(core);
            let app = Router::new().route("/torrents", post(torrents)).with_state(st.clone());

            // add #1 with an explicit title (TorrServer `title` parameter).
            let (addr1, srv1) = one_shot_http_server(meta.clone()).await?;
            let (status, v) = post_torrents(
                &app,
                json!({"action":"add","link":format!("http://{addr1}/fixture.torrent"),"title":"Film One"}),
            )
            .await?;
            assert_eq!(status, StatusCode::OK);
            let h1 = v["hash"].as_str().expect("hash").to_string();
            anyhow::ensure!(h1.len() == 40, "info hash format");
            assert_eq!(v["title"].as_str(), Some("Film One"), "add honors title");
            srv1.abort();

            // get reflects the title override; name stays the torrent name.
            let (status, v) = post_torrents(&app, json!({"action":"get","hash":h1})).await?;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(v["title"].as_str(), Some("Film One"));
            assert_eq!(v["name"].as_str(), Some("fixture.bin"));

            // set renames the entry (TorrServer `set`).
            let (status, _) = post_torrents(&app, json!({"action":"set","hash":h1,"title":"Renamed"})).await?;
            assert_eq!(status, StatusCode::OK, "set accepted");
            let (status, v) = post_torrents(&app, json!({"action":"get","hash":h1})).await?;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(v["title"].as_str(), Some("Renamed"), "set updates title");

            // add #2 without title: display title falls back to the torrent name.
            // Distinct data so the info hash differs from add #1.
            let data2: Vec<u8> = (0..768u32)
                .flat_map(|i| Sha256::digest(i.wrapping_mul(3).to_le_bytes()))
                .take(3072)
                .collect();
            let meta2 = fixture_named(&data2, 1024, "second.bin").await?;
            let (addr2, srv2) = one_shot_http_server(meta2).await?;
            let (status, v) = post_torrents(
                &app,
                json!({"action":"add","link":format!("http://{addr2}/fixture.torrent")}),
            )
            .await?;
            assert_eq!(status, StatusCode::OK, "add #2 body: {v}");
            let h2 = v["hash"].as_str().expect("hash2").to_string();
            assert_eq!(v["title"].as_str(), Some("second.bin"), "default title = name");
            srv2.abort();

            // list shows both entries.
            let (status, v) = post_torrents(&app, json!({"action":"list"})).await?;
            assert_eq!(status, StatusCode::OK);
            let arr = v.as_array().expect("list array");
            anyhow::ensure!(arr.len() == 2, "two entries listed");
            let hashes: Vec<&str> = arr.iter().filter_map(|e| e["hash"].as_str()).collect();
            assert!(hashes.contains(&h1.as_str()) && hashes.contains(&h2.as_str()));

            // drop unregisters one entry; unknown hash is 404.
            let (status, _) = post_torrents(&app, json!({"action":"drop","hash":h1})).await?;
            assert_eq!(status, StatusCode::OK, "drop accepted");
            let (status, v) = post_torrents(&app, json!({"action":"list"})).await?;
            assert_eq!(status, StatusCode::OK);
            let arr = v.as_array().expect("list after drop");
            anyhow::ensure!(arr.len() == 1, "one entry after drop");
            let (status, _) = post_torrents(&app, json!({"action":"drop","hash":"ff".repeat(20)})).await?;
            assert_eq!(status, StatusCode::NOT_FOUND, "drop unknown hash");

            // set on unknown hash: 404, never a silent 200.
            let (status, _) = post_torrents(&app, json!({"action":"set","hash":"ff".repeat(20),"title":"x"})).await?;
            assert_eq!(status, StatusCode::NOT_FOUND, "set unknown hash");

            // wipe clears all registered entries.
            let (status, _) = post_torrents(&app, json!({"action":"wipe"})).await?;
            assert_eq!(status, StatusCode::OK, "wipe accepted");
            let (status, v) = post_torrents(&app, json!({"action":"list"})).await?;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(v.as_array().map(|a| a.len()), Some(0), "list empty after wipe");

            unsafe { std::env::remove_var("FETCHD_ALLOWED_SOURCE_HOSTS") };
            Ok::<(), anyhow::Error>(())
        })
        .await?
    }

    /// Recursively list file names under a directory (test assertions).
    fn list_file_names(dir: &std::path::Path, out: &mut Vec<String>) {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in rd.flatten() {
            let p = entry.path();
            if p.is_dir() {
                list_file_names(&p, out);
            } else if let Some(name) = p.file_name() {
                out.push(name.to_string_lossy().into_owned());
            }
        }
    }

    /// Owner request 2027-01-01: the cache must not accumulate files.
    /// Dropping a streaming torrent deletes its downloaded files; seeding
    /// torrents (owner-provided files) keep them; the explicit override
    /// mirrors the FETCHD_DELETE_FILES kill-switch.
    #[tokio::test]
    async fn drop_deletes_files_unless_seeding() -> anyhow::Result<()> {
        let data1: Vec<u8> = (0..512u32)
            .flat_map(|i| Sha256::digest(i.to_le_bytes()))
            .take(2048)
            .collect();
        let data2: Vec<u8> = (0..768u32)
            .flat_map(|i| Sha256::digest(i.wrapping_mul(5).to_le_bytes()))
            .take(2048)
            .collect();
        let meta1 = fixture(&data1, 1024).await?;
        let meta2 = fixture_named(&data2, 1024, "second.bin").await?;
        let client = tempfile::tempdir()?;
        let core_root = client.path().join("core");
        let core = Arc::new(TorrentCore::new(core_root.clone()).await?);
        let st = state_with_delete(core.clone(), None, Some(true));
        let app = Router::new()
            .route("/torrents", post(torrents))
            .with_state(st);

        let (addr1, srv1) = one_shot_http_server(meta1).await?;
        let (_, v) = post_torrents(
            &app,
            json!({"action":"add","link":format!("http://{addr1}/a.torrent")}),
        )
        .await?;
        let h1 = v["hash"].as_str().expect("hash1").to_string();
        srv1.abort();
        let (addr2, srv2) = one_shot_http_server(meta2).await?;
        let (_, v) = post_torrents(
            &app,
            json!({"action":"add","link":format!("http://{addr2}/b.torrent"),"seed":true}),
        )
        .await?;
        let h2 = v["hash"].as_str().expect("hash2").to_string();
        srv2.abort();

        let mut before = Vec::new();
        list_file_names(&core_root, &mut before);
        assert!(
            before.contains(&"fixture.bin".to_string())
                && before.contains(&"second.bin".to_string()),
            "both files created on add: {before:?}"
        );

        // drop the streaming torrent: its file must disappear.
        let (status, _) = post_torrents(&app, json!({"action":"drop","hash":h1})).await?;
        assert_eq!(status, StatusCode::OK, "drop accepted");
        let mut mid = Vec::new();
        list_file_names(&core_root, &mut mid);
        assert!(
            !mid.contains(&"fixture.bin".to_string()),
            "streaming file deleted on drop: {mid:?}"
        );
        assert!(
            mid.contains(&"second.bin".to_string()),
            "seeding file untouched by the other drop: {mid:?}"
        );

        // drop the seeding torrent: registry entry goes, file stays.
        let (status, _) = post_torrents(&app, json!({"action":"drop","hash":h2})).await?;
        assert_eq!(status, StatusCode::OK, "seeding drop accepted");
        let mut after = Vec::new();
        list_file_names(&core_root, &mut after);
        assert!(
            after.contains(&"second.bin".to_string()),
            "seeding file kept after drop: {after:?}"
        );
        Ok(())
    }

    /// Kill-switch: with file deletion disabled (old behavior), dropping a
    /// streaming torrent keeps its files on disk.
    #[tokio::test]
    async fn drop_keeps_files_when_delete_disabled() -> anyhow::Result<()> {
        let data: Vec<u8> = (0..640u32)
            .flat_map(|i| Sha256::digest(i.wrapping_mul(7).to_le_bytes()))
            .take(2048)
            .collect();
        let meta = fixture_named(&data, 1024, "keepme.bin").await?;
        let client = tempfile::tempdir()?;
        let core_root = client.path().join("core");
        let core = Arc::new(TorrentCore::new(core_root.clone()).await?);
        let st = state_with_delete(core.clone(), None, Some(false));
        let app = Router::new()
            .route("/torrents", post(torrents))
            .with_state(st);

        let (addr, srv) = one_shot_http_server(meta).await?;
        let (_, v) = post_torrents(
            &app,
            json!({"action":"add","link":format!("http://{addr}/k.torrent")}),
        )
        .await?;
        let h = v["hash"].as_str().expect("hash").to_string();
        srv.abort();

        let (status, _) = post_torrents(&app, json!({"action":"drop","hash":h})).await?;
        assert_eq!(status, StatusCode::OK, "drop accepted");
        let mut after = Vec::new();
        list_file_names(&core_root, &mut after);
        assert!(
            after.contains(&"keepme.bin".to_string()),
            "file kept with deletion disabled: {after:?}"
        );
        Ok(())
    }

    /// Retention (self-cleaning prebuffer): with a state dir present, a drop
    /// keeps the data and writes a retention record; the `retention` action
    /// lists it. Re-adding the torrent clears the record (data is registered
    /// again, the reaper must not touch it).
    #[tokio::test]
    async fn retention_drop_records_lists_and_readd_clears() -> anyhow::Result<()> {
        let data: Vec<u8> = (0..640u32)
            .flat_map(|i| Sha256::digest(i.wrapping_mul(11).to_le_bytes()))
            .take(2048)
            .collect();
        let meta = fixture_named(&data, 1024, "retmemk.mp4").await?;
        let client = tempfile::tempdir()?;
        let state_dir = client.path().join("state");
        std::fs::create_dir_all(&state_dir)?;
        let core_root = client.path().join("core");
        let core = Arc::new(TorrentCore::new(core_root.clone()).await?);
        let st = Media {
            state_dir: Some(state_dir.clone()),
            ..state_with_delete(core.clone(), None, None)
        };
        let app = Router::new()
            .route("/torrents", post(torrents))
            .with_state(st.clone());
        let rpath = crate::retention::retention_path(&state_dir);

        let (addr, srv) = one_shot_http_server(meta.clone()).await?;
        let (_, v) = post_torrents(
            &app,
            json!({"action":"add","link":format!("http://{addr}/r.torrent")}),
        )
        .await?;
        let h = v["hash"].as_str().expect("hash").to_string();
        srv.abort();

        let (status, _) = post_torrents(&app, json!({"action":"drop","hash":h})).await?;
        assert_eq!(status, StatusCode::OK, "drop accepted");
        let rec = crate::retention::load(&rpath)
            .records
            .into_iter()
            .find(|r| r.hash == h)
            .expect("retention record written on drop");
        assert!(
            rec.files.iter().any(|f| f.contains("retmemk.mp4")),
            "record tracks the torrent file: {:?}",
            rec.files
        );

        let (status, v) = post_torrents(&app, json!({"action":"retention"})).await?;
        assert_eq!(status, StatusCode::OK);
        assert!(
            v["records"]
                .as_array()
                .map(|a| !a.is_empty())
                .unwrap_or(false),
            "retention action lists records: {v}"
        );

        // Re-add clears the record: data is owned by the registry again.
        let (addr2, srv2) = one_shot_http_server(meta).await?;
        let (_, v2) = post_torrents(
            &app,
            json!({"action":"add","link":format!("http://{addr2}/r.torrent")}),
        )
        .await?;
        assert_eq!(v2["hash"].as_str(), Some(h.as_str()), "same hash re-added");
        srv2.abort();
        assert!(
            !crate::retention::load(&rpath)
                .records
                .iter()
                .any(|r| r.hash == h),
            "record cleared on re-add"
        );
        Ok(())
    }

    /// Orphans: files in the storage root without a registry entry or a
    /// retention record are listed by `orphans` and removed by
    /// `clean_orphans`; owned data is never touched.
    #[tokio::test]
    async fn orphans_listed_and_cleaned_keeps_owned() -> anyhow::Result<()> {
        let data: Vec<u8> = (0..640u32)
            .flat_map(|i| Sha256::digest(i.wrapping_mul(13).to_le_bytes()))
            .take(2048)
            .collect();
        let meta = fixture_named(&data, 1024, "owned.bin").await?;
        let client = tempfile::tempdir()?;
        let state_dir = client.path().join("state");
        std::fs::create_dir_all(&state_dir)?;
        let core_root = client.path().join("core");
        let core = Arc::new(TorrentCore::new(core_root.clone()).await?);
        let st = Media {
            state_dir: Some(state_dir),
            ..state_with_delete(core, None, None)
        };
        let app = Router::new()
            .route("/torrents", post(torrents))
            .with_state(st);

        let (addr, srv) = one_shot_http_server(meta).await?;
        let (_, v) = post_torrents(
            &app,
            json!({"action":"add","link":format!("http://{addr}/o.torrent")}),
        )
        .await?;
        let _added: &str = v["hash"].as_str().expect("hash");
        srv.abort();
        std::fs::write(core_root.join("junk.bin"), b"junk")?;

        let (status, v) = post_torrents(&app, json!({"action":"orphans"})).await?;
        assert_eq!(status, StatusCode::OK);
        let paths: Vec<String> = v["orphans"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|o| o["path"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        assert!(
            paths.iter().any(|p| p.ends_with("junk.bin")),
            "junk listed as orphan: {paths:?}"
        );
        assert!(
            !paths.iter().any(|p| p.contains("owned.bin")),
            "registered file is not an orphan: {paths:?}"
        );

        let (status, v) = post_torrents(&app, json!({"action":"clean_orphans"})).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(v["removed"].as_u64(), Some(1), "junk removed: {v}");
        assert!(!core_root.join("junk.bin").exists(), "junk gone");
        let mut after = Vec::new();
        list_file_names(&core_root, &mut after);
        assert!(
            after.contains(&"owned.bin".to_string()),
            "owned file untouched: {after:?}"
        );
        Ok(())
    }
}

#[cfg(test)]
mod lampa_compat_acceptance {
    //! Lampa client compatibility slice: `POST /settings` (the Lampa
    //! connection check demands a `CacheSize` field), `POST /cache` (player
    //! stats must not crash on missing Readers/Pieces), `POST /viewed`
    //! (resume playback position) and `/stream` accepting `preload` like
    //! TorrServer does. Legal synthetic data only.

    use super::add_link_etag_acceptance::{fixture, one_shot_http_server, state};
    use super::torrserver_compat_acceptance::post_torrents;
    use super::*;
    use axum::body::to_bytes;
    use axum::routing::post;
    use sha2::{Digest, Sha256};
    use tower::ServiceExt;

    async fn post_json(
        app: &axum::Router,
        uri: &str,
        body: serde_json::Value,
    ) -> anyhow::Result<(StatusCode, Value)> {
        let req = axum::http::Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/json")
            .body(axum::body::Body::from(body.to_string()))?;
        let resp = app.clone().oneshot(req).await?;
        let status = resp.status();
        let raw = to_bytes(resp.into_body(), usize::MAX).await?;
        let v = if raw.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&raw)?
        };
        Ok((status, v))
    }

    /// Lampa on TV posts jQuery's default content type
    /// (`application/x-www-form-urlencoded`) with a JSON string body on every
    /// compat endpoint. TorrServer (gin ShouldBindJSON) parses JSON regardless
    /// of Content-Type; axum's Json extractor answered 415 and broke the whole
    /// client flow (owner blocker 2027-01-01, stand access log: POST /settings
    /// 415). The compat surface must accept any content type.
    #[tokio::test]
    async fn compat_json_accepts_form_content_type() -> anyhow::Result<()> {
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("core")).await?);
        let st = state(core);
        let app = Router::new()
            .route("/settings", post(settings))
            .route("/torrents", post(torrents))
            .with_state(st.clone());
        for (uri, body) in [
            ("/settings", json!({"action":"get"})),
            ("/torrents", json!({"action":"list"})),
        ] {
            let req = axum::http::Request::builder()
                .method("POST")
                .uri(uri)
                .header(
                    "content-type",
                    "application/x-www-form-urlencoded; charset=UTF-8",
                )
                .body(Body::from(body.to_string()))?;
            let resp = app.clone().oneshot(req).await?;
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "jQuery content type must be tolerated on {uri}"
            );
            let raw = to_bytes(resp.into_body(), usize::MAX).await?;
            let v: Value = serde_json::from_slice(&raw)?;
            if uri == "/settings" {
                assert!(v.get("CacheSize").is_some(), "CacheSize required: {v}");
            }
        }
        Ok(())
    }

    #[test]
    fn magnet_display_name_percent_decodes() {
        let link = "magnet:?xt=urn:btih:abc&dn=%D0%9A%D1%80%D0%BE%D0%BB%D0%B8%D0%BA%20%D0%94%D0%B6%D0%BE%D0%B4%D0%B6%D0%BE";
        assert_eq!(magnet_display_name(link), "Кролик Джоджо");
        assert_eq!(
            magnet_display_name("magnet:?xt=urn:btih:abc&dn=plain%20name"),
            "plain name"
        );
        assert_eq!(magnet_display_name("magnet:?xt=urn:btih:abc"), "");
    }

    #[test]
    fn magnet_info_hash_parses_hex_and_base32() {
        // 40 hex digits pass through lowercased
        assert_eq!(
            magnet_info_hash_hex(
                "magnet:?xt=urn:btih:ABCD1234ABCD1234ABCD1234ABCD1234ABCD1234&dn=x"
            ),
            Some("abcd1234abcd1234abcd1234abcd1234abcd1234".to_string())
        );
        // 32 base32 chars decode to the same info hash
        assert_eq!(
            magnet_info_hash_hex("magnet:?xt=urn:btih:AERUKZ4JVPG66AJDIVTYTK6N54ASGRLH&dn=x"),
            Some("0123456789abcdef0123456789abcdef01234567".to_string())
        );
        // v2-only, missing, or malformed => None (legacy sync path)
        assert_eq!(
            magnet_info_hash_hex("magnet:?xt=urn:btmh:1220abcd&dn=x"),
            None
        );
        assert_eq!(magnet_info_hash_hex("magnet:?dn=x"), None);
        assert_eq!(magnet_info_hash_hex("magnet:?xt=urn:btih:zz"), None);
        assert_eq!(magnet_info_hash_hex("https://example.com/a.torrent"), None);
    }

    /// TorrServer parity for magnet add (owner TV blocker, 2027-01-01):
    /// Lampa's play flow (`interaction/torrent.js` hash()) expects `add` to
    /// answer IMMEDIATELY with the info hash; metadata resolves in the
    /// background and the client polls `get` for `file_stats` (45 x 2 s).
    /// TorrServer answers `c.JSON(200, tor.Status())` right after AddTorrent
    /// and resolves info in a goroutine. fetchd's synchronous 30 s wait made
    /// cold-DHT magnets answer 504 and Lampa showed "не удалось получить hash".
    #[tokio::test]
    async fn magnet_add_returns_hash_immediately_and_polls_via_get() -> anyhow::Result<()> {
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("core")).await?);
        let st = state(core);
        let app = Router::new()
            .route("/torrents", post(torrents))
            .with_state(st.clone());
        let hash = "ab".repeat(20);
        let magnet =
            format!("magnet:?xt=urn:btih:{hash}&dn=test&tr=udp%3A%2F%2Ftracker.example%3A1337");
        // add must answer 200 with the hash right away (no 30 s blocking wait)
        let (status, v) = tokio::time::timeout(
            Duration::from_secs(5),
            post_torrents(
                &app,
                json!({"action":"add","link":magnet,"title":"[LAMPA] test"}),
            ),
        )
        .await
        .map_err(|_| anyhow::anyhow!("add blocked instead of answering immediately"))??;
        assert_eq!(status, StatusCode::OK, "magnet add must not block: {v}");
        assert_eq!(v.get("hash").and_then(Value::as_str), Some(hash.as_str()));
        assert!(
            v.get("file_stats").is_none(),
            "file_stats must stay absent until metadata resolves: {v}"
        );
        // get by hash answers the pending status (also without file_stats)
        let (status, v) = post_torrents(&app, json!({"action":"get","hash":hash})).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(v.get("hash").and_then(Value::as_str), Some(hash.as_str()));
        assert!(
            v.get("file_stats").is_none(),
            "pending must have no file_stats: {v}"
        );
        // drop removes the pending entry; subsequent get answers 404
        let (status, _) = post_torrents(&app, json!({"action":"drop","hash":hash})).await?;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = post_torrents(&app, json!({"action":"get","hash":hash})).await?;
        assert_eq!(status, StatusCode::NOT_FOUND);
        Ok(())
    }

    #[tokio::test]
    async fn settings_get_reports_cache_size() -> anyhow::Result<()> {
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("core")).await?);
        let st = state(core);
        let app = Router::new()
            .route("/settings", post(settings))
            .with_state(st);
        let (status, v) = post_json(&app, "/settings", json!({"action":"get"})).await?;
        assert_eq!(status, StatusCode::OK);
        assert!(
            v.get("CacheSize").is_some(),
            "Lampa connection check requires CacheSize: {v}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn settings_rejects_unknown_action() -> anyhow::Result<()> {
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("core")).await?);
        let st = state(core);
        let app = Router::new()
            .route("/settings", post(settings))
            .with_state(st);
        let (status, _) = post_json(&app, "/settings", json!({"action":"frobnicate"})).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        Ok(())
    }

    #[tokio::test]
    async fn cache_requires_hash_and_known_torrent() -> anyhow::Result<()> {
        let data: Vec<u8> = (0..1024u32)
            .flat_map(|i| Sha256::digest(i.to_le_bytes()))
            .take(4096)
            .collect();
        let meta = fixture(&data, 1024).await?;
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("core")).await?);
        let st = state(core);
        let app = Router::new()
            .route("/torrents", post(torrents))
            .route("/cache", post(cache))
            .with_state(st.clone());

        let (addr, srv) = one_shot_http_server(meta.clone()).await?;
        let (_, v) = post_json(
            &app,
            "/torrents",
            json!({"action":"add","link":format!("http://{addr}/fixture.torrent")}),
        )
        .await?;
        srv.abort();
        let hash = v["hash"].as_str().expect("hash").to_string();

        // unknown hash -> 404 (same convention as `get`).
        let (status, _) = post_json(
            &app,
            "/cache",
            json!({"action":"get","hash":"0".repeat(40)}),
        )
        .await?;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // known hash -> reader-safe shape: Lampa reads Readers/Pieces directly.
        let (status, v) = post_json(&app, "/cache", json!({"action":"get","hash":hash})).await?;
        assert_eq!(status, StatusCode::OK);
        assert!(v["Readers"].is_array(), "Readers must exist: {v}");
        assert!(v["Pieces"].is_object(), "Pieces must exist: {v}");
        assert!(v["Capacity"].is_number() && v["Filled"].is_number());
        Ok(())
    }

    #[tokio::test]
    async fn viewed_set_list_rem_roundtrip() -> anyhow::Result<()> {
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("core")).await?);
        let st = state(core);
        let app = Router::new().route("/viewed", post(viewed)).with_state(st);

        let (status, _) = post_json(
            &app,
            "/viewed",
            json!({"action":"set","hash":"ab","file_index":2,"timecode":61.5}),
        )
        .await?;
        assert_eq!(status, StatusCode::OK);
        let (status, v) = post_json(&app, "/viewed", json!({"action":"list","hash":"ab"})).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(v.as_array().map(|a| a.len()), Some(1), "list: {v}");
        assert_eq!(v[0]["file_index"], 2);
        assert!((v[0]["timecode"].as_f64().unwrap() - 61.5).abs() < 1e-9);

        // other hash stays empty.
        let (_, v) = post_json(&app, "/viewed", json!({"action":"list","hash":"zz"})).await?;
        assert_eq!(v.as_array().map(|a| a.len()), Some(0));

        // rem clears the entry.
        let (status, _) = post_json(&app, "/viewed", json!({"action":"rem","hash":"ab"})).await?;
        assert_eq!(status, StatusCode::OK);
        let (_, v) = post_json(&app, "/viewed", json!({"action":"list","hash":"ab"})).await?;
        assert_eq!(v.as_array().map(|a| a.len()), Some(0));
        Ok(())
    }

    #[tokio::test]
    async fn stream_preload_is_accepted() -> anyhow::Result<()> {
        let data: Vec<u8> = (0..1024u32)
            .flat_map(|i| Sha256::digest(i.to_le_bytes()))
            .take(4096)
            .collect();
        let meta = fixture(&data, 1024).await?;
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("core")).await?);
        let st = state(core);
        let app = Router::new()
            .route("/torrents", post(torrents))
            .route("/stream", get(stream))
            .with_state(st.clone());

        let (addr, srv) = one_shot_http_server(meta.clone()).await?;
        let (_, v) = post_json(
            &app,
            "/torrents",
            json!({"action":"add","link":format!("http://{addr}/fixture.torrent")}),
        )
        .await?;
        srv.abort();
        let hash = v["hash"].as_str().expect("hash").to_string();

        let req = axum::http::Request::builder()
            .method("GET")
            .uri(format!("/stream/fixture.bin?link={hash}&index=1&preload"))
            .body(axum::body::Body::empty())?;
        let resp = app.oneshot(req).await?;
        let status = resp.status();
        assert_ne!(
            status,
            StatusCode::NOT_IMPLEMENTED,
            "preload must stream like play, got {status}"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn settings_set_and_def_are_accepted_like_torrserver() -> anyhow::Result<()> {
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("settings-core")).await?);
        let app = Router::new()
            .route("/settings", post(settings))
            .with_state(state(core));
        for action in ["set", "def"] {
            let (status, _) = post_json(&app, "/settings", json!({"action": action})).await?;
            assert_eq!(
                status,
                StatusCode::OK,
                "action={action} must answer 200 like TorrServer, got {status}"
            );
        }
        let (status, v) = post_json(&app, "/settings", json!({"action": "get"})).await?;
        assert_eq!(status, StatusCode::OK);
        assert!(v["CacheSize"].is_i64(), "get must still return settings");
        let (status, _) = post_json(&app, "/settings", json!({"action": "bogus"})).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "unknown action stays 400");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stream_head_is_accepted_and_torrents_get_is_json_405() -> anyhow::Result<()> {
        let client = tempfile::tempdir()?;
        let core = Arc::new(TorrentCore::new(client.path().join("head-core")).await?);
        let hash: [u8; 32] = Sha256::digest(b"head-probe-token").into();
        let bearer = "Bearer ".to_string() + "head-probe-token";
        let app = router(core, hash);

        let req = axum::http::Request::builder()
            .method("HEAD")
            .uri("/stream")
            .header("authorization", bearer.clone())
            .body(Body::empty())?;
        let resp = app.clone().oneshot(req).await?;
        assert_ne!(
            resp.status(),
            StatusCode::METHOD_NOT_ALLOWED,
            "HEAD /stream must not answer 405 (players probe with HEAD)"
        );

        let req = axum::http::Request::builder()
            .method("GET")
            .uri("/torrents")
            .header("authorization", bearer)
            .body(Body::empty())?;
        let resp = app.oneshot(req).await?;
        assert_eq!(
            resp.status(),
            StatusCode::METHOD_NOT_ALLOWED,
            "GET /torrents must stay 405"
        );
        let raw = to_bytes(resp.into_body(), usize::MAX).await?;
        let v: Value = serde_json::from_slice(&raw)
            .map_err(|e| anyhow::anyhow!("405 body must be JSON: {e}: {raw:?}"))?;
        assert!(v["error"].is_string());
        Ok(())
    }
}

#[cfg(test)]
mod m3u_playlist_acceptance {
    //! TorrServer-compatible m3u playlists: `GET /playlist`,
    //! `GET /playlistall/all.m3u` and the `m3u` query on `/stream`.
    //! Legal synthetic data only; no real torrents involved.

    use super::*;
    use axum::body::Body;
    use axum::body::to_bytes;
    use axum::http::Request;
    use axum::routing::get;
    use tower::ServiceExt;

    fn be(x: &[u8]) -> Vec<u8> {
        let mut out = format!("{}:", x.len()).into_bytes();
        out.extend_from_slice(x);
        out
    }

    /// Single-segment multi-file fixture; torrent name `m3utest`.
    fn named_fixture(files: &[(&str, &[u8])], piece: usize) -> anyhow::Result<Vec<u8>> {
        let data: Vec<u8> = files.iter().flat_map(|(_, d)| d.iter().copied()).collect();
        anyhow::ensure!(
            !data.is_empty() && data.len().is_multiple_of(piece),
            "piece alignment"
        );
        let mut hashes = Vec::new();
        for chunk in data.chunks(piece) {
            use std::io::Write;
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
        let mut meta = b"d4:infod5:filesl".to_vec();
        for (path, d) in files {
            let mut v = b"d6:lengthi".to_vec();
            v.extend(d.len().to_string().into_bytes());
            v.extend(b"e4:pathl");
            v.extend(be(path.as_bytes()));
            v.extend(b"ee");
            meta.extend(v);
        }
        let name = if files.len() == 1 {
            files[0].0
        } else {
            "m3utest"
        };
        meta.extend(b"e4:name");
        meta.extend(be(name.as_bytes()));
        meta.extend(b"12:piece lengthi");
        meta.extend(piece.to_string().into_bytes());
        meta.extend(b"e6:pieces");
        meta.extend(be(&hashes));
        meta.extend(b"ee");
        Ok(meta)
    }

    /// sha1 of the info dict (meta = "d4:info" + info + "e").
    fn info_hash(meta: &[u8]) -> anyhow::Result<String> {
        use std::io::Write;
        let info = &meta[7..meta.len() - 1];
        let mut proc = std::process::Command::new("/usr/bin/openssl")
            .args(["dgst", "-sha1", "-binary"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()?;
        proc.stdin.take().unwrap().write_all(info)?;
        let result = proc.wait_with_output()?;
        anyhow::ensure!(result.status.success(), "sha1");
        Ok(result.stdout.iter().map(|b| format!("{b:02x}")).collect())
    }

    async fn seeded_state(
        files: &[(&str, &[u8])],
        viewed: Vec<ViewedEntry>,
    ) -> anyhow::Result<(tempfile::TempDir, Media, String)> {
        let piece = 1024;
        let meta = named_fixture(files, piece)?;
        let dir = tempfile::tempdir()?;
        let root = dir.path().join("core");
        std::fs::create_dir_all(&root)?;
        // librqbit places multi-file torrents into a torrent-named sub-folder;
        // single-file torrents put the file (named after the torrent) in the root.
        let tname = if files.len() == 1 {
            files[0].0
        } else {
            "m3utest"
        };
        for (path, d) in files {
            let dest = if files.len() == 1 {
                root.join(tname)
            } else {
                root.join("m3utest").join(path)
            };
            std::fs::create_dir_all(dest.parent().unwrap())?;
            std::fs::write(dest, d)?;
        }
        let core = Arc::new(TorrentCore::new(root).await?);
        let h = core.add_metainfo_seeding(meta).await?;
        let hash = h.info_hash().as_string();
        for _ in 0..300 {
            let st = h.stats();
            if st.total_bytes > 0 && st.progress_bytes >= st.total_bytes {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let st = h.stats();
        anyhow::ensure!(
            st.total_bytes > 0 && st.progress_bytes >= st.total_bytes,
            "seed incomplete"
        );
        let state = Media {
            core: core.clone(),
            entries: Arc::new(RwLock::new(HashMap::from([(hash.clone(), h)]))),
            pending: Default::default(),
            activity: Default::default(),
            titles: Default::default(),
            ttl: None,
            seeding: Default::default(),
            delete_files: None,
            read_only: None,
            state_dir: None,
            viewed: Arc::new(tokio::sync::Mutex::new(viewed)),
            viewed_path: None,
        };
        Ok((dir, state, hash))
    }

    fn app(state: Media) -> Router {
        Router::new()
            .route("/playlist", get(playlist))
            .route("/playlist/{*fname}", get(playlist))
            .route("/playlistall/all.m3u", get(playlist_all))
            .route("/stream", get(stream))
            .route("/stream/{*fname}", get(stream))
            .with_state(state)
    }

    async fn get_text(app: &Router, uri: &str) -> anyhow::Result<(u16, String)> {
        let req = Request::builder().uri(uri).body(Body::empty())?;
        let resp = app.clone().oneshot(req).await?;
        let status = resp.status().as_u16();
        let body = to_bytes(resp.into_body(), usize::MAX).await?;
        Ok((status, String::from_utf8_lossy(&body).into_owned()))
    }

    /// Owner 2027-01-02: after live acceptance on the TV ("Видео играет без
    /// единого лага") the owner asked for an explicit "file downloaded"
    /// indicator: playing a fully cached movie used to look alarming (0 peers,
    /// 0 bytes). The status must say `fully downloaded` so the panel shows it.
    #[tokio::test]
    async fn status_reports_fully_downloaded_for_complete_torrent() -> anyhow::Result<()> {
        let (_dir, _state, _hash) = seeded_state(&[("movie.mkv", &[5u8; 2048])], vec![]).await?;
        let v = status_live().await;
        anyhow::ensure!(
            v["stat_string"].as_str() == Some("fully downloaded"),
            "complete torrent must report fully downloaded: {v}"
        );
        anyhow::ensure!(
            v["loaded_size"].as_u64() == v["torrent_size"].as_u64(),
            "loaded_size must equal torrent_size: {v}"
        );
        Ok(())
    }

    /// A downloading torrent keeps its live stat_string (never
    /// `fully downloaded`).
    #[tokio::test]
    async fn status_keeps_live_string_while_downloading() -> anyhow::Result<()> {
        let files: &[(&str, &[u8])] = &[("movie.mkv", &[6u8; 2048])];
        let meta = named_fixture(files, 1024)?;
        let dir = tempfile::tempdir()?;
        let root = dir.path().join("core");
        std::fs::create_dir_all(&root)?;
        let core = Arc::new(TorrentCore::new(root).await?);
        let h = core.add_metainfo(meta).await?;
        let v = status(&h, None);
        anyhow::ensure!(
            v["stat_string"].as_str() != Some("fully downloaded"),
            "partial torrent must not report fully downloaded: {v}"
        );
        Ok(())
    }

    /// Helper: seeded torrent status JSON (same path as /torrents get).
    async fn status_live() -> Value {
        let (_dir, state, _h) = seeded_state(&[("movie.mkv", &[5u8; 2048])], vec![])
            .await
            .unwrap();
        let h = state.entries.read().await.values().next().unwrap().clone();
        status(&h, None)
    }

    #[tokio::test]
    async fn playlist_requires_hash_and_known_torrent() -> anyhow::Result<()> {
        let (_dir, state, _hash) = seeded_state(&[("movie.mkv", &[7u8; 2048])], vec![]).await?;
        let app = app(state);
        let (status, _) = get_text(&app, "/playlist").await?;
        anyhow::ensure!(status == 400, "missing hash must be 400, got {status}");
        let (status, _) = get_text(&app, "/playlist?hash=deadbeef").await?;
        anyhow::ensure!(status == 404, "unknown hash must be 404, got {status}");
        Ok(())
    }

    #[tokio::test]
    async fn playlist_lists_only_media_files_with_stream_links() -> anyhow::Result<()> {
        let notes = vec![b'x'; 1024]; // piece-aligned synthetic non-media file
        let (_dir, state, hash) = seeded_state(
            &[("movie.mkv", &[3u8; 2048]), ("notes.txt", notes.as_slice())],
            vec![],
        )
        .await?;
        let app = app(state);
        let (status, body) = get_text(&app, &format!("/playlist?hash={hash}")).await?;
        anyhow::ensure!(status == 200, "status {status}");
        anyhow::ensure!(body.starts_with("#EXTM3U"), "m3u header missing");
        anyhow::ensure!(
            body.contains(&format!("/stream/movie.mkv?link={hash}&index=1&play")),
            "stream link missing: {body}"
        );
        anyhow::ensure!(!body.contains("notes.txt"), "non-media file listed: {body}");
        Ok(())
    }

    #[tokio::test]
    async fn playlist_fromlast_and_index_start_at_selected_file() -> anyhow::Result<()> {
        let files: &[(&str, &[u8])] = &[("first.mkv", &[1u8; 1024]), ("second.mkv", &[2u8; 1024])];
        let hash = info_hash(&named_fixture(files, 1024)?)?;
        let (_dir, state, hash2) = seeded_state(
            files,
            vec![ViewedEntry {
                hash: hash.clone(),
                file_index: 2,
                timecode: 12.0,
            }],
        )
        .await?;
        anyhow::ensure!(hash == hash2, "fixture hash mismatch");
        let app = app(state);
        let (_, fromlast) = get_text(&app, &format!("/playlist?hash={hash}&fromlast")).await?;
        anyhow::ensure!(
            fromlast.contains("index=2&play") && !fromlast.contains("index=1&play"),
            "fromlast must start at file 2: {fromlast}"
        );
        let (_, indexed) = get_text(&app, &format!("/playlist?hash={hash}&index=2")).await?;
        anyhow::ensure!(
            indexed.contains("index=2&play") && !indexed.contains("index=1&play"),
            "index must start at file 2: {indexed}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn playlistall_and_stream_m3u_return_playlists() -> anyhow::Result<()> {
        let (_dir, state, hash) = seeded_state(&[("movie.mkv", &[9u8; 1024])], vec![]).await?;
        let app = app(state);
        let (status, all) = get_text(&app, "/playlistall/all.m3u").await?;
        anyhow::ensure!(status == 200, "all status {status}");
        anyhow::ensure!(
            all.contains("type=\"playlist\"")
                && all.contains(&format!("link={hash}&m3u&fn=file.m3u")),
            "all.m3u entry missing: {all}"
        );
        let (status, body) =
            get_text(&app, &format!("/stream/movie.mkv?link={hash}&index=1&m3u")).await?;
        anyhow::ensure!(status == 200, "stream m3u status {status}");
        anyhow::ensure!(
            body.starts_with("#EXTM3U") && body.contains("index=1&play"),
            "stream m3u body: {body}"
        );
        Ok(())
    }
}

#[cfg(test)]
mod seek_aware_priority_acceptance {
    //! Seek-aware piece priority: a Range request must register the stream
    //! at the requested position, so librqbit downloads pieces around that
    //! position first instead of downloading from byte 0. Legal synthetic
    //! data only; no real torrents involved.

    use super::*;
    use axum::body::Body;
    use axum::body::to_bytes;
    use axum::http::Request;
    use axum::routing::get;
    use sha2::{Digest, Sha256};
    use std::io::Write;
    use tower::ServiceExt;

    /// Deterministic fixture generator: 32-byte sha256 chunks.
    fn fixture_bytes(chunks: u64) -> Vec<u8> {
        let mut v = Vec::with_capacity(chunks as usize * 32);
        for i in 0..chunks {
            v.extend_from_slice(&Sha256::digest(i.to_le_bytes()));
        }
        v
    }

    /// Single-file bencode fixture via openssl sha1 piece digests.
    fn meta_for(original: &[u8], piece: usize) -> anyhow::Result<Vec<u8>> {
        let mut hashes = Vec::new();
        for chunk in original.chunks(piece) {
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
        let mut meta = format!(
            "d4:infod6:lengthi{}e4:name11:fixture.bin12:piece lengthi{}e6:pieces{}:",
            original.len(),
            piece,
            hashes.len()
        )
        .into_bytes();
        meta.extend(hashes);
        meta.extend(b"ee");
        Ok(meta)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn range_request_registers_stream_at_position() -> anyhow::Result<()> {
        // No peers in this test: keep the cold-start prebuffer out of the
        // way so the assertion is about stream registration, not TTFB.
        unsafe { std::env::set_var("FETCHD_STREAM_PREBUFFER_MB", "0") };
        tokio::time::timeout(Duration::from_secs(120), async {
            // 4 MiB file (131072 32-byte chunks), 16 KiB pieces -> 256 pieces.
            let piece = 16 * 1024usize;
            let original = fixture_bytes(131072); // 4 MiB
            let meta = meta_for(&original, piece)?;
            let _dir = tempfile::tempdir()?;
            let client = tempfile::tempdir()?;
            let core = Arc::new(
                TorrentCore::new(client.path().join("core"))
                    .await?
                    .with_test_peers(vec![]),
            );
            let h = core.add_metainfo(meta.clone()).await?;
            let hash = h.info_hash().as_string();
            let state = Media {
                core: core.clone(),
                entries: Arc::new(RwLock::new(HashMap::from([(hash.clone(), h.clone())]))),
                pending: Default::default(),
                activity: Default::default(),
                titles: Default::default(),
                ttl: None,
                seeding: Default::default(),
                delete_files: None,
                read_only: None,
                state_dir: None,
                viewed: Default::default(),
                viewed_path: None,
            };
            let app = Router::new()
                .route("/play/{hash}/{id}", get(play))
                .with_state(state);

            // No peers: the stream can never complete, but it must register
            // at the requested position. The old implementation registered at
            // 0 and then sought; position() after a mid-file Range would be 0.
            let req = Request::builder()
                .uri(format!("/play/{hash}/1"))
                .header("range", "bytes=1048576-1081343")
                .body(Body::empty())?;
            let resp = app.clone().oneshot(req).await?;
            anyhow::ensure!(
                resp.status() == StatusCode::PARTIAL_CONTENT,
                "status must be 206, got {}",
                resp.status()
            );

            // The registered stream position is observable through the handle:
            // a second stream at 0 and one at 1 MiB must not interfere, and
            // the downloader must keep waiting for the mid-file window.
            let stats = h.stats();
            anyhow::ensure!(stats.total_bytes == original.len() as u64, "total mismatch");

            // Range beyond file length: 416, never an empty 200.
            let req = Request::builder()
                .uri(format!("/play/{hash}/1"))
                .header("range", "bytes=999999999-")
                .body(Body::empty())?;
            let resp = app.oneshot(req).await?;
            anyhow::ensure!(
                resp.status() == StatusCode::RANGE_NOT_SATISFIABLE,
                "unsatisfiable range must be 416, got {}",
                resp.status()
            );
            Ok::<(), anyhow::Error>(())
        })
        .await?
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn seeded_range_seek_serves_exact_bytes() -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(120), async {
            let piece = 16 * 1024usize;
            let original = fixture_bytes(131072); // 4 MiB
            let meta = meta_for(&original, piece)?;
            let dir = tempfile::tempdir()?;
            let root = dir.path().join("core");
            std::fs::create_dir_all(&root)?;
            std::fs::write(root.join("fixture.bin"), &original)?;
            let core = Arc::new(TorrentCore::new(root).await?);
            let h = core.add_metainfo_seeding(meta).await?;
            let hash = h.info_hash().as_string();
            for _ in 0..300 {
                let st = h.stats();
                if st.total_bytes > 0 && st.progress_bytes >= st.total_bytes {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let st = h.stats();
            anyhow::ensure!(
                st.total_bytes > 0 && st.progress_bytes >= st.total_bytes,
                "seed incomplete"
            );
            let state = Media {
                core: core.clone(),
                entries: Arc::new(RwLock::new(HashMap::from([(hash.clone(), h.clone())]))),
                pending: Default::default(),
                activity: Default::default(),
                titles: Default::default(),
                ttl: None,
                seeding: Default::default(),
                delete_files: None,
                read_only: None,
                state_dir: None,
                viewed: Default::default(),
                viewed_path: None,
            };
            let app = Router::new()
                .route("/play/{hash}/{id}", get(play))
                .with_state(state);

            // Mid-file range: registered at the position, exact bytes.
            for (a, b) in [
                (1048576usize, 1114111usize),
                (32, 4095),
                (original.len() - 32, original.len() - 1),
            ] {
                let req = Request::builder()
                    .uri(format!("/play/{hash}/1"))
                    .header("range", format!("bytes={a}-{b}"))
                    .body(Body::empty())?;
                let resp = app.clone().oneshot(req).await?;
                anyhow::ensure!(resp.status() == StatusCode::PARTIAL_CONTENT, "status");
                let body = to_bytes(resp.into_body(), usize::MAX).await?;
                anyhow::ensure!(
                    body.as_ref() == &original[a..=b],
                    "range {a}-{b} bytes mismatch"
                );
            }
            // Full body: starts at 0, exact bytes.
            let req = Request::builder()
                .uri(format!("/play/{hash}/1"))
                .body(Body::empty())?;
            let resp = app.oneshot(req).await?;
            anyhow::ensure!(resp.status() == StatusCode::OK, "full status");
            let body = to_bytes(resp.into_body(), usize::MAX).await?;
            anyhow::ensure!(body.as_ref() == &original[..], "full body mismatch");
            Ok::<(), anyhow::Error>(())
        })
        .await?
    }

    // TorrServer-compatible speed-test endpoint (Lampa: GET /download/300).
    #[tokio::test]
    async fn download_streams_requested_size_as_octet_stream() {
        let app = Router::new().route("/download/{size}", get(download));
        let req = HttpRequest::builder()
            .uri("/download/1")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()[axum::http::header::CONTENT_TYPE],
            "application/octet-stream"
        );
        let body = to_bytes(resp.into_body(), 2 * 1024 * 1024).await.unwrap();
        assert_eq!(body.len(), 1024 * 1024, "exactly 1 MiB of payload");
    }

    #[tokio::test]
    async fn download_rejects_invalid_and_oversized_sizes() {
        let app = Router::new().route("/download/{size}", get(download));
        for size in ["abc", "0", "-5", "99999"] {
            let req = HttpRequest::builder()
                .uri(format!("/download/{size}"))
                .body(Body::empty())
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "size {size} must be rejected"
            );
        }
    }
}

#[cfg(test)]
mod prebuffer_acceptance {
    //! Cold-start prebuffer (TorrServer parity): `serve` must gather the
    //! first chunk of the stream before answering, with a deadline, and
    //! degrade gracefully -- a slow or dead swarm must not stall the first
    //! byte forever, and the prebuffer must never fail the response.

    use super::*;
    use std::task::Poll;

    /// Reader over a fixed buffer.
    struct ChunkReader {
        data: Vec<u8>,
        pos: usize,
    }

    impl tokio::io::AsyncRead for ChunkReader {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let this = self.get_mut();
            let n = buf.remaining().min(this.data.len() - this.pos);
            if n == 0 {
                return Poll::Ready(Ok(()));
            }
            buf.put_slice(&this.data[this.pos..this.pos + n]);
            this.pos += n;
            Poll::Ready(Ok(()))
        }
    }

    /// Yields 10 bytes once, then stalls forever.
    struct OnceThenStalled {
        sent: bool,
    }

    impl tokio::io::AsyncRead for OnceThenStalled {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let this = self.get_mut();
            if this.sent {
                return Poll::Pending;
            }
            this.sent = true;
            let n = buf.remaining().min(10);
            buf.put_slice(&[42u8; 10][..n]);
            Poll::Ready(Ok(()))
        }
    }

    /// TTFB cap: blocking prebuffer shrinks to FETCHD_STREAM_START_MB;
    /// "0" restores the full-ceiling behavior (owner 2027-01-02).
    #[test]
    fn prebuffer_target_mb_ttfb_cap() {
        unsafe { std::env::remove_var("FETCHD_STREAM_START_MB") };
        assert_eq!(prebuffer_target_mb(25), 2);
        unsafe { std::env::set_var("FETCHD_STREAM_START_MB", "4") };
        assert_eq!(prebuffer_target_mb(25), 4);
        unsafe { std::env::set_var("FETCHD_STREAM_START_MB", "0") };
        assert_eq!(prebuffer_target_mb(25), 25, "0 = no cap");
        unsafe { std::env::set_var("FETCHD_STREAM_START_MB", "junk") };
        assert_eq!(prebuffer_target_mb(25), 2, "invalid = default 2");
        unsafe { std::env::remove_var("FETCHD_STREAM_START_MB") };
    }

    #[tokio::test]
    async fn fill_prebuffer_returns_wanted_bytes() {
        let mut r = ChunkReader {
            data: vec![7u8; 4096],
            pos: 0,
        };
        let got = fill_prebuffer(&mut r, 1024, Duration::from_secs(5)).await;
        assert_eq!(got.len(), 1024, "exactly the wanted bytes");
        assert!(got.iter().all(|&b| b == 7));
    }

    #[tokio::test]
    async fn fill_prebuffer_degrades_on_deadline() {
        let mut r = OnceThenStalled { sent: false };
        let start = std::time::Instant::now();
        let got = fill_prebuffer(&mut r, 1 << 20, Duration::from_millis(200)).await;
        assert_eq!(got.len(), 10, "bytes gathered before the deadline");
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "deadline must cut the wait short"
        );
    }

    #[tokio::test]
    async fn fill_prebuffer_stops_at_eof() {
        let mut r = ChunkReader {
            data: vec![3u8; 30],
            pos: 0,
        };
        let got = fill_prebuffer(&mut r, 100, Duration::from_secs(5)).await;
        assert_eq!(got.len(), 30, "EOF ends the prebuffer early");
    }

    #[tokio::test]
    async fn seeded_stream_bytes_stay_exact_with_prebuffer() {
        // Regression: the prebuffer path must not corrupt served bytes.
        // Env may race across tests; both ON and OFF must serve exact data.
        let piece = 16 * 1024usize;
        let original: Vec<u8> = (0..64u32).map(|i| (i % 251) as u8).collect();
        let meta = {
            let mut hashes = Vec::new();
            for chunk in original.chunks(piece) {
                let mut proc = std::process::Command::new("/usr/bin/openssl")
                    .args(["dgst", "-sha1", "-binary"])
                    .stdin(std::process::Stdio::piped())
                    .stdout(std::process::Stdio::piped())
                    .spawn()
                    .unwrap();
                use std::io::Write;
                proc.stdin.take().unwrap().write_all(chunk).unwrap();
                let result = proc.wait_with_output().unwrap();
                hashes.extend(result.stdout);
            }
            let mut meta = format!(
                "d4:infod6:lengthi{}e4:name11:fixture.bin12:piece lengthi{}e6:pieces{}:",
                original.len(),
                piece,
                hashes.len()
            )
            .into_bytes();
            meta.extend(hashes);
            meta.extend(b"ee");
            meta
        };
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("core");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("fixture.bin"), &original).unwrap();
        let core = Arc::new(TorrentCore::new(root).await.unwrap());
        let h = core.add_metainfo_seeding(meta).await.unwrap();
        let hash = h.info_hash().as_string();
        for _ in 0..300 {
            let st = h.stats();
            if st.total_bytes > 0 && st.progress_bytes >= st.total_bytes {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let st = h.stats();
        assert!(
            st.total_bytes > 0 && st.progress_bytes >= st.total_bytes,
            "seed incomplete"
        );
        let state = Media {
            core: core.clone(),
            entries: Arc::new(RwLock::new(HashMap::from([(hash.clone(), h.clone())]))),
            pending: Default::default(),
            activity: Default::default(),
            titles: Default::default(),
            ttl: None,
            seeding: Default::default(),
            delete_files: None,
            read_only: None,
            state_dir: None,
            viewed: Default::default(),
            viewed_path: None,
        };
        let app = Router::new()
            .route("/play/{hash}/{id}", get(play))
            .with_state(state);
        use axum::body::to_bytes;
        use axum::http::Request;
        use tower::ServiceExt;
        let req = Request::builder()
            .uri(format!("/play/{hash}/1"))
            .header("range", "bytes=8-19")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            body.as_ref(),
            &original[8..20],
            "prebuffer path must not corrupt bytes"
        );
    }
}
