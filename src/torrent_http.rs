use crate::torrent::TorrentCore;
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use librqbit::ManagedTorrent;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt},
    sync::RwLock,
};
#[derive(Clone)]
struct Media {
    auth: Option<TorrentAuth>,
    core: Arc<TorrentCore>,
    entries: Arc<RwLock<HashMap<String, Arc<ManagedTorrent>>>>,
}
/// Bearer token hash protecting the torrent admin routes and magnet
/// side effects. Constant-time comparison shared with the native API auth.
#[derive(Clone)]
pub struct TorrentAuth {
    pub token_hash: [u8; 32],
}
async fn torrent_auth(
    State(s): State<Option<TorrentAuth>>,
    r: axum::extract::Request,
    n: Next,
) -> Response {
    if !s
        .as_ref()
        .is_some_and(|a| crate::api::bearer_matches(r.headers(), &a.token_hash))
    {
        return error(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    n.run(r).await
}
#[derive(Deserialize)]
struct Request {
    action: String,
    link: Option<String>,
    hash: Option<String>,
}
fn error(code: StatusCode, msg: &str) -> Response {
    (code, Json(json!({"error":msg}))).into_response()
}
fn status(h: &ManagedTorrent) -> Value {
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

    let files=h.with_metadata(|m|m.file_infos.iter().enumerate().map(|(i,f)|json!({"id":i+1,"path":f.relative_filename.to_string_lossy(),"length":f.len})).collect::<Vec<_>>()).unwrap_or_default();
    json!({"hash":h.info_hash().as_string(),"name":h.name(),"title":h.name(),"stat_string":s.state.to_string(),"download_speed":download_speed,"upload_speed":upload_speed,"uploaded_bytes":s.uploaded_bytes,"loaded_size":s.progress_bytes,"torrent_size":s.total_bytes,"file_stats":files})
}
async fn register(s: &Media, h: Arc<ManagedTorrent>) -> Value {
    let v = status(&h);
    s.entries.write().await.insert(h.info_hash().as_string(), h);
    v
}
async fn upload(State(s): State<Media>, mut multipart: axum::extract::Multipart) -> Response {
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
        match tokio::time::timeout(Duration::from_secs(30), s.core.add_metainfo(bytes.to_vec()))
            .await
        {
            Ok(Ok(h)) => items.push(register(&s, h).await),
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
async fn torrents(State(s): State<Media>, Json(r): Json<Request>) -> Response {
    match r.action.as_str() {
        "list" => Json(
            s.entries
                .read()
                .await
                .values()
                .map(|h| status(h))
                .collect::<Vec<_>>(),
        )
        .into_response(),
        "get" => match s.entries.read().await.get(r.hash.as_deref().unwrap_or("")) {
            Some(h) => Json(status(h)).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        },
        "rem" => {
            let hash = r.hash.as_deref().unwrap_or("");
            let h = s.entries.read().await.get(hash).cloned();
            let Some(h) = h else {
                return StatusCode::NOT_FOUND.into_response();
            };
            match s.core.remove(&h).await {
                Ok(()) => {
                    s.entries.write().await.remove(hash);
                    StatusCode::OK.into_response()
                }
                Err(_) => error(StatusCode::CONFLICT, "remove failed"),
            }
        }
        "add" => {
            let Some(link) = r.link else {
                return error(StatusCode::BAD_REQUEST, "link required");
            };
            if !link.starts_with("magnet:?") {
                return error(StatusCode::BAD_REQUEST, "magnet only in experimental API");
            }
            match tokio::time::timeout(Duration::from_secs(30), s.core.add_magnet(&link)).await {
                Ok(Ok(h)) => {
                    let v = status(&h);
                    s.entries.write().await.insert(h.info_hash().as_string(), h);
                    Json(v).into_response()
                }
                _ => error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "torrent metadata unavailable",
                ),
            }
        }
        _ => error(StatusCode::NOT_IMPLEMENTED, "action not implemented"),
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
        )
            .into_response();
    };
    let Ok(Ok(mut reader)) = tokio::time::timeout(
        Duration::from_secs(30),
        h.stream_with_read_ahead(
            id,
            crate::adaptive_window::WindowPolicy::default().initial_bytes,
        ),
    )
    .await
    else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    if !matches!(
        tokio::time::timeout(
            Duration::from_secs(10),
            reader.seek(std::io::SeekFrom::Start(start))
        )
        .await,
        Ok(Ok(_))
    ) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let count = end - start + 1;
    let stream = futures_util::stream::try_unfold(
        (
            reader.take(count),
            crate::adaptive_window::AdaptiveWindow::new(Default::default())
                .expect("valid default policy"),
            std::time::Instant::now(),
        ),
        |(mut r, mut controller, last)| async move {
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
            Ok(Some((b, (r, controller, now))))
        },
    );
    let mut response = Response::builder()
        .status(if partial { 206 } else { 200 })
        .header("accept-ranges", "bytes")
        .header("content-type", "application/octet-stream")
        .header("content-length", count);
    if partial {
        response = response.header("content-range", format!("bytes {start}-{end}/{len}"))
    }
    response.body(Body::from_stream(stream)).unwrap()
}
async fn play(
    State(s): State<Media>,
    Path((hash, id)): Path<(String, usize)>,
    headers: HeaderMap,
) -> Response {
    serve(s, hash, id, headers).await
}
fn admin_media(core: Arc<TorrentCore>, auth: Option<TorrentAuth>) -> Media {
    Media {
        auth,
        core,
        entries: Default::default(),
    }
}
async fn stream(
    State(s): State<Media>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let Some(mut hash) = q.get("link").cloned() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if hash.starts_with("magnet:?") {
        // Magnet registration is a side effect: require valid credentials
        // before add_magnet runs. Fail closed when no auth state exists.
        if !s
            .auth
            .as_ref()
            .is_some_and(|a| crate::api::bearer_matches(&headers, &a.token_hash))
        {
            return error(StatusCode::UNAUTHORIZED, "unauthorized");
        }
        match tokio::time::timeout(Duration::from_secs(30), s.core.add_magnet(&hash)).await {
            Ok(Ok(h)) => {
                hash = h.info_hash().as_string();
                register(&s, h).await;
            }
            _ => {
                return error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "magnet metadata unavailable",
                );
            }
        }
    }
    if q.contains_key("stat") {
        return match s.entries.read().await.get(&hash) {
            Some(h) => Json(status(h)).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        };
    }
    if !q.contains_key("play") {
        return StatusCode::NOT_IMPLEMENTED.into_response();
    }
    let id = q.get("index").and_then(|v| v.parse().ok()).unwrap_or(1);
    serve(s, hash, id, headers).await
}
/// Shared full routing: playback stays anonymous, admin routes and magnet
/// side effects are protected by the token auth layer. Callers pass the
/// resulting Router to `axum::serve` or merge it into the daemon API.
/// Auth is applied per admin route as a layer, so it runs before any body
/// extraction while keeping the original top-level paths.
fn full_routes(core: Arc<TorrentCore>, auth: Option<TorrentAuth>) -> Router {
    let media = admin_media(core, auth.clone());
    Router::new()
        .route("/echo", get(|| async { "fetchd-experimental" }))
        .route(
            "/torrents",
            post(torrents).layer(middleware::from_fn_with_state(auth.clone(), torrent_auth)),
        )
        .route(
            "/torrent/upload",
            post(upload)
                .layer(axum::extract::DefaultBodyLimit::max(9 * 1024 * 1024))
                .layer(middleware::from_fn_with_state(auth, torrent_auth)),
        )
        .route("/play/{hash}/{id}", get(play))
        .route("/stream", get(stream))
        .route("/stream/{*fname}", get(stream))
        .with_state(media)
}
/// Token-state constructor for callers that hold a token hash
/// (daemon merge, standalone binaries). Same routing as `router()`.
pub fn router_with_auth(core: Arc<TorrentCore>, auth: TorrentAuth) -> Router {
    full_routes(core, Some(auth))
}
/// Backwards-compatible constructor for tests without auth state.
/// Admin routes and magnet side effects fail closed with 401.
pub fn router(core: Arc<TorrentCore>) -> Router {
    full_routes(core, None)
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
                auth: None,
                core,
                entries: Arc::new(RwLock::new(HashMap::from([(hash.clone(), h.clone())]))),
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
            let token = "a".repeat(64);
            let app=router_with_auth(core.clone(), TorrentAuth { token_hash: Sha256::digest(token.as_bytes()).into() });
            let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let base=format!("http://{}",listener.local_addr()?);
            let task=tokio::spawn(async move{axum::serve(listener,app).await});
            let http=reqwest::Client::builder().timeout(Duration::from_secs(40)).build()?;
            let boundary="fetchd-test-boundary-147";
            let mut body=format!("--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"fixture.torrent\"\r\nContent-Type: application/x-bittorrent\r\n\r\n").into_bytes();
            body.extend(meta.clone());
            body.extend(format!("\r\n--{boundary}--\r\n").as_bytes());
            let response=http.post(format!("{base}/torrent/upload"))
                .bearer_auth(&token)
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
                .header("range","bytes=65530-65600").send().await?;
            assert_eq!(response.status().as_u16(),206);
            assert_eq!(&response.bytes().await?[..],&original[65530..65601]);
            println!("TCP_RANGE=PASS");
            let response=http.get(format!("{base}/stream?link={hash}&index=1&play")).send().await?;
            assert_eq!(response.status().as_u16(),200);
            assert_eq!(&response.bytes().await?[..],&original[..]);
            println!("TCP_FULL_SHA256=PASS");
            let response=http.head(format!("{base}/play/{hash}/1")).send().await?;
            assert_eq!(response.status().as_u16(),200);
            assert_eq!(response.headers()["content-length"].to_str()?.parse::<usize>()?,original.len());
            println!("HEAD=PASS");
            let response=http.post(format!("{base}/torrents")).bearer_auth(&token).json(&json!({"action":"get","hash":hash})).send().await?;
            let stats:Value=response.json().await?;
            assert!(stats.get("download_speed").is_some() && stats.get("upload_speed").is_some());
            println!("STATS=PASS");
            let response=http.post(format!("{base}/torrents")).bearer_auth(&token).json(&json!({"action":"rem","hash":hash})).send().await?;
            assert_eq!(response.status().as_u16(),200);
            assert_eq!(std::fs::read(client.path().join("fixture.bin"))?,original);
            println!("SAFE_REMOVE=PASS");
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
