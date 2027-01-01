use axum::{
    body::Body,
    http::{Method, Request, StatusCode},
};
use fetchd_core::{api, torrent::TorrentCore, torrent_http};
use sha2::{Digest, Sha256};
use std::{
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use tower::ServiceExt;

const TEST_TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn req(
    method: Method,
    uri: &str,
    token: Option<&str>,
    host: &str,
    origin: Option<&str>,
    body: &'static str,
) -> Request<Body> {
    let mut b = Request::builder()
        .method(method)
        .uri(uri)
        .header("host", host);
    if let Some(t) = token {
        b = b.header("authorization", format!("Bearer {t}"));
    }
    if let Some(o) = origin {
        b = b.header("origin", o);
    }
    if !body.is_empty() {
        b = b.header("content-type", "application/json");
    }
    b.body(Body::from(body)).unwrap()
}

#[tokio::test]
async fn torrent_router_requires_bearer_and_loopback_host() {
    let d = tempfile::tempdir().unwrap();
    let hash: [u8; 32] = Sha256::digest(TEST_TOKEN.as_bytes()).into();
    let app = torrent_http::router(
        std::sync::Arc::new(TorrentCore::new(d.path().to_path_buf()).await.unwrap()),
        hash,
    );

    for (method, uri) in [
        (Method::GET, "/echo"),
        (Method::POST, "/torrents"),
        (Method::GET, "/stream"),
        (Method::POST, "/torrent/upload"),
    ] {
        let r = app
            .clone()
            .oneshot(req(method, uri, None, "127.0.0.1:8765", None, ""))
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "missing auth {uri}");
    }
    let wrong = app
        .clone()
        .oneshot(req(
            Method::GET,
            "/echo",
            Some("ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"),
            "127.0.0.1:8765",
            None,
            "",
        ))
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);

    // Foreign Host stays rejected: the Host allowlist is the DNS-rebinding
    // defence and is unchanged.
    let r = app
        .clone()
        .oneshot(req(
            Method::GET,
            "/echo",
            Some(TEST_TOKEN),
            "evil.example:8765",
            None,
            "",
        ))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::FORBIDDEN, "foreign host");

    // A foreign Origin is NOT rejected on the TorrServer compatibility
    // surface: Lampa on LG TV sends its own webview Origin on POSTs and
    // TorrServer performs no Origin check at all (owner blocker 2027-01-01).
    // The main API keeps its stricter Origin check (api tests).
    let r = app
        .clone()
        .oneshot(req(
            Method::GET,
            "/echo",
            Some(TEST_TOKEN),
            "127.0.0.1:8765",
            Some("http://evil.example"),
            "",
        ))
        .await
        .unwrap();
    assert_eq!(
        r.status(),
        StatusCode::OK,
        "foreign origin must be tolerated on the compat surface"
    );

    let ok = app
        .clone()
        .oneshot(req(
            Method::GET,
            "/echo",
            Some(TEST_TOKEN),
            "localhost:8765",
            Some("http://127.0.0.1:8765"),
            "",
        ))
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let list = app
        .clone()
        .oneshot(req(
            Method::POST,
            "/torrents",
            Some(TEST_TOKEN),
            "127.0.0.1:8765",
            None,
            r#"{"action":"list"}"#,
        ))
        .await
        .unwrap();
    assert_eq!(list.status(), StatusCode::OK);
}

/// Minimal HTTP/1.1 GET over a raw TCP socket with a caller-chosen Host
/// header. Returns the response status code. Used to test Host-header
/// handling that HTTP clients (reqwest/curl) normalize away.
fn raw_get_with_host(port: u16, host_header: &str, token: &str) -> StatusCode {
    use std::io::{Read, Write};
    use std::net::TcpStream;
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let req = format!(
        "GET /echo HTTP/1.1\r\nHost: {host_header}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).unwrap();
    let mut buf = [0u8; 256];
    let n = stream.read(&mut buf).unwrap();
    let head = String::from_utf8_lossy(&buf[..n]);
    let code: u16 = head
        .split_whitespace()
        .nth(1)
        .unwrap_or("0")
        .parse()
        .unwrap_or(0);
    StatusCode::from_u16(code).unwrap()
}

struct Daemon(Child);
impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn private_dir(parent: &std::path::Path, name: &str) -> PathBuf {
    let p = parent.join(name);
    std::fs::create_dir(&p).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o700)).unwrap();
    p
}

#[tokio::test]
async fn daemon_merges_torrent_routes_behind_auth() {
    let env = "FETCHD_ALLOWED_HOSTS";
    let d = tempfile::tempdir().unwrap();
    let state = private_dir(d.path(), "state");
    let downloads = private_dir(d.path(), "downloads");
    let torrents = private_dir(d.path(), "torrents");
    let token_path = d.path().join("token");
    std::fs::write(&token_path, TEST_TOKEN).unwrap();
    std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    let port = {
        let s = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        s.local_addr().unwrap().port()
    };
    let base = format!("http://127.0.0.1:{port}");
    let child = Command::new(env!("CARGO_BIN_EXE_fetchd"))
        .args([
            "--experimental",
            "--state-dir",
            state.to_str().unwrap(),
            "--root",
            downloads.to_str().unwrap(),
            "--token-file",
            token_path.to_str().unwrap(),
            "--torrent-root",
            torrents.to_str().unwrap(),
            "--port",
            &port.to_string(),
        ])
        .env_remove(env)
        // Hermeticity: other tests in this binary toggle FETCHD_ANONYMOUS in
        // the shared process environment; the child inherits it and would
        // silently skip the bearer check, making the 401 assertions vacuous.
        .env("FETCHD_ANONYMOUS", "0")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _daemon = Daemon(child);
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if http
            .get(format!("{base}/api/v1/health"))
            .bearer_auth(TEST_TOKEN)
            .send()
            .await
            .is_ok_and(|r| r.status() == StatusCode::OK)
        {
            break;
        }
        assert!(Instant::now() < deadline, "daemon did not become ready");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    for uri in ["/echo", "/api/v1/status"] {
        let r = http.get(format!("{base}{uri}")).send().await.unwrap();
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "unauth {uri}");
    }
    let r = http
        .post(format!("{base}/torrents"))
        .json(&serde_json::json!({"action":"list"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "unauth /torrents");
    // Forge the Host header over a raw TCP connection: reqwest/hyper
    // regenerate the Host header from the URI and silently drop a manually
    // set one, so a reqwest-based "forged host" request never actually
    // forges anything (this assertion was vacuous before).
    let forged = raw_get_with_host(port, "evil.example", TEST_TOKEN);
    assert_eq!(forged, StatusCode::FORBIDDEN, "forged host");
    let r = http
        .get(format!("{base}/echo"))
        .bearer_auth(TEST_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let r = http
        .post(format!("{base}/torrents"))
        .bearer_auth(TEST_TOKEN)
        .json(&serde_json::json!({"action":"list"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let _ = api::load_token_hash(token_path).unwrap();
}
