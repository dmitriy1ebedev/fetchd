//! Acceptance tests for Torrent API authentication requirements (A2).
//!
//! Every test exercises the real production router constructor
//! (`torrent_http::router_with_auth`, the same one merged by the daemon in
//! `src/bin/fetchd.rs` and used by the standalone `fetchd-lampa` binary)
//! with the production constant-time SHA-256 Bearer verification from
//! `api::bearer_matches`. No mocked authorization, no external peers, no
//! network access: the only fixture is a locally generated metainfo.
//!
//! Required behavior: anonymous clients must not list/add/remove/control
//! torrents or upload metainfo, magnet registration must be rejected
//! before any mutation when credentials are missing or wrong, malformed
//! requests must be rejected by the auth layer before body parsing, while
//! legitimate authorized operations and safe read-only media routes stay
//! available.

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tower::ServiceExt;

const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const WRONG_TOKEN: &str = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";

fn token_hash() -> [u8; 32] {
    Sha256::digest(TOKEN.as_bytes()).into()
}

async fn test_core() -> (TempDir, Arc<fetchd_core::torrent::TorrentCore>) {
    let root = TempDir::new().expect("temp root");
    let core = Arc::new(
        fetchd_core::torrent::TorrentCore::new(root.path().to_path_buf())
            .await
            .expect("torrent core"),
    );
    (root, core)
}

/// The actual shared production constructor used by both the daemon and the
/// standalone binary: `router_with_auth` with the real token hash produced
/// by the secure token loader semantics (SHA-256 of the bearer token).
fn production_router(core: Arc<fetchd_core::torrent::TorrentCore>) -> Router {
    fetchd_core::torrent_http::router_with_auth(
        core,
        fetchd_core::torrent_http::TorrentAuth {
            token_hash: token_hash(),
        },
    )
}

/// Response payload shape. Not every response is JSON: auth/admin errors
/// return `{"error": ...}`, but 404/409 statuses have empty bodies and
/// media routes return plain text or binary streams. Parsing every body as
/// JSON would panic on those, so JSON is only parsed when the body is
/// non-empty and announces `application/json`.
#[derive(Debug)]
enum Payload {
    Json(Value),
    Text(String),
    Empty,
}

async fn send(app: Router, request: Request<Body>) -> (StatusCode, Payload) {
    let response = app.oneshot(request).await.expect("router response");
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let bytes = axum::body::to_bytes(response.into_body(), 8 * 1024 * 1024)
        .await
        .expect("response body");
    if bytes.is_empty() {
        return (status, Payload::Empty);
    }
    if content_type.starts_with("application/json")
        && let Ok(value) = serde_json::from_slice(&bytes)
    {
        return (status, Payload::Json(value));
    }
    (
        status,
        Payload::Text(String::from_utf8_lossy(&bytes).into_owned()),
    )
}

fn bearer(token: &str) -> (&'static str, String) {
    ("authorization", format!("Bearer {token}"))
}

fn raw_request(
    method: &str,
    uri: &str,
    content_type: Option<&str>,
    headers: &[(&str, String)],
    body: Vec<u8>,
) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(ct) = content_type {
        builder = builder.header(header::CONTENT_TYPE, ct);
    }
    for (name, value) in headers {
        builder = builder.header(*name, value.as_str());
    }
    builder.body(Body::from(body)).expect("request")
}

fn post_torrents_json(body: Value, headers: &[(&str, String)]) -> Request<Body> {
    raw_request(
        "POST",
        "/torrents",
        Some("application/json"),
        headers,
        body.to_string().into_bytes(),
    )
}

/// Locally generated single-file metainfo (no tracker, no peers, no
/// network): a 64-byte file with one 64-byte piece, SHA-1 piece digest via
/// the local openssl binary, mirroring the repository's own fixtures.
async fn metainfo_fixture() -> Vec<u8> {
    let mut original = Vec::new();
    for i in 0u64..2 {
        original.extend_from_slice(&Sha256::digest(i.to_le_bytes()));
    }
    let piece = 64usize;
    let mut hashes = Vec::new();
    {
        use std::io::Write;
        let mut proc = std::process::Command::new("/usr/bin/openssl")
            .args(["dgst", "-sha1", "-binary"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("openssl");
        proc.stdin
            .take()
            .unwrap()
            .write_all(&original)
            .expect("openssl stdin");
        let out = proc.wait_with_output().expect("openssl output");
        assert!(
            out.status.success() && out.stdout.len() == 20,
            "piece digest"
        );
        hashes.extend(out.stdout);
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
}

fn multipart_body(file_bytes: &[u8], boundary: &str) -> Vec<u8> {
    let mut body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"fixture.torrent\"\r\nContent-Type: application/x-bittorrent\r\n\r\n"
    )
    .into_bytes();
    body.extend_from_slice(file_bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    body
}

/// Valid credential: authenticated list must succeed (previously ignored;
/// `router_with_auth` now accepts token state).
#[tokio::test]
async fn valid_token_list_is_ok() {
    let (_root, core) = test_core().await;
    let (status, payload) = send(
        production_router(core),
        post_torrents_json(json!({ "action": "list", "link": "" }), &[bearer(TOKEN)]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "valid token list must return 200");
    match payload {
        Payload::Json(value) => assert_eq!(value.as_array().expect("array"), &Vec::<Value>::new()),
        other => panic!("expected JSON array, got {other:?}"),
    }
}

/// Missing credentials: every anonymous administrative action must be
/// rejected with 401 before dispatch.
#[tokio::test]
async fn anonymous_admin_actions_are_unauthorized() {
    let (_root, core) = test_core().await;
    let app = production_router(core);
    for action in ["list", "get", "add", "rem"] {
        let (status, payload) = send(
            app.clone(),
            post_torrents_json(json!({ "action": action, "link": "", "hash": "" }), &[]),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "anonymous action {action} must return 401"
        );
        match payload {
            Payload::Json(value) => assert_eq!(value["error"], "unauthorized"),
            other => panic!("anonymous {action}: expected JSON error, got {other:?}"),
        }
    }
}

/// Wrong credential: an invalid Bearer token must be rejected with 401 for
/// every administrative action, including mutations.
#[tokio::test]
async fn wrong_token_admin_actions_are_unauthorized() {
    let (_root, core) = test_core().await;
    let app = production_router(core);
    for action in ["list", "get", "add", "rem"] {
        let (status, _) = send(
            app.clone(),
            post_torrents_json(
                json!({ "action": action, "link": "", "hash": "" }),
                &[bearer(WRONG_TOKEN)],
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "wrong-token action {action} must return 401"
        );
    }
}

/// Malformed requests must hit the auth layer before any body parsing:
/// anonymous garbage/absent bodies yield 401 (never 400/415/422), while an
/// authenticated malformed JSON body reaches the extractor and is rejected
/// by JSON parsing itself.
#[tokio::test]
async fn malformed_requests_rejected_before_body_parse() {
    let (_root, core) = test_core().await;
    let app = production_router(core);

    // Anonymous + malformed JSON body: auth must fire first -> 401.
    let (status, _) = send(
        app.clone(),
        raw_request(
            "POST",
            "/torrents",
            Some("application/json"),
            &[],
            b"{not-json".to_vec(),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "anonymous malformed JSON must be rejected by auth before parsing"
    );

    // Anonymous + absent content type and empty body -> 401.
    let (status, _) = send(
        app.clone(),
        raw_request("POST", "/torrents", None, &[], Vec::new()),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "anonymous empty-body request must be rejected by auth first"
    );

    // Anonymous + multipart content type aimed at the JSON endpoint -> 401.
    let (status, _) = send(
        app.clone(),
        raw_request(
            "POST",
            "/torrents",
            Some("multipart/form-data; boundary=x"),
            &[],
            b"garbage".to_vec(),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "anonymous multipart-to-JSON request must be rejected by auth first"
    );

    // Authenticated malformed JSON passes auth and is rejected by the
    // JSON extractor (axum returns 400 for JSON rejections), proving
    // parsing happens after authentication.
    let (status, _) = send(
        app,
        raw_request(
            "POST",
            "/torrents",
            Some("application/json"),
            &[bearer(TOKEN)],
            b"{not-json".to_vec(),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "authenticated malformed JSON must reach body parsing (400)"
    );
}

/// Multipart upload endpoint: anonymous and wrong-token uploads must be
/// rejected with 401 before the multipart body is extracted.
#[tokio::test]
async fn anonymous_multipart_upload_is_unauthorized() {
    let (_root, core) = test_core().await;
    let app = production_router(core);
    let boundary = "fetchd-acceptance-boundary";
    let body = multipart_body(b"plausible-but-invalid-torrent-data", boundary);

    let (status, _) = send(
        app.clone(),
        raw_request(
            "POST",
            "/torrent/upload",
            Some(&format!("multipart/form-data; boundary={boundary}")),
            &[],
            body.clone(),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "anonymous upload must return 401"
    );

    let (status, _) = send(
        app.clone(),
        raw_request(
            "POST",
            "/torrent/upload",
            Some(&format!("multipart/form-data; boundary={boundary}")),
            &[bearer(WRONG_TOKEN)],
            body,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "wrong-token upload must return 401"
    );

    let (status, _) = send(
        app,
        raw_request("POST", "/torrent/upload", None, &[], Vec::new()),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "anonymous empty upload must return 401"
    );
}

/// Legitimate authorized operations: the full upload -> list -> get ->
/// remove lifecycle works with a valid token, using a locally generated
/// metainfo and no external peers.
#[tokio::test]
async fn authenticated_upload_list_get_remove_lifecycle() {
    let (_root, core) = test_core().await;
    let app = production_router(core);
    let meta = metainfo_fixture().await;
    let boundary = "fetchd-acceptance-boundary";

    let (status, payload) = send(
        app.clone(),
        raw_request(
            "POST",
            "/torrent/upload",
            Some(&format!("multipart/form-data; boundary={boundary}")),
            &[bearer(TOKEN)],
            multipart_body(&meta, boundary),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "authorized upload must succeed");
    let hash = match payload {
        Payload::Json(value) => {
            assert_eq!(value["name"], "fixture.bin");
            value["hash"].as_str().expect("hash").to_string()
        }
        other => panic!("expected JSON upload status, got {other:?}"),
    };
    assert_eq!(hash.len(), 40, "info hash must be 40 hex characters");

    let (status, payload) = send(
        app.clone(),
        post_torrents_json(json!({ "action": "list", "link": "" }), &[bearer(TOKEN)]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    match payload {
        Payload::Json(value) => {
            let items = value.as_array().expect("array");
            assert_eq!(items.len(), 1);
            assert_eq!(items[0]["hash"], hash.as_str());
        }
        other => panic!("expected JSON list, got {other:?}"),
    }

    let (status, payload) = send(
        app.clone(),
        post_torrents_json(
            json!({ "action": "get", "hash": hash.as_str(), "link": "" }),
            &[bearer(TOKEN)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    match payload {
        Payload::Json(value) => assert_eq!(value["hash"], hash.as_str()),
        other => panic!("expected JSON get, got {other:?}"),
    }

    let (status, _) = send(
        app.clone(),
        post_torrents_json(
            json!({ "action": "rem", "hash": hash.as_str(), "link": "" }),
            &[bearer(TOKEN)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "authorized remove must succeed");

    let (status, payload) = send(
        app,
        post_torrents_json(json!({ "action": "list", "link": "" }), &[bearer(TOKEN)]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    match payload {
        Payload::Json(value) => assert_eq!(value.as_array().expect("array"), &Vec::<Value>::new()),
        other => panic!("expected empty JSON list, got {other:?}"),
    }
}

/// Anonymous magnet registration must be rejected before `add_magnet`
/// runs, so no torrent state is mutated. Also covered: wrong token and the
/// backwards-compatible fail-closed `router()` constructor.
#[tokio::test]
async fn anonymous_magnet_stream_is_rejected_before_mutation() {
    let (_root, core) = test_core().await;
    let magnet = "magnet%3A%3Fxt%3Durn%3Abtih%3A".to_string() + &"a".repeat(40);

    // Anonymous: missing Bearer credential -> fail closed before mutation.
    let (status, _) = send(
        production_router(core.clone()),
        Request::builder()
            .uri(format!("/stream?link={magnet}&play"))
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "anonymous magnet stream must return 401"
    );

    // Wrong token with a 32-byte hash echoed in the query -> 401.
    let uri = format!(
        "/stream?link={magnet}&play&token_hash={hash32}",
        hash32 = "0".repeat(32)
    );
    let (status, _) = send(
        production_router(core.clone()),
        Request::builder()
            .uri(&uri)
            .header("authorization", format!("Bearer {WRONG_TOKEN}"))
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "wrong-token magnet stream must return 401"
    );

    // Backwards-compatible constructor fails closed for magnets too.
    let (status, _) = send(
        fetchd_core::torrent_http::router(core.clone()),
        Request::builder()
            .uri(format!("/stream?link={magnet}&play"))
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "fail-closed router must reject anonymous magnets"
    );

    // No mutation happened: the authenticated list is still empty.
    let (status, payload) = send(
        production_router(core),
        post_torrents_json(json!({ "action": "list", "link": "" }), &[bearer(TOKEN)]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    match payload {
        Payload::Json(value) => assert_eq!(
            value.as_array().expect("array"),
            &Vec::<Value>::new(),
            "rejected magnets must not mutate torrent state"
        ),
        other => panic!("expected empty JSON list, got {other:?}"),
    }
}

/// Safe media routes stay anonymous-compatible: playback and read-only
/// stream routes are reachable without credentials and fail via 404 for
/// unknown torrents, never via auth.
#[tokio::test]
async fn safe_media_routes_stay_open() {
    let (_root, core) = test_core().await;
    let app = production_router(core);

    let (status, payload) = send(
        app.clone(),
        Request::builder()
            .uri("/echo")
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "media echo must stay open");
    match payload {
        Payload::Text(text) => assert_eq!(text, "fetchd-experimental"),
        other => panic!("expected plain-text echo, got {other:?}"),
    }

    let unknown = "a".repeat(40);
    let (status, _) = send(
        app.clone(),
        Request::builder()
            .uri(format!("/play/{unknown}/1"))
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "anonymous play must stay open (404 for unknown hash, not 401/403)"
    );

    let (status, _) = send(
        app,
        Request::builder()
            .uri(format!("/stream?link={unknown}&play"))
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "non-magnet anonymous stream must stay open (404, not 401/403)"
    );
}

/// Authenticated unknown action: dispatch still rejects unknown actions
/// without leaking admin state (501 + explicit error).
#[tokio::test]
async fn authenticated_unknown_action_is_not_implemented() {
    let (_root, core) = test_core().await;
    let (status, payload) = send(
        production_router(core),
        post_torrents_json(json!({ "action": "bogus", "link": "" }), &[bearer(TOKEN)]),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_IMPLEMENTED,
        "unknown action must be 501"
    );
    match payload {
        Payload::Json(value) => assert_eq!(value["error"], "action not implemented"),
        other => panic!("expected JSON error, got {other:?}"),
    }
}

/// Authenticated add with a non-magnet link is rejected by the handler
/// before any network access (400 + explicit error).
#[tokio::test]
async fn authenticated_non_magnet_add_is_rejected() {
    let (_root, core) = test_core().await;
    let (status, payload) = send(
        production_router(core),
        post_torrents_json(
            json!({ "action": "add", "link": "http://example.invalid/fixture.torrent" }),
            &[bearer(TOKEN)],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    match payload {
        Payload::Json(value) => {
            assert_eq!(value["error"], "magnet only in experimental API")
        }
        other => panic!("expected JSON error, got {other:?}"),
    }
}

#[tokio::test]
async fn request_cannot_supply_expected_verifier() {
    let (_root, core) = test_core().await;
    let app = production_router(core.clone());
    let digest = Sha256::digest(WRONG_TOKEN.as_bytes());
    let encoded = digest
        .iter()
        .map(|b| format!("%{b:02X}"))
        .collect::<String>();
    for path in ["/stream", "/stream/movie"] {
        let uri = format!(
            "{path}?link=magnet%3A%3Fxt%3Durn%3Abtih%3A{}&token_hash={encoded}",
            "a".repeat(40)
        );
        let (status, _) = send(
            app.clone(),
            raw_request("GET", &uri, None, &[bearer(WRONG_TOKEN)], Vec::new()),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    let (status, payload) = send(
        app,
        post_torrents_json(json!({"action":"list"}), &[bearer(TOKEN)]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    match payload {
        Payload::Json(v) => assert_eq!(v, json!([])),
        other => panic!("unexpected payload {other:?}"),
    }
    let (status, _) = send(
        fetchd_core::torrent_http::router(core),
        post_torrents_json(json!({"action":"list"}), &[bearer(TOKEN)]),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[test]
fn secure_token_loader_rejects_unsafe_file() {
    use std::os::unix::fs::PermissionsExt;
    let root = TempDir::new().unwrap();
    let path = root.path().join("token");
    std::fs::write(&path, TOKEN).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(
        fetchd_core::api::load_token_hash(path.clone()).unwrap(),
        token_hash()
    );
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(fetchd_core::api::load_token_hash(path).is_err());
}
