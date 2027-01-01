use crate::queue::{NewJob, Queue};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, Request, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use subtle::ConstantTimeEq;
#[derive(Clone)]
pub struct Api {
    pub database: PathBuf,
    pub root: PathBuf,
    pub token_hash: [u8; 32],
}
fn reply(code: StatusCode, value: Value) -> Response {
    (code, Json(value)).into_response()
}
fn rejected() -> Response {
    reply(StatusCode::CONFLICT, json!({"error":"rejected"}))
}
fn invalid_job(reason: &'static str) -> Response {
    reply(
        StatusCode::BAD_REQUEST,
        json!({"error":"invalid job","reason":reason}),
    )
}
fn retry_at(j: &crate::queue::Job) -> Option<i64> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs() as i64;
    (j.state == "RETRY_WAIT" && j.updated_at > now).then_some(j.updated_at)
}
/// LAN test-mode opt-in: when FETCHD_ANONYMOUS=1 the daemon skips credential
/// checks entirely (loopback-bound instance behind an explicit proxy).
fn anonymous_enabled(value: &str) -> bool {
    value == "1"
}

pub fn bearer_valid(headers: &HeaderMap, hash: &[u8; 32]) -> bool {
    if anonymous_enabled(&std::env::var("FETCHD_ANONYMOUS").unwrap_or_default()) {
        return true;
    }
    let Some(value) = headers.get("authorization").and_then(|v| v.to_str().ok()) else {
        return false;
    };
    if let Some(v) = value.strip_prefix("Bearer ") {
        let h: [u8; 32] = Sha256::digest(v.as_bytes()).into();
        return bool::from(h.ct_eq(hash));
    }
    // TorrServer/Lampa compatibility: HTTP Basic auth with an arbitrary login
    // and the fetchd token in the password slot (same hash comparison).
    if let Some(v) = value.strip_prefix("Basic ") {
        use base64::Engine as _;
        if let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(v.trim_ascii())
            && let Ok(text) = String::from_utf8(decoded)
            && let Some((_, pass)) = text.split_once(':')
        {
            let h: [u8; 32] = Sha256::digest(pass.as_bytes()).into();
            return bool::from(h.ct_eq(hash));
        }
    }
    false
}

fn host_bare(host: &str) -> String {
    let host = host.rsplit_once('@').map_or(host, |(_, h)| h);
    let bare = if let Some(inside) = host
        .strip_prefix('[')
        .and_then(|h| h.split_once(']').map(|(a, _)| a))
    {
        inside
    } else if let Some((h, port)) = host.rsplit_once(':') {
        if port.bytes().all(|b| b.is_ascii_digit()) {
            h
        } else {
            host
        }
    } else {
        host
    };
    bare.to_ascii_lowercase()
}

fn host_matches(host: &str) -> bool {
    let bare = host_bare(host);
    let allowed = std::env::var("FETCHD_ALLOWED_HOSTS").unwrap_or_default();
    let mut extra = allowed
        .split(',')
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(host_bare);
    matches!(bare.as_str(), "localhost" | "127.0.0.1" | "::1") || extra.any(|v| v == bare)
}

/// Host-header-only variant of [`host_allowed`]. Used by the TorrServer
/// compatibility router: TV clients (Lampa on LG webOS) send their own
/// webview Origin on POSTs and TorrServer performs no Origin check at all.
/// The Host allowlist remains the DNS-rebinding defence. The main API keeps
/// its stricter Origin check.
pub fn host_header_allowed(headers: &HeaderMap) -> bool {
    match headers.get("host").and_then(|v| v.to_str().ok()) {
        Some(host) => host_matches(host),
        None => true,
    }
}

pub fn host_allowed(headers: &HeaderMap) -> bool {
    if let Some(host) = headers.get("host").and_then(|v| v.to_str().ok())
        && !host_matches(host)
    {
        return false;
    }
    if let Some(origin) = headers.get("origin").and_then(|v| v.to_str().ok()) {
        let Ok(url) = reqwest::Url::parse(origin) else {
            return false;
        };
        if !matches!(url.scheme(), "http" | "https") || !host_matches(url.host_str().unwrap_or(""))
        {
            return false;
        }
    }
    true
}

async fn auth(State(s): State<Api>, r: Request, n: Next) -> Response {
    if !bearer_valid(r.headers(), &s.token_hash) {
        return reply(StatusCode::UNAUTHORIZED, json!({"error":"unauthorized"}));
    }
    if !host_allowed(r.headers()) {
        return reply(StatusCode::FORBIDDEN, json!({"error":"forbidden host"}));
    }
    n.run(r).await
}
async fn db<T: Send + 'static>(
    s: Api,
    f: impl FnOnce(&mut Queue) -> anyhow::Result<T> + Send + 'static,
) -> anyhow::Result<T> {
    tokio::task::spawn_blocking(move || {
        f(&mut if s.database.exists() {
            Queue::open_existing(&s.database)?
        } else {
            Queue::open(&s.database)?
        })
    })
    .await?
}
pub fn load_token_hash(token_file: PathBuf) -> anyhow::Result<[u8; 32]> {
    use anyhow::ensure;
    use std::{
        fs::OpenOptions,
        io::Read,
        os::unix::fs::{MetadataExt, OpenOptionsExt},
    };
    let file = OpenOptions::new()
        .read(true)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(token_file)?;
    let m = file.metadata()?;
    ensure!(
        m.is_file()
            && m.nlink() == 1
            && m.mode() & 0o077 == 0
            && m.len() <= 128
            && m.uid() == rustix::process::geteuid().as_raw(),
        "unsafe token file"
    );
    let mut token = String::new();
    file.take(129).read_to_string(&mut token)?;
    let token = token.trim();
    ensure!(
        token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid token"
    );
    Ok(Sha256::digest(token.as_bytes()).into())
}

pub fn load_api(database: PathBuf, root: PathBuf, token_file: PathBuf) -> anyhow::Result<Api> {
    use anyhow::ensure;
    use std::os::unix::fs::MetadataExt;
    let token_hash = load_token_hash(token_file)?;
    let root = std::fs::canonicalize(root)?;
    let m = std::fs::metadata(&root)?;
    ensure!(
        m.is_dir() && m.uid() == rustix::process::geteuid().as_raw() && m.mode() & 0o077 == 0,
        "download root must be private and user-owned"
    );
    Ok(Api {
        database,
        root,
        token_hash,
    })
}
async fn show(State(s): State<Api>, Path(id): Path<String>) -> Response {
    match db(s, move |q| Ok((q.get(&id)?,q.computed_digest(&id)?))).await {
        Ok((Some(j),digest)) => Json(
            json!({"computed_sha256":digest,"id":j.id,"state":j.state,"destination":j.destination,
            "priority":j.priority,"expected_size":j.expected_size,"downloaded":j.downloaded,"updated_at":j.updated_at,"retry_at":retry_at(&j),"engine":j.engine,"total_bytes":j.total_bytes,"bytes_per_second":j.bytes_per_second,"eta_seconds":j.total_bytes.zip(j.bytes_per_second).filter(|(_,r)|*r>0.0).map(|(n,r)|n.saturating_sub(j.downloaded).max(0) as f64/r),"attempts":j.attempts,"error":j.error,"integrity":if j.sha256.is_some(){"expected_sha256"}else{"unverified_source"}}),
        )
        .into_response(),
        Ok((None,_)) => reply(StatusCode::NOT_FOUND, json!({"error":"not found"})),
        Err(_) => rejected(),
    }
}
async fn health() -> Json<Value> {
    Json(json!({"status":"ok","experimental":true,"version":env!("CARGO_PKG_VERSION")}))
}

async fn status(State(s): State<Api>) -> Response {
    match db(s, move |q| {
        let jobs = q.status_counts()?;
        let leases = q.active_lease_count()?;
        let recovering = q.recovering_count()?;
        Ok(json!({
            "status":"ok",
            "version": env!("CARGO_PKG_VERSION"),
            "experimental": true,
            "jobs": jobs,
            "active_leases": leases,
            "recovering": recovering,
        }))
    })
    .await
    {
        Ok(v) => Json(v).into_response(),
        Err(_) => rejected(),
    }
}
#[derive(Deserialize)]
struct Page {
    limit: Option<u32>,
    offset: Option<u32>,
}
async fn list(State(s): State<Api>, Query(page): Query<Page>) -> Response {
    if page.limit.is_some_and(|n| !(1..=1000).contains(&n)) {
        return reply(
            StatusCode::BAD_REQUEST,
            json!({"error":"invalid page size"}),
        );
    }
    match db(s,move |q|if page.limit.is_some()||page.offset.is_some(){q.list_page(page.limit.unwrap_or(100),page.offset.unwrap_or(0))}else{q.list()}).await{Ok(jobs)=>Json(jobs.into_iter().map(|j|json!({"id":j.id,"state":j.state,"destination":j.destination,"priority":j.priority,"expected_size":j.expected_size,"downloaded":j.downloaded,"updated_at":j.updated_at,"retry_at":retry_at(&j),"engine":j.engine,"total_bytes":j.total_bytes,"bytes_per_second":j.bytes_per_second,"eta_seconds":j.total_bytes.zip(j.bytes_per_second).filter(|(_,r)|*r>0.0).map(|(n,r)|n.saturating_sub(j.downloaded).max(0) as f64/r),"attempts":j.attempts,"error":j.error,"integrity":if j.sha256.is_some(){"expected_sha256"}else{"unverified_source"}})).collect::<Vec<_>>()).into_response(),Err(_)=>rejected()}
}
#[derive(Deserialize)]
struct AddRequest {
    #[serde(flatten)]
    job: NewJob,
    #[serde(default = "default_engine")]
    engine: String,
}
fn default_engine() -> String {
    "http".into()
}
async fn add(State(s): State<Api>, Json(mut request): Json<AddRequest>) -> Response {
    let engine = request.engine;
    let j = &mut request.job;
    let name = &j.destination;
    let valid = !name.is_empty()
        && name.len() < 200
        && !name.starts_with('.')
        && !name.ends_with(".part")
        && !name.ends_with(".lock")
        && !name.ends_with(".segments.json")
        && !name.contains(".bad-")
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'));
    let local = allowed_source(
        &j.url,
        std::env::var("FETCHD_NETWORK_MODE").as_deref() == Ok("trusted-agent"),
    );
    let trusted = std::env::var("FETCHD_NETWORK_MODE").as_deref() == Ok("trusted-agent");
    let browser = matches!(engine.as_str(), "webkit" | "chromium");
    let browser_url = reqwest::Url::parse(&j.url).is_ok_and(|u| {
        matches!(u.scheme(), "http" | "https")
            && u.host_str().is_some()
            && u.username().is_empty()
            && u.password().is_none()
    });
    let source_valid = if browser {
        trusted && browser_url && !j.url.chars().any(char::is_control)
    } else {
        engine == "http" && local
    };
    for (ok, reason) in [
        (
            valid,
            "destination must be a bare filename (letters, digits, ., -, _)",
        ),
        (source_valid, "unsupported engine or disallowed source URL"),
        (
            j.sha256
                .as_ref()
                .is_none_or(|v| v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit())),
            "sha256 must be 64 hex characters",
        ),
        (
            j.expected_size.is_none_or(|v| v >= 0),
            "expected_size must be non-negative",
        ),
        (
            trusted || (j.sha256.is_some() && j.expected_size.is_some()),
            "trusted-agent mode requires sha256 and expected_size",
        ),
    ] {
        if !ok {
            return invalid_job(reason);
        }
    }
    let dest = s.root.join(name);
    for p in [
        &dest,
        &s.root.join(format!("{name}.part")),
        &s.root.join(format!("{name}.lock")),
        &s.root.join(format!("{name}.segments.part")),
        &s.root.join(format!("{name}.segments.json")),
    ] {
        match std::fs::symlink_metadata(p) {
            Ok(m) if !m.is_file() => return rejected(),
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return rejected(),
            _ => {}
        }
    }
    j.destination = dest.to_string_lossy().into_owned();
    match db(s, move |q| q.add_engine(&request.job, &engine)).await {
        Ok(id) => reply(StatusCode::ACCEPTED, json!({"id":id})),
        Err(_) => rejected(),
    }
}
#[derive(Deserialize)]
struct Control {
    action: String,
    priority: Option<i64>,
}
async fn control(State(s): State<Api>, Path(id): Path<String>, Json(c): Json<Control>) -> Response {
    match db(s, move |q| q.control(&id, &c.action, c.priority)).await {
        Ok(true) => Json(json!({"ok":true})).into_response(),
        _ => rejected(),
    }
}

async fn metrics(State(s): State<Api>) -> Response {
    match tokio::task::spawn_blocking(move || {
        json!({
            "schema_version": 1,
            "version": env!("CARGO_PKG_VERSION"),
            "scope": "daemon_process",
            "system": crate::resources::resource_snapshot(&s.root),
            "process": crate::resources::process_snapshot(),
        })
    })
    .await
    {
        Ok(value) => reply(StatusCode::OK, value),
        Err(_) => reply(
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({"error":"metrics unavailable"}),
        ),
    }
}

async fn doctor(State(s): State<Api>) -> Response {
    match tokio::task::spawn_blocking(move || {
        let system = crate::resources::resource_snapshot(&s.root);
        let process = crate::resources::process_snapshot();
        let queue_ok = crate::queue::Queue::open_existing(&s.database)
            .and_then(|q| q.status_counts()).is_ok();
        let checks = vec![
            json!({"name":"queue_database","status":if queue_ok {"pass"} else {"fail"}}),
            json!({"name":"download_root","status":if s.root.is_dir() {"pass"} else {"fail"}}),
            json!({"name":"disk_space","status":match system.free_bytes {
                Some(n) if n > 0 => "pass", Some(_) => "fail", None => "unknown"}}),
            json!({"name":"memory_pressure","status":match system.memory_pressure {
                Some("normal") => "pass", Some("warning") => "warning",
                Some("critical") => "fail", _ => "unknown"}}),
            json!({"name":"system_telemetry","status":if system.unavailable.is_empty() {"pass"} else {"unknown"}}),
            json!({"name":"process_telemetry","status":if process.unavailable.is_empty() {"pass"} else {"unknown"}}),
        ];
        let overall = if checks.iter().any(|c| c["status"] == "fail") {
            "fail"
        } else if checks.iter().any(|c| c["status"] != "pass") {
            "degraded"
        } else { "pass" };
        json!({"schema_version":1,"version":env!("CARGO_PKG_VERSION"),
            "scope":"daemon_process","overall":overall,"checks":checks,
            "system":system,"process":process})
    }).await {
        Ok(value) => reply(StatusCode::OK,value),
        Err(_) => reply(StatusCode::INTERNAL_SERVER_ERROR,json!({"error":"diagnostics unavailable"})),
    }
}

#[derive(Clone)]
pub struct RuntimeConfig {
    pub path: Option<PathBuf>,
    pub reload: tokio::sync::watch::Sender<Option<(crate::daemon::DaemonConfig, String)>>,
    pub active: tokio::sync::watch::Receiver<String>,
}
async fn active_config(axum::Extension(runtime): axum::Extension<RuntimeConfig>) -> Response {
    let active = runtime.active.borrow().clone();
    let requested = runtime.reload.borrow().as_ref().map(|(_, r)| r.clone());
    reply(
        StatusCode::OK,
        json!({"schema_version":1,"active_revision":active,"requested_revision":requested,
            "pending":requested.as_ref().is_some_and(|r|r!=&active),
            "apply_mode":crate::native_config::APPLY_MODE,
            "apply_trigger":crate::native_config::APPLY_TRIGGER,
            "apply_scope":crate::native_config::APPLY_SCOPE,
            "restart_required":false}),
    )
}
async fn reload_config(axum::Extension(mut runtime): axum::Extension<RuntimeConfig>) -> Response {
    let Some(path) = runtime.path else {
        return rejected();
    };
    match tokio::task::spawn_blocking(move || crate::native_config::load_runtime(&path)).await {
        Ok(Ok(update)) => {
            let revision = update.1.clone();
            if runtime.reload.send(Some(update)).is_err() {
                return rejected();
            }
            // Confirm the scheduler actually adopted this revision before reporting success.
            let applied = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                runtime.active.wait_for(|active| active == &revision),
            )
            .await
            .is_ok_and(|r| r.is_ok());
            if !applied {
                return reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"schema_version":1,"requested_revision":revision,"accepted":false,
                        "active_revision":runtime.active.borrow().clone(),
                        "error":"reload not applied by scheduler"}),
                );
            }
            reply(
                StatusCode::ACCEPTED,
                json!({"schema_version":1,"requested_revision":revision,"active_revision":revision,
                    "accepted":true,"applied":true,
                    "apply_mode":crate::native_config::APPLY_MODE,
                    "apply_scope":crate::native_config::APPLY_SCOPE}),
            )
        }
        _ => reply(
            StatusCode::BAD_REQUEST,
            json!({"error":"invalid or unsafe configuration"}),
        ),
    }
}
pub fn router_runtime(s: Api, runtime: RuntimeConfig) -> Router {
    router_inner(s, Some(runtime))
}
pub fn router(s: Api) -> Router {
    router_inner(s, None)
}
fn router_inner(s: Api, runtime: Option<RuntimeConfig>) -> Router {
    let mut routes = Router::new();
    if let Some(runtime) = runtime {
        routes = routes
            .route("/api/v1/config/active", get(active_config))
            .route("/api/v1/config/reload", axum::routing::post(reload_config))
            .layer(axum::Extension(runtime));
    }
    routes
        .route("/api/v1/health", get(health))
        .route("/api/v1/status", get(status))
        .route("/api/v1/metrics", get(metrics))
        .route("/api/v1/doctor", get(doctor))
        .route("/api/v1/jobs", get(list).post(add))
        .route("/api/v1/jobs/{id}", get(show))
        .route("/api/v1/jobs/{id}/control", axum::routing::post(control))
        .layer(DefaultBodyLimit::max(16384))
        .layer(middleware::from_fn_with_state(s.clone(), auth))
        .with_state(s)
}

/// Source policy gate for user-supplied URLs.
///
/// Two modes, selected by `FETCHD_NETWORK_MODE`:
/// - default (non-trusted): only `http://127.0.0.1:<explicit port>` fixtures.
/// - `trusted-agent`: public http(s) hosts; loopback/private/link-local/CGNAT
///   and metadata ranges are denied unless explicitly listed in
///   `FETCHD_ALLOWED_SOURCE_HOSTS` (re-checked post-DNS by
///   credentials::apply_source_policy).
///
/// Syntactic check here; the network layer re-validates resolved addresses.
pub fn allowed_source(raw: &str, trusted_agent: bool) -> bool {
    let Ok(u) = crate::source::Source::Http(raw.into()).resolve() else {
        return false;
    };
    let Some(host) = u.host_str() else {
        return false;
    };
    if trusted_agent {
        // Trusted-agent allows remote/public http(s) sources, but blocks private/loopback/metadata
        // targets by default. Explicit allowlist is required for internal endpoints.
        return crate::credentials::source_host_allowed(host, true);
    }
    // Non-trusted mode: local loopback fixtures only, explicit port, no private-source allowlist bypass.
    u.scheme() == "http" && host == "127.0.0.1" && u.port().is_some()
}

#[cfg(test)]
mod native_metrics_tests {
    use super::*;

    #[test]
    fn anonymous_flag_parses_explicitly() {
        assert!(anonymous_enabled("1"));
        assert!(!anonymous_enabled(""));
        assert!(!anonymous_enabled("0"));
        assert!(!anonymous_enabled("true"));
    }

    #[test]
    fn credentials_accept_bearer_and_basic() {
        use axum::http::HeaderMap;
        use base64::Engine as _;
        let token = "lampa-compat-token";
        let hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let mut h = HeaderMap::new();
        h.insert(
            "authorization",
            "Bearer lampa-compat-token".parse().unwrap(),
        );
        assert!(bearer_valid(&h, &hash), "bearer still accepted");
        // TorrServer/Lampa send Basic auth with an arbitrary login and the
        // server password (fetchd token) in the password slot.
        let basic = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("ts:lampa-compat-token")
        );
        let mut hb = HeaderMap::new();
        hb.insert("authorization", basic.parse().unwrap());
        assert!(bearer_valid(&hb, &hash), "basic auth accepted");
        let bad = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("ts:wrong")
        );
        let mut hbad = HeaderMap::new();
        hbad.insert("authorization", bad.parse().unwrap());
        assert!(!bearer_valid(&hbad, &hash), "wrong basic password rejected");
        let mut hjunk = HeaderMap::new();
        hjunk.insert("authorization", "Basic @@@not-base64@@@".parse().unwrap());
        assert!(!bearer_valid(&hjunk, &hash), "malformed basic rejected");
    }

    #[tokio::test]
    async fn metrics_authorization_and_schema() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let token = "isolated-metrics-test-token";
        let state = Api {
            database: dir.path().join("unused.db"),
            root: dir.path().to_path_buf(),
            token_hash: Sha256::digest(token.as_bytes()).into(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move { axum::serve(listener, router(state)).await });
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        let url = format!("http://{address}/api/v1/metrics");
        let missing = client.get(&url).send().await?;
        assert!(matches!(missing.status().as_u16(), 401 | 403));
        let wrong = client.get(&url).bearer_auth("wrong").send().await?;
        assert!(matches!(wrong.status().as_u16(), 401 | 403));
        let response = client.get(&url).bearer_auth(token).send().await?;
        assert_eq!(response.status().as_u16(), 200);
        let value: Value = response.json().await?;
        assert_eq!(value["schema_version"], 1);
        assert_eq!(value["scope"], "daemon_process");
        assert_eq!(value["process"]["pid"], std::process::id());
        assert!(value["system"]["free_bytes"].is_number());
        assert!(value["process"]["peak_rss_bytes"].is_number());
        assert!(value.get("token_hash").is_none());
        assert!(value.get("root").is_none());
        assert!(value.get("database").is_none());
        assert!(!value.to_string().contains(token));
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
        server.abort();
        Ok(())
    }
}
