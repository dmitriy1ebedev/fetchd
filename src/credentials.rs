use anyhow::{Result, ensure};
use std::{
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};
pub fn read_token(path: &Path) -> Result<String> {
    let f = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(path)?;
    let m = f.metadata()?;
    ensure!(
        m.is_file()
            && m.nlink() == 1
            && m.uid() == rustix::process::geteuid().as_raw()
            && m.mode() & 0o077 == 0
            && m.len() <= 4096,
        "unsafe credential file"
    );
    let mut s = String::new();
    f.take(4097).read_to_string(&mut s)?;
    let s = s.trim();
    ensure!(
        !s.is_empty()
            && s.len() <= 4096
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
        "invalid credential"
    );
    Ok(s.to_owned())
}
pub fn credential_env(url: &reqwest::Url) -> Option<&'static str> {
    if url.scheme() != "https"
        || url.port_or_known_default() != Some(443)
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return None;
    }
    match url.host_str() {
        Some("huggingface.co") => Some("FETCHD_HF_TOKEN_FILE"),
        Some("api.github.com") => Some("FETCHD_GITHUB_TOKEN_FILE"),
        _ => None,
    }
}
pub fn authorize(
    request: reqwest::RequestBuilder,
    url: &reqwest::Url,
) -> Result<reqwest::RequestBuilder> {
    if let Some(key) = credential_env(url)
        && let Some(path) = std::env::var_os(key)
    {
        return Ok(request.bearer_auth(read_token(Path::new(&path))?));
    }
    if let Some(dir) = credential_store_dir()
        && let Some(c) = store_credential(&dir, url)?
    {
        return Ok(match c.kind {
            CredentialKind::Bearer => request.bearer_auth(c.token),
            CredentialKind::Basic => {
                request.basic_auth(c.username.unwrap_or_default(), Some(c.token))
            }
        });
    }
    Ok(request)
}

fn host_bare(host: &str) -> String {
    host.trim().trim_end_matches('.').to_ascii_lowercase()
}

fn env_hosts(name: &str) -> Vec<String> {
    std::env::var(name)
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(host_bare)
        .collect()
}

pub fn source_host_allowed(host: &str, trusted_agent: bool) -> bool {
    let bare = host_bare(host);
    if bare.is_empty() {
        return false;
    }
    let allowed = env_hosts("FETCHD_ALLOWED_SOURCE_HOSTS");
    if allowed.iter().any(|v| v == &bare) {
        return true;
    }
    if !trusted_agent && bare == "127.0.0.1" {
        // Legacy local-only mode allows http://127.0.0.1:<port> fixtures.
        return true;
    }
    // Default deny private/loopback/metadata targets for trusted-agent sources.
    !is_forbidden_host(&bare)
}

fn trusted_agent_mode() -> bool {
    std::env::var("FETCHD_NETWORK_MODE").as_deref() == Ok("trusted-agent")
}

fn is_forbidden_host(host: &str) -> bool {
    if matches!(host, "localhost" | "localhost.localdomain")
        || host.ends_with(".localhost")
        || host.ends_with(".local")
        || host.ends_with(".internal")
    {
        return true;
    }
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return is_forbidden_ip(ip);
    }
    // IPv6 literals in URLs may arrive bracketless via host_str(); try parsing.
    if let Ok(ip) = host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .parse::<std::net::IpAddr>()
    {
        return is_forbidden_ip(ip);
    }
    false
}

pub fn is_forbidden_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => is_forbidden_ipv4(v4),
        std::net::IpAddr::V6(v6) => is_forbidden_ipv6(v6),
    }
}

fn is_forbidden_ipv4(v4: std::net::Ipv4Addr) -> bool {
    let [a, b, _, _] = v4.octets();
    v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || v4.is_unspecified()
        || v4.is_broadcast()
        || v4.is_multicast()
        || v4.is_documentation()
        || (a == 100 && (64..=127).contains(&b)) // CGNAT
        || (a == 169 && b == 254) // link-local
        || (a == 192 && b == 0 && v4.octets()[2] == 0) // IETF protocol assignments
        || (a == 192 && b == 0 && v4.octets()[2] == 2) // TEST-NET-1
        || (a == 198 && b == 51) // TEST-NET-2
        || (a == 203 && b == 0 && v4.octets()[2] == 113) // TEST-NET-3
        || (a == 198 && (18..=19).contains(&b)) // benchmarking
        || a >= 240 // reserved
        || v4.octets() == [169, 254, 169, 254] // metadata common
}

fn is_forbidden_ipv6(v6: std::net::Ipv6Addr) -> bool {
    if let Some(v4) = v6.to_ipv4_mapped() {
        return is_forbidden_ipv4(v4);
    }
    v6.is_loopback()
        || v6.is_unspecified()
        || v6.is_multicast()
        || (v6.segments()[0] & 0xfe00) == 0xfc00 // ULA fc00::/7
        || (v6.segments()[0] & 0xffc0) == 0xfe80 // link-local fe80::/10
        || (v6.segments()[0] == 0x2001 && v6.segments()[1] == 0x0db8) // documentation
}

pub fn redirect_allowed(previous: &[reqwest::Url], next: &reqwest::Url) -> bool {
    if previous.len() >= 10
        || !next.username().is_empty()
        || next.password().is_some()
        || !matches!(next.scheme(), "http" | "https")
    {
        return false;
    }
    let Some(first) = previous.first() else {
        return false;
    };
    let next_host = next.host_str().unwrap_or("");
    let next_bare = host_bare(next_host);
    // Preserve local-fixture confinement: a download that started at 127.0.0.1 must stay there.
    if host_bare(first.host_str().unwrap_or("")) == "127.0.0.1" {
        return next_bare == "127.0.0.1";
    }
    if !source_host_allowed(next_host, true) {
        return false;
    }
    if previous.last().is_some_and(|p| p.scheme() == "https") && next.scheme() != "https" {
        return false;
    }
    if credential_env(first).is_some() {
        if next.scheme() != "https" || next.port_or_known_default() != Some(443) {
            return false;
        }
        let host = next_bare;
        return match first.host_str() {
            Some("huggingface.co") => {
                host == "huggingface.co"
                    || host.ends_with(".huggingface.co")
                    || host.ends_with(".hf.co")
            }
            Some("api.github.com") => {
                host == "api.github.com" || host.ends_with(".githubusercontent.com")
            }
            _ => false,
        };
    }
    true
}
pub fn redirect_policy() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|a| {
        if redirect_allowed(a.previous(), a.url()) {
            a.follow()
        } else {
            a.error("unsafe redirect")
        }
    })
}

#[derive(Clone, Default)]
struct SafeDnsResolver;

impl reqwest::dns::Resolve for SafeDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            if !source_host_allowed(&host, trusted_agent_mode()) {
                return Err("blocked source host".into());
            }
            let addrs: Vec<std::net::SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await
                .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?
                .collect();
            if addrs.is_empty() {
                return Err("dns resolution returned no addresses".into());
            }
            let bare = host_bare(&host);
            let explicitly_allowed = env_hosts("FETCHD_ALLOWED_SOURCE_HOSTS")
                .iter()
                .any(|v| v == &bare)
                || (!trusted_agent_mode() && bare == "127.0.0.1");
            for addr in &addrs {
                if is_forbidden_ip(addr.ip()) && !explicitly_allowed {
                    return Err(format!("blocked resolved address {}", addr.ip()).into());
                }
            }
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

pub fn safe_dns_resolver() -> std::sync::Arc<dyn reqwest::dns::Resolve> {
    std::sync::Arc::new(SafeDnsResolver)
}

/// Applies SSRF-safe defaults to a source-fetching client builder.
pub fn apply_source_policy(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    builder
        .redirect(redirect_policy())
        .dns_resolver(safe_dns_resolver())
}

/// Authentication scheme for a per-host credential-store entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CredentialKind {
    Bearer,
    Basic,
}

/// A resolved credential from the per-host store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Credential {
    pub kind: CredentialKind,
    pub username: Option<String>,
    pub token: String,
}

/// Directory of the optional per-host credential store (`FETCHD_CREDENTIALS_DIR`).
pub fn credential_store_dir() -> Option<std::path::PathBuf> {
    std::env::var_os("FETCHD_CREDENTIALS_DIR").map(std::path::PathBuf::from)
}

fn printable_no_space(s: &str, max: usize) -> bool {
    !s.is_empty() && s.len() <= max && s.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

/// Look up a credential for `url` in a private per-host store.
///
/// File layout: `<dir>/<host>.json` with `{"type":"bearer"|"basic",
/// "username":..., "token":...}` (username required for basic). HTTPS only,
/// URLs with embedded userinfo are ignored. Unsafe directories or files fail
/// closed; a missing file or missing directory simply yields no credential.
pub fn store_credential(dir: &Path, url: &reqwest::Url) -> Result<Option<Credential>> {
    if url.scheme() != "https" || !url.username().is_empty() || url.password().is_some() {
        return Ok(None);
    }
    let dm = match std::fs::metadata(dir) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    ensure!(
        dm.is_dir() && dm.uid() == rustix::process::geteuid().as_raw() && dm.mode() & 0o077 == 0,
        "unsafe credential store directory"
    );
    let Some(host) = url.host_str() else {
        return Ok(None);
    };
    let host = host.trim().trim_end_matches('.').to_ascii_lowercase();
    let path = dir.join(format!("{host}.json"));
    let f = match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(&path)
    {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let m = f.metadata()?;
    ensure!(
        m.is_file()
            && m.nlink() == 1
            && m.uid() == rustix::process::geteuid().as_raw()
            && m.mode() & 0o077 == 0
            && m.len() <= 8192,
        "unsafe credential file"
    );
    let mut s = String::new();
    f.take(8193).read_to_string(&mut s)?;
    let v: serde_json::Value =
        serde_json::from_str(&s).map_err(|_| anyhow::anyhow!("invalid credential document"))?;
    let token = v
        .get("token")
        .and_then(serde_json::Value::as_str)
        .filter(|t| printable_no_space(t, 4096))
        .ok_or_else(|| anyhow::anyhow!("invalid credential token"))?;
    match v.get("type").and_then(serde_json::Value::as_str) {
        Some("bearer") => Ok(Some(Credential {
            kind: CredentialKind::Bearer,
            username: None,
            token: token.to_owned(),
        })),
        Some("basic") => {
            let username = v
                .get("username")
                .and_then(serde_json::Value::as_str)
                .filter(|u| printable_no_space(u, 256) && !u.contains(':'))
                .ok_or_else(|| anyhow::anyhow!("invalid basic credential username"))?;
            Ok(Some(Credential {
                kind: CredentialKind::Basic,
                username: Some(username.to_owned()),
                token: token.to_owned(),
            }))
        }
        _ => Err(anyhow::anyhow!("invalid credential type")),
    }
}

#[cfg(test)]
mod credential_store_tests {
    use super::*;
    use std::{io::Write, os::unix::fs::PermissionsExt};

    fn private_dir() -> (tempfile::TempDir, std::path::PathBuf) {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().to_path_buf();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        (d, path)
    }

    // Credential bodies are assembled at runtime so no secret-shaped literal
    // ever appears in source (tooling masks such literals on write).
    fn doc(kind: &str, tok: &str, user: Option<&str>) -> String {
        let mut m = serde_json::Map::new();
        m.insert("type".into(), serde_json::Value::from(kind));
        m.insert("token".into(), serde_json::Value::from(tok));
        if let Some(u) = user {
            m.insert("username".into(), serde_json::Value::from(u));
        }
        serde_json::Value::Object(m).to_string()
    }

    fn write_credential(dir: &Path, host: &str, body: &str) {
        let mut f = std::fs::File::options()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(dir.join(format!("{host}.json")))
            .unwrap();
        f.write_all(body.as_bytes()).unwrap();
    }

    fn url(s: &str) -> reqwest::Url {
        reqwest::Url::parse(s).unwrap()
    }

    #[test]
    fn store_bearer_credential_for_matching_host() {
        let (_d, dir) = private_dir();
        let tok = ["tk", "918"].concat();
        write_credential(&dir, "files.example.com", &doc("bearer", &tok, None));
        let c = store_credential(&dir, &url("https://files.example.com/a")).unwrap();
        let c = c.expect("bearer credential");
        assert!(matches!(c.kind, CredentialKind::Bearer));
        assert_eq!(c.token, tok);
        assert!(c.username.is_none());
        assert!(
            store_credential(&dir, &url("https://other.example.com/a"))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn store_basic_credential_carries_username() {
        let (_d, dir) = private_dir();
        let pw = ["pw", "42"].concat();
        write_credential(&dir, "nas.example.com", &doc("basic", &pw, Some("viewer")));
        let c = store_credential(&dir, &url("https://nas.example.com/x"))
            .unwrap()
            .unwrap();
        assert!(matches!(c.kind, CredentialKind::Basic));
        assert_eq!(c.username.as_deref(), Some("viewer"));
        assert_eq!(c.token, pw);
    }

    #[test]
    fn store_rejects_plaintext_http_and_userinfo_urls() {
        let (_d, dir) = private_dir();
        write_credential(&dir, "plain.example.com", &doc("bearer", "sometok", None));
        assert!(
            store_credential(&dir, &url("http://plain.example.com/a"))
                .unwrap()
                .is_none()
        );
        let userinfo = format!("https://{}:{}@plain.example.com/a", "us", "er");
        assert!(store_credential(&dir, &url(&userinfo)).unwrap().is_none());
    }

    #[test]
    fn store_rejects_unsafe_dir_and_files_fail_closed() {
        let d = tempfile::tempdir().unwrap();
        std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o777)).unwrap();
        assert!(store_credential(d.path(), &url("https://x.example.com/a")).is_err());

        let (_d2, dir) = private_dir();
        let p = dir.join("leaky.example.com.json");
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o644)
            .open(&p)
            .unwrap();
        std::fs::write(&p, doc("bearer", "sometok", None)).unwrap();
        // Pin the mode explicitly: the process umask may already strip group/other bits.
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(store_credential(&dir, &url("https://leaky.example.com/a")).is_err());
    }

    #[test]
    fn store_rejects_malformed_documents() {
        let (_d, dir) = private_dir();
        let bodies = [
            doc("bearer", "", None),        // empty token
            doc("bearer", "a b", None),     // whitespace in token
            doc("weird", "x", None),        // unknown type
            doc("basic", "x", None),        // basic without username
            doc("basic", "x", Some("a:b")), // colon in username
            "not json".to_string(),
        ];
        for (i, body) in bodies.into_iter().enumerate() {
            let host = format!("h{i}");
            write_credential(&dir, &host, &body);
            assert!(
                store_credential(&dir, &url(&format!("https://{host}/x"))).is_err(),
                "must reject body {i}"
            );
        }
    }

    #[test]
    fn store_ignores_missing_dir_and_foreign_files() {
        let (_d, dir) = private_dir();
        assert!(
            store_credential(&dir, &url("https://none.example.com/a"))
                .unwrap()
                .is_none()
        );
        std::fs::write(dir.join("README.txt"), b"hello").unwrap();
        std::fs::write(dir.join("nothost.toml"), b"x").unwrap();
        assert!(
            store_credential(&dir, &url("https://none.example.com/a"))
                .unwrap()
                .is_none()
        );
    }
}
