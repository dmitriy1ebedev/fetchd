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
