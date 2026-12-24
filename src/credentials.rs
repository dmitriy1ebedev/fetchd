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
    if first.host_str() == Some("127.0.0.1") {
        return next.host_str() == Some("127.0.0.1");
    }
    if previous.last().is_some_and(|p| p.scheme() == "https") && next.scheme() != "https" {
        return false;
    }
    if credential_env(first).is_some() {
        if next.scheme() != "https" || next.port_or_known_default() != Some(443) {
            return false;
        }
        let host = next.host_str().unwrap_or("");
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
