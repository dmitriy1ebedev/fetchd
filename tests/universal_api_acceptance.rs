use fetchd_core::api::allowed_source;
use fetchd_core::credentials::redirect_allowed;
use reqwest::Url;
use std::sync::{Mutex, OnceLock};

fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

#[test]
fn explicit_network_policy() {
    let _g = env_lock().lock().unwrap();
    unsafe {
        std::env::remove_var("FETCHD_NETWORK_MODE");
        std::env::remove_var("FETCHD_ALLOWED_SOURCE_HOSTS");
    }
    for url in [
        "https://example.org/archive.zip",
        "https://storage.example.org/model?signature=abc",
    ] {
        assert!(allowed_source(url, true), "public trusted-agent: {url}");
        assert!(!allowed_source(url, false), "public non-trusted: {url}");
    }
    for url in [
        "http://127.0.0.1:8080/file",
        "http://localhost:8080/file",
        "http://169.254.169.254/latest/meta-data/",
        "http://192.168.1.10/file",
        "http://10.0.0.5/file",
        "http://[::1]:8080/file",
    ] {
        assert!(
            !allowed_source(url, true),
            "private/loopback blocked by default: {url}"
        );
    }
    assert!(
        allowed_source("http://127.0.0.1:8080/file", false),
        "local fixture mode"
    );
    unsafe {
        std::env::set_var("FETCHD_ALLOWED_SOURCE_HOSTS", "127.0.0.1,localhost");
    }
    assert!(allowed_source("http://127.0.0.1:8080/file", true));
    assert!(allowed_source("http://localhost:8080/file", true));
    unsafe {
        std::env::remove_var("FETCHD_ALLOWED_SOURCE_HOSTS");
    }

    for url in [
        "file:///etc/passwd",
        "ftp://example.org/file",
        "https://user:pass@example.org/file",
        "https://example.org/file#fragment",
    ] {
        assert!(!allowed_source(url, true), "bad scheme/shape: {url}");
    }
}

#[test]
fn redirect_policy_blocks_ssrf_and_cross_host_downgrade() {
    let _g = env_lock().lock().unwrap();
    unsafe {
        std::env::remove_var("FETCHD_ALLOWED_SOURCE_HOSTS");
    }
    let public = Url::parse("https://example.org/file").unwrap();
    let to_loopback = Url::parse("http://127.0.0.1:8080/file").unwrap();
    let to_meta = Url::parse("http://169.254.169.254/latest/meta-data/").unwrap();
    let to_private = Url::parse("http://192.168.1.10/file").unwrap();
    assert!(!redirect_allowed(
        std::slice::from_ref(&public),
        &to_loopback
    ));
    assert!(!redirect_allowed(std::slice::from_ref(&public), &to_meta));
    assert!(!redirect_allowed(
        std::slice::from_ref(&public),
        &to_private
    ));
    assert!(!redirect_allowed(
        std::slice::from_ref(&public),
        &Url::parse("http://example.org/file").unwrap()
    ));
    let allowed_next = Url::parse("https://cdn.example.org/file").unwrap();
    // Public host still allowed by policy layer (DNS resolver enforces resolved IP).
    assert!(redirect_allowed(&[public], &allowed_next));

    let local = Url::parse("http://127.0.0.1:8080/a").unwrap();
    let local_next = Url::parse("http://127.0.0.1:8080/b").unwrap();
    assert!(redirect_allowed(std::slice::from_ref(&local), &local_next));
    assert!(!redirect_allowed(
        &[local],
        &Url::parse("http://127.0.0.2:8080/b").unwrap()
    ));
}
