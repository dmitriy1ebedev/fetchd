use fetchd_core::api::allowed_source;
#[test]
fn explicit_network_policy() {
    for url in [
        "https://example.org/archive.zip",
        "http://192.168.1.10/file",
        "https://storage.example.org/model?signature=abc",
    ] {
        assert!(allowed_source(url, true));
        assert!(!allowed_source(url, false));
    }
    for url in [
        "file:///etc/passwd",
        "ftp://example.org/file",
        "https://user:pass@example.org/file",
        "https://example.org/file#fragment",
    ] {
        assert!(!allowed_source(url, true));
    }
    assert!(allowed_source("http://127.0.0.1:8080/file", false));
}
