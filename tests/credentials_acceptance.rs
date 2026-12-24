use fetchd_core::credentials::{credential_env, read_token};
use std::os::unix::fs::PermissionsExt;
#[test]
fn scoped_hosts() {
    for (url, expected) in [
        ("https://huggingface.co/api", Some("FETCHD_HF_TOKEN_FILE")),
        (
            "https://api.github.com/repos",
            Some("FETCHD_GITHUB_TOKEN_FILE"),
        ),
        ("https://huggingface.co.evil.example", None),
        ("http://huggingface.co", None),
        ("https://huggingface.co:8443", None),
        ("https://github.com", None),
    ] {
        assert_eq!(credential_env(&reqwest::Url::parse(url).unwrap()), expected);
    }
}
#[test]
fn private_file_only() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("token");
    std::fs::write(&p, "hf_example_token\n").unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(read_token(&p).unwrap(), "hf_example_token");
    let link = d.path().join("link");
    std::os::unix::fs::symlink(&p, &link).unwrap();
    assert!(read_token(&link).is_err());
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(read_token(&p).is_err());
}

#[test]
fn provider_redirect_boundaries() {
    use fetchd_core::credentials::redirect_allowed;
    let hf = reqwest::Url::parse("https://huggingface.co/model").unwrap();
    for (target, allowed) in [
        ("https://cdn-lfs.huggingface.co/model", true),
        ("https://cas-bridge.xethub.hf.co/file", true),
        ("https://huggingface.co.evil.example", false),
        ("http://huggingface.co/file", false),
        ("https://127.0.0.1/file", false),
    ] {
        assert_eq!(
            redirect_allowed(
                std::slice::from_ref(&hf),
                &reqwest::Url::parse(target).unwrap()
            ),
            allowed
        );
    }
}
