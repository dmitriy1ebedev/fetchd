use fetchd_core::source::Source;
#[test]
fn hf_nested_file() {
    let u = Source::HuggingFace {
        repo: "Qwen/model".into(),
        revision: "main".into(),
        file: "weights/model-0001.safetensors".into(),
    }
    .resolve()
    .unwrap();
    assert_eq!(
        u.as_str(),
        "https://huggingface.co/Qwen/model/resolve/main/weights/model-0001.safetensors"
    );
}
#[test]
fn github_release() {
    let u = Source::GitHub {
        repo: "owner/project".into(),
        tag: "v1.2.3".into(),
        asset: "mac-arm64.tar.gz".into(),
    }
    .resolve()
    .unwrap();
    assert_eq!(
        u.as_str(),
        "https://github.com/owner/project/releases/download/v1.2.3/mac-arm64.tar.gz"
    );
}
#[test]
fn rejects_path_injection() {
    for file in [
        "../secret",
        "/file",
        "a//b",
        "a?token=x",
        "%2e%2e/file",
        "a\\b",
        "a#b",
    ] {
        assert!(
            Source::HuggingFace {
                repo: "owner/model".into(),
                revision: "main".into(),
                file: file.into()
            }
            .resolve()
            .is_err()
        );
    }
    for repo in ["owner", "owner/a/b", "../a", "https://evil.test"] {
        assert!(
            Source::GitHub {
                repo: repo.into(),
                tag: "v1".into(),
                asset: "file".into()
            }
            .resolve()
            .is_err()
        );
    }
}
#[test]
fn http_validation() {
    for u in [
        "file:///etc/passwd",
        "https://user:pass@example.com/file",
        "https://example.com/a#b",
    ] {
        assert!(Source::Http(u.into()).resolve().is_err());
    }
    assert!(
        Source::Http("https://example.com/a?download=1".into())
            .resolve()
            .is_ok()
    );
}
