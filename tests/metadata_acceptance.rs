use fetchd_core::metadata::parse;
use serde_json::json;
#[test]
fn hf_pins_commit_and_skips_unverified() {
    let v = json!({"sha":"a".repeat(40),"siblings":[{"rfilename":"weights/model.bin","size":3,"lfs":{"sha256":"b".repeat(64)}},{"rfilename":"README.md","size":4}]});
    let m = parse("hf", "owner/model", "main", &v).unwrap();
    assert_eq!(m.files.len(), 1);
    assert_eq!(m.files[0].destination, "weights__model.bin");
    assert!(
        m.files[0]
            .source
            .resolve()
            .unwrap()
            .as_str()
            .contains(&"a".repeat(40))
    );
}
#[test]
fn github_digest_required() {
    let v = json!({"assets":[{"name":"app.zip","size":42,"digest":format!("sha256:{}","c".repeat(64))},{"name":"other","size":1}]});
    assert_eq!(
        parse("github", "owner/repo", "v1", &v).unwrap().files.len(),
        1
    );
}
#[test]
fn missing_digest_rejected() {
    assert!(
        parse(
            "github",
            "owner/repo",
            "v1",
            &json!({"assets":[{"name":"app","size":1}]})
        )
        .is_err()
    );
}
#[test]
fn collision_rejected() {
    let v = json!({"sha":"a".repeat(40),"siblings":[{"rfilename":"a/b","size":1,"lfs":{"sha256":"b".repeat(64)}},{"rfilename":"a__b","size":1,"lfs":{"sha256":"b".repeat(64)}}]});
    assert!(parse("hf", "owner/model", "main", &v).is_err());
}
