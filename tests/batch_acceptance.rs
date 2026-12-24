use fetchd_core::batch::Manifest;
fn manifest(names: &[&str]) -> Manifest {
    serde_json::from_value(serde_json::json!({"files":names.iter().map(|n|serde_json::json!({"source":{"type":"http","value":"https://example.com/file"},"destination":n,"sha256":"a".repeat(64),"size":42})).collect::<Vec<_>>()})).unwrap()
}
#[test]
fn valid_batch() {
    assert_eq!(manifest(&["a", "b"]).validate().unwrap(), 84);
}
#[test]
fn duplicate_case() {
    assert!(manifest(&["Model", "model"]).validate().is_err());
}
#[test]
fn unsafe_names() {
    for n in ["../x", "a.part", "a.lock", ".hidden", "a/b"] {
        assert!(manifest(&[n]).validate().is_err());
    }
}
#[test]
fn empty_batch() {
    assert!(manifest(&[]).validate().is_err());
}
