use fetchd_core::segment_map::SegmentMap;
#[test]
fn roundtrip_and_remaining() {
    let mut m = SegmentMap::new("https://example.com/model".into(), "a".repeat(64), 10, 3).unwrap();
    m.completed[1] = true;
    let m: SegmentMap = serde_json::from_slice(&serde_json::to_vec(&m).unwrap()).unwrap();
    assert_eq!(m.remaining().unwrap(), vec![(0, 0, 3), (2, 8, 9)]);
    assert!(m.matches("https://example.com/model", &"A".repeat(64), 10, 3));
    assert!(!m.matches("https://example.com/model", &"a".repeat(64), 11, 3));
}
#[test]
fn invalid_map_rejected() {
    let mut m = SegmentMap::new("https://example.com/model".into(), "a".repeat(64), 10, 3).unwrap();
    m.completed.pop();
    assert!(m.validate().is_err());
}
