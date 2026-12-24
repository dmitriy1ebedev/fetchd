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

#[test]
fn checkpoint_identity_independent_of_current_parallelism() {
    let m = fetchd_core::segment_map::SegmentMap::new(
        "https://example.com/model".into(),
        "a".repeat(64),
        100 * 1024 * 1024,
        4,
    )
    .unwrap();
    assert!(m.matches(
        "https://example.com/model",
        &"a".repeat(64),
        100 * 1024 * 1024,
        16
    ));
    assert!(!m.matches(
        "https://example.com/model",
        &"a".repeat(64),
        100 * 1024 * 1024,
        0
    ));
    assert_eq!(
        m.layout().unwrap(),
        fetchd_core::segments::checkpoint_ranges(m.size, 4).unwrap()
    );
}

#[test]
fn persisted_block_size_controls_layout() {
    for mib in [16u64, 32, 64, 128] {
        let mut m = SegmentMap::new(
            "https://example.com/model".into(),
            "a".repeat(64),
            1024 * 1024 * 1024,
            4,
        )
        .unwrap();
        m.block_bytes = Some(mib * 1024 * 1024);
        let layout = m.layout().unwrap();
        m.completed = vec![false; layout.len()];
        m.digests = vec![None; layout.len()];
        let decoded: SegmentMap = serde_json::from_slice(&serde_json::to_vec(&m).unwrap()).unwrap();
        decoded.validate().unwrap();
        assert_eq!(decoded.layout().unwrap(), layout);
        assert_eq!(layout.len(), (1024 / mib) as usize);
    }
}

#[test]
fn default_large_file_policy() {
    if std::env::var_os("FETCHD_CHECKPOINT_MIB").is_some() {
        return;
    }
    let m = SegmentMap::new(
        "https://example.com/model".into(),
        "a".repeat(64),
        5 * 1024 * 1024 * 1024,
        4,
    )
    .unwrap();
    assert_eq!(m.block_bytes, Some(64 * 1024 * 1024));
    let small = SegmentMap::new(
        "https://example.com/model".into(),
        "a".repeat(64),
        64 * 1024 * 1024,
        2,
    )
    .unwrap();
    assert_eq!(small.block_bytes, Some(16 * 1024 * 1024));
}
