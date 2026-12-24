use fetchd_core::resources::{Governor, ResourceConfig, Sample, sample};
fn config() -> ResourceConfig {
    ResourceConfig {
        adaptive: true,
        min_free_bytes: 100,
        max_load_per_cpu: 0.8,
        growth_ticks: 2,
        memory_guard: true,
    }
}
fn s(free_bytes: u64, load_per_cpu: f64) -> Option<Sample> {
    Some(Sample {
        free_bytes,
        load_per_cpu,
    })
}
#[test]
fn pressure_and_recovery() {
    let c = config();
    let mut g = Governor::new(8);
    assert_eq!(g.update(&c, 8, s(1000, 1.0)), 4);
    assert_eq!(g.update(&c, 8, s(1000, 1.0)), 2);
    assert_eq!(g.update(&c, 8, s(1000, 0.2)), 2);
    assert_eq!(g.update(&c, 8, s(1000, 0.2)), 3);
    assert_eq!(g.update(&c, 8, s(99, 0.2)), 0);
    assert_eq!(g.update(&c, 8, s(1000, 0.2)), 0);
    assert_eq!(g.update(&c, 8, s(1000, 0.2)), 1);
}
#[test]
fn missing_sample_blocks() {
    let mut g = Governor::new(4);
    assert_eq!(g.update(&config(), 4, None), 0);
}
#[test]
fn default_compatibility() {
    let mut g = Governor::new(4);
    assert_eq!(g.update(&ResourceConfig::default(), 4, None), 4);
}
#[test]
fn native_sample() {
    let d = tempfile::tempdir().unwrap();
    let s = sample(d.path()).unwrap();
    assert!(s.free_bytes > 0 && s.load_per_cpu >= 0.0);
}

#[test]
fn memory_limits() {
    use fetchd_core::resources::MemoryPressure::*;
    let c = config();
    let mut g = Governor::new(8);
    assert_eq!(g.memory_limit(&c, 8, Some(Warning)), 4);
    assert_eq!(g.memory_limit(&c, 8, Some(Critical)), 0);
    assert_eq!(g.memory_limit(&c, 8, None), 0);
    assert_eq!(g.update(&c, 8, s(1000, 0.2)), 0);
    assert_eq!(g.update(&c, 8, s(1000, 0.2)), 1);
}
#[cfg(target_os = "macos")]
#[test]
fn native_memory_pressure() {
    assert!(fetchd_core::resources::memory_pressure().is_ok());
}
