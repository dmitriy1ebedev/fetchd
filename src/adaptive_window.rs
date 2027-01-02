use std::time::Duration;

const MIB: u64 = 1024 * 1024;

#[derive(Debug, Clone, Copy)]
pub struct WindowPolicy {
    pub min_bytes: u64,
    pub max_bytes: u64,
    pub initial_bytes: u64,
    pub horizon_secs: u64,
    pub interval: Duration,
}

impl Default for WindowPolicy {
    fn default() -> Self {
        Self {
            min_bytes: 4 * MIB,
            max_bytes: 128 * MIB,
            initial_bytes: 32 * MIB,
            horizon_secs: 20,
            interval: Duration::from_secs(2),
        }
    }
}

impl WindowPolicy {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(self.min_bytes >= MIB, "minimum below 1 MiB");
        anyhow::ensure!(self.max_bytes <= 128 * MIB, "maximum above 128 MiB");
        anyhow::ensure!(
            self.min_bytes <= self.initial_bytes && self.initial_bytes <= self.max_bytes,
            "invalid window ordering"
        );
        anyhow::ensure!((1..=120).contains(&self.horizon_secs), "invalid horizon");
        anyhow::ensure!(
            self.interval >= Duration::from_millis(250) && self.interval <= Duration::from_secs(60),
            "invalid interval"
        );
        Ok(())
    }

    /// TorrServer parity (`ReaderReadAHead`): size of the reader's read-ahead
    /// window. `FETCHD_READER_AHEAD_MB` overrides the initial window size,
    /// clamped into `[min_bytes, max_bytes]`; unset/empty/0/invalid keeps the
    /// default. TorrServer expresses read-ahead as a share of its cache
    /// (default 95%); fetchd's window is absolute bytes, so the knob is the
    /// window size in MiB (owner 2027-01-02).
    pub fn from_env() -> Self {
        let mut p = Self::default();
        if let Ok(raw) = std::env::var("FETCHD_READER_AHEAD_MB")
            && let Ok(mb) = raw.trim().parse::<u64>()
            && mb > 0
        {
            p.initial_bytes = mb.saturating_mul(MIB).clamp(p.min_bytes, p.max_bytes);
        }
        p
    }
}

pub struct AdaptiveWindow {
    policy: WindowPolicy,
    current: u64,
    rate: Option<f64>,
    accumulated: u64,
    elapsed: Duration,
}

impl AdaptiveWindow {
    pub fn new(policy: WindowPolicy) -> anyhow::Result<Self> {
        policy.validate()?;
        Ok(Self {
            current: policy.initial_bytes,
            policy,
            rate: None,
            accumulated: 0,
            elapsed: Duration::ZERO,
        })
    }

    pub fn current(&self) -> u64 {
        self.current
    }

    pub fn observe(&mut self, bytes: u64, elapsed: Duration) -> Option<u64> {
        self.accumulated = self.accumulated.saturating_add(bytes);
        self.elapsed = self.elapsed.saturating_add(elapsed);
        if self.elapsed < self.policy.interval {
            return None;
        }
        let sample = self.accumulated as f64 / self.elapsed.as_secs_f64();
        self.accumulated = 0;
        self.elapsed = Duration::ZERO;
        if sample <= 0.0 || !sample.is_finite() {
            return None;
        }
        let rate = self.rate.map_or(sample, |old| old * 0.75 + sample * 0.25);
        self.rate = Some(rate);
        let target = ((rate * self.policy.horizon_secs as f64) as u64)
            .clamp(self.policy.min_bytes, self.policy.max_bytes);
        let at_boundary = target == self.policy.min_bytes || target == self.policy.max_bytes;
        if !at_boundary && target.abs_diff(self.current) < self.current / 4 {
            return None;
        }
        let step = (self.current / 4).max(MIB);
        let next = target
            .clamp(
                self.current.saturating_sub(step),
                self.current.saturating_add(step),
            )
            .clamp(self.policy.min_bytes, self.policy.max_bytes);
        if next == self.current {
            return None;
        }
        self.current = next;
        Some(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reader_ahead_mb_from_env() {
        let guard = EnvGuard::set("FETCHD_READER_AHEAD_MB", None);
        // Unset: default initial window.
        assert_eq!(WindowPolicy::from_env().initial_bytes, 32 * MIB);
        // Explicit MiB value overrides.
        guard.put(Some("8"));
        assert_eq!(WindowPolicy::from_env().initial_bytes, 8 * MIB);
        // Zero / empty / garbage fall back to default.
        for v in ["0", "", "  ", "abc", "-3"] {
            guard.put(Some(v));
            assert_eq!(
                WindowPolicy::from_env().initial_bytes,
                32 * MIB,
                "value {v:?}"
            );
        }
        // Clamped into [min_bytes, max_bytes].
        guard.put(Some("999"));
        assert_eq!(WindowPolicy::from_env().initial_bytes, 128 * MIB);
        guard.put(Some("1"));
        assert_eq!(WindowPolicy::from_env().initial_bytes, 4 * MIB);
        // Result still validates.
        guard.put(Some("64"));
        WindowPolicy::from_env().validate().unwrap();
    }

    struct EnvGuard {
        key: &'static str,
        prev: Option<String>,
    }
    impl EnvGuard {
        fn set(key: &'static str, v: Option<&str>) -> Self {
            let prev = std::env::var(key).ok();
            match v {
                Some(v) => unsafe { std::env::set_var(key, v) },
                None => unsafe { std::env::remove_var(key) },
            }
            Self { key, prev }
        }
        fn put(&self, v: Option<&str>) {
            match v {
                Some(v) => unsafe { std::env::set_var(self.key, v) },
                None => unsafe { std::env::remove_var(self.key) },
            }
        }
    }
    impl Drop for EnvGuard {
        fn drop(&mut self) {
            match &self.prev {
                Some(v) => unsafe { std::env::set_var(self.key, v) },
                None => unsafe { std::env::remove_var(self.key) },
            }
        }
    }
    #[test]
    fn grows_and_respects_maximum() {
        let mut a = AdaptiveWindow::new(WindowPolicy::default()).unwrap();
        for _ in 0..100 {
            a.observe(40 * MIB, Duration::from_secs(2));
        }
        assert_eq!(a.current(), 128 * MIB);
    }
    #[test]
    fn shrinks_and_respects_minimum() {
        let mut a = AdaptiveWindow::new(WindowPolicy::default()).unwrap();
        for _ in 0..100 {
            a.observe(64 * 1024, Duration::from_secs(2));
        }
        assert_eq!(a.current(), 4 * MIB);
    }
    #[test]
    fn hysteresis_and_interval() {
        let mut a = AdaptiveWindow::new(WindowPolicy::default()).unwrap();
        assert_eq!(a.observe(MIB, Duration::from_millis(500)), None);
        assert_eq!(a.observe(2 * MIB, Duration::from_millis(1500)), None);
        assert_eq!(a.current(), 32 * MIB);
    }
    #[test]
    fn rejects_invalid_policy() {
        assert!(
            AdaptiveWindow::new(WindowPolicy {
                min_bytes: 0,
                ..Default::default()
            })
            .is_err()
        );
        assert!(
            AdaptiveWindow::new(WindowPolicy {
                max_bytes: 129 * MIB,
                ..Default::default()
            })
            .is_err()
        );
        assert!(
            AdaptiveWindow::new(WindowPolicy {
                initial_bytes: MIB,
                ..Default::default()
            })
            .is_err()
        );
    }
    #[test]
    fn zero_observation_preserves_window() {
        let mut a = AdaptiveWindow::new(WindowPolicy::default()).unwrap();
        assert_eq!(a.observe(0, Duration::from_secs(10)), None);
        assert_eq!(a.current(), 32 * MIB);
    }
}

#[cfg(test)]
mod convergence_regression {
    use super::*;
    #[test]
    fn exact_boundary_convergence_from_nearby_values() {
        for (initial, bytes, expected) in [
            (127 * MIB, 40 * MIB, 128 * MIB),
            (5 * MIB, 64 * 1024, 4 * MIB),
        ] {
            let mut a = AdaptiveWindow::new(WindowPolicy {
                initial_bytes: initial,
                ..Default::default()
            })
            .unwrap();
            for _ in 0..10 {
                a.observe(bytes, Duration::from_secs(2));
            }
            assert_eq!(a.current(), expected);
        }
    }

    #[test]
    fn bounded_steps_and_rate_reversal() {
        let mut a = AdaptiveWindow::new(Default::default()).unwrap();
        for bytes in [40 * MIB, 64 * 1024, 40 * MIB, 64 * 1024] {
            for _ in 0..100 {
                let old = a.current();
                a.observe(bytes, Duration::from_secs(2));
                let new = a.current();
                assert!((4 * MIB..=128 * MIB).contains(&new));
                assert!(old.abs_diff(new) <= (old / 4).max(MIB));
            }
            let expected = if bytes == 40 * MIB {
                128 * MIB
            } else {
                4 * MIB
            };
            assert_eq!(a.current(), expected);
        }
    }

    #[test]
    fn independent_controllers() {
        let mut fast = AdaptiveWindow::new(Default::default()).unwrap();
        let mut slow = AdaptiveWindow::new(Default::default()).unwrap();
        for _ in 0..100 {
            fast.observe(40 * MIB, Duration::from_secs(2));
            slow.observe(64 * 1024, Duration::from_secs(2));
        }
        assert_eq!(fast.current(), 128 * MIB);
        assert_eq!(slow.current(), 4 * MIB);
    }

    #[test]
    fn steady_interior_rate_does_not_oscillate() {
        let mut a = AdaptiveWindow::new(Default::default()).unwrap();
        let mut updates = 0;
        for i in 0..1000 {
            let bytes = if i % 2 == 0 {
                3 * MIB
            } else {
                3 * MIB + 128 * 1024
            };
            if a.observe(bytes, Duration::from_secs(2)).is_some() {
                updates += 1;
            }
        }
        assert_eq!(a.current(), 32 * MIB);
        assert_eq!(updates, 0);
    }
}
