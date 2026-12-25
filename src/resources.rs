use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::Path;
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ResourceConfig {
    pub adaptive: bool,
    pub min_free_bytes: u64,
    pub max_load_per_cpu: f64,
    pub growth_ticks: u32,
    pub memory_guard: bool,
}
impl Default for ResourceConfig {
    fn default() -> Self {
        Self {
            adaptive: false,
            min_free_bytes: 10 * 1024 * 1024 * 1024,
            max_load_per_cpu: 0.8,
            growth_ticks: 5,
            memory_guard: true,
        }
    }
}
impl ResourceConfig {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.max_load_per_cpu.is_finite() && (0.1..=4.0).contains(&self.max_load_per_cpu),
            "invalid load threshold"
        );
        ensure!(
            (1..=120).contains(&self.growth_ticks),
            "invalid growth interval"
        );
        Ok(())
    }
}
#[derive(Debug, Clone, Copy)]
pub struct Sample {
    pub free_bytes: u64,
    pub load_per_cpu: f64,
}
pub fn sample(path: &Path) -> Result<Sample> {
    let free_bytes = fs2::available_space(path)?;
    // macOS getloadavg is read-only and requires no privileges.
    unsafe extern "C" {
        fn getloadavg(loadavg: *mut f64, nelem: std::ffi::c_int) -> std::ffi::c_int;
    }
    let mut load = 0.0;
    let n = unsafe { getloadavg(&mut load, 1) };
    ensure!(
        n == 1 && load.is_finite() && load >= 0.0,
        "load sample unavailable"
    );
    let cpus = std::thread::available_parallelism()?.get();
    Ok(Sample {
        free_bytes,
        load_per_cpu: load / cpus as f64,
    })
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryPressure {
    Normal,
    Warning,
    Critical,
}
#[cfg(target_os = "macos")]
pub fn memory_pressure() -> Result<MemoryPressure> {
    use std::ffi::{c_char, c_int, c_void};
    unsafe extern "C" {
        fn sysctlbyname(
            name: *const c_char,
            old: *mut c_void,
            len: *mut usize,
            new: *mut c_void,
            newlen: usize,
        ) -> c_int;
    }
    let mut value: c_int = 0;
    let mut len = std::mem::size_of::<c_int>();
    let result = unsafe {
        sysctlbyname(
            c"kern.memorystatus_vm_pressure_level".as_ptr(),
            (&mut value as *mut c_int).cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    ensure!(
        result == 0 && len == std::mem::size_of::<c_int>(),
        "memory pressure unavailable"
    );
    match value {
        1 => Ok(MemoryPressure::Normal),
        2 => Ok(MemoryPressure::Warning),
        4 => Ok(MemoryPressure::Critical),
        _ => anyhow::bail!("unknown memory pressure"),
    }
}
#[cfg(not(target_os = "macos"))]
pub fn memory_pressure() -> Result<MemoryPressure> {
    anyhow::bail!("memory pressure unsupported")
}
pub struct Governor {
    limit: usize,
    healthy: u32,
}
impl Governor {
    pub fn new(max: usize) -> Self {
        Self {
            limit: max,
            healthy: 0,
        }
    }
    pub fn memory_limit(
        &mut self,
        c: &ResourceConfig,
        max: usize,
        pressure: Option<MemoryPressure>,
    ) -> usize {
        if !c.adaptive || !c.memory_guard {
            return max;
        }
        match pressure {
            Some(MemoryPressure::Normal) => max,
            Some(MemoryPressure::Warning) => {
                self.limit = self.limit.min(max.div_ceil(2));
                self.healthy = 0;
                self.limit
            }
            _ => {
                self.limit = 0;
                self.healthy = 0;
                0
            }
        }
    }
    pub fn update(&mut self, c: &ResourceConfig, max: usize, s: Option<Sample>) -> usize {
        if !c.adaptive {
            return max;
        }
        let Some(s) = s else {
            self.limit = 0;
            self.healthy = 0;
            return 0;
        };
        if s.free_bytes < c.min_free_bytes || !s.load_per_cpu.is_finite() {
            self.limit = 0;
            self.healthy = 0;
        } else if s.load_per_cpu > c.max_load_per_cpu {
            self.limit = self.limit.div_ceil(2).max(1).min(max);
            self.healthy = 0;
        } else if s.load_per_cpu < c.max_load_per_cpu * 0.75 {
            self.healthy += 1;
            if self.healthy >= c.growth_ticks {
                self.limit = (self.limit + 1).min(max);
                self.healthy = 0;
            }
        } else {
            self.healthy = 0;
        }
        self.limit
    }
}

/// Versioned, read-only resource telemetry shared by native control surfaces.
#[derive(Debug, Clone, Serialize)]
pub struct ResourceSnapshot {
    pub schema_version: u32,
    pub sampled_at_unix_ms: u64,
    pub available_cpus: Option<usize>,
    pub free_bytes: Option<u64>,
    pub load_per_cpu: Option<f64>,
    pub memory_pressure: Option<&'static str>,
    pub unavailable: Vec<&'static str>,
}

pub fn resource_snapshot(path: &Path) -> ResourceSnapshot {
    let mut unavailable = Vec::new();
    let sampled_at_unix_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or_else(|_| {
            unavailable.push("sampled_at_unix_ms");
            0
        });
    let available_cpus = std::thread::available_parallelism().ok().map(|n| n.get());
    if available_cpus.is_none() {
        unavailable.push("available_cpus");
    }
    let free_bytes = fs2::available_space(path).ok();
    if free_bytes.is_none() {
        unavailable.push("free_bytes");
    }
    let load_per_cpu = independent_load_per_cpu().ok();
    if load_per_cpu.is_none() {
        unavailable.push("load_per_cpu");
    }
    let memory_pressure = memory_pressure().ok().map(|p| match p {
        MemoryPressure::Normal => "normal",
        MemoryPressure::Warning => "warning",
        MemoryPressure::Critical => "critical",
    });
    if memory_pressure.is_none() {
        unavailable.push("memory_pressure");
    }
    ResourceSnapshot {
        schema_version: 1,
        sampled_at_unix_ms,
        available_cpus,
        free_bytes,
        load_per_cpu,
        memory_pressure,
        unavailable,
    }
}

#[cfg(test)]
mod resource_snapshot_tests {
    use super::*;

    #[test]
    fn snapshot_serializes_versioned_contract() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let s = resource_snapshot(dir.path());
        let v = serde_json::to_value(&s)?;
        assert_eq!(v["schema_version"], 1);
        assert!(s.sampled_at_unix_ms > 0);
        assert!(s.available_cpus.is_some_and(|n| n > 0));
        assert!(s.free_bytes.is_some());
        if let Some(load) = s.load_per_cpu {
            assert!(load.is_finite() && load >= 0.0);
        }
        assert!(v["unavailable"].is_array());
        Ok(())
    }

    #[test]
    fn missing_path_reports_unavailable_not_zero() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let s = resource_snapshot(&dir.path().join("missing"));
        assert!(s.free_bytes.is_none());
        assert!(s.unavailable.contains(&"free_bytes"));
        let v = serde_json::to_value(&s)?;
        assert!(v["free_bytes"].is_null());
        Ok(())
    }

    #[test]
    fn snapshot_is_read_only() -> Result<()> {
        let dir = tempfile::tempdir()?;
        for _ in 0..5 {
            let _ = resource_snapshot(dir.path());
        }
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
        Ok(())
    }

    #[test]
    fn snapshot_live_json() -> Result<()> {
        let dir = tempfile::tempdir()?;
        println!(
            "RESOURCE_SNAPSHOT={}",
            serde_json::to_string(&resource_snapshot(dir.path()))?
        );
        Ok(())
    }
}

fn independent_load_per_cpu() -> Result<f64> {
    unsafe extern "C" {
        fn getloadavg(loadavg: *mut f64, nelem: std::ffi::c_int) -> std::ffi::c_int;
    }
    let mut load = 0.0;
    let n = unsafe { getloadavg(&mut load, 1) };
    ensure!(
        n == 1 && load.is_finite() && load >= 0.0,
        "load sample unavailable"
    );
    Ok(load / std::thread::available_parallelism()?.get() as f64)
}

#[cfg(test)]
mod process_snapshot_tests {
    use super::*;

    #[test]
    fn load_is_independent_of_missing_disk_path() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let s = resource_snapshot(&dir.path().join("missing"));
        assert!(s.free_bytes.is_none());
        assert!(s.load_per_cpu.is_some_and(|n| n.is_finite() && n >= 0.0));
        Ok(())
    }
}

/// Cumulative resource counters for this process, excluding child processes.
#[derive(Debug, Clone, Serialize)]
pub struct ProcessSnapshot {
    pub schema_version: u32,
    pub pid: u32,
    pub sampled_at_unix_ms: Option<u64>,
    pub cpu_user_seconds: Option<f64>,
    pub cpu_system_seconds: Option<f64>,
    pub peak_rss_bytes: Option<u64>,
    pub input_block_operations: Option<u64>,
    pub output_block_operations: Option<u64>,
    pub unavailable: Vec<&'static str>,
}

pub fn process_snapshot() -> ProcessSnapshot {
    let mut s = ProcessSnapshot {
        schema_version: 1,
        pid: std::process::id(),
        sampled_at_unix_ms: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .and_then(|d| u64::try_from(d.as_millis()).ok()),
        cpu_user_seconds: None,
        cpu_system_seconds: None,
        peak_rss_bytes: None,
        input_block_operations: None,
        output_block_operations: None,
        unavailable: Vec::new(),
    };
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
        // SAFETY: getrusage receives a valid writable pointer to rusage.
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } == 0 {
            // SAFETY: successful getrusage initializes the output structure.
            let usage = unsafe { usage.assume_init() };
            s.cpu_user_seconds =
                Some(usage.ru_utime.tv_sec as f64 + usage.ru_utime.tv_usec as f64 / 1_000_000.0);
            s.cpu_system_seconds =
                Some(usage.ru_stime.tv_sec as f64 + usage.ru_stime.tv_usec as f64 / 1_000_000.0);
            let rss = u64::try_from(usage.ru_maxrss).ok();
            #[cfg(target_os = "macos")]
            {
                s.peak_rss_bytes = rss;
            }
            #[cfg(target_os = "linux")]
            {
                s.peak_rss_bytes = rss.and_then(|n| n.checked_mul(1024));
            }
            s.input_block_operations = u64::try_from(usage.ru_inblock).ok();
            s.output_block_operations = u64::try_from(usage.ru_oublock).ok();
        }
    }
    if s.sampled_at_unix_ms.is_none() {
        s.unavailable.push("sampled_at_unix_ms");
    }
    if s.cpu_user_seconds.is_none() {
        s.unavailable.push("cpu_user_seconds");
    }
    if s.cpu_system_seconds.is_none() {
        s.unavailable.push("cpu_system_seconds");
    }
    if s.peak_rss_bytes.is_none() {
        s.unavailable.push("peak_rss_bytes");
    }
    if s.input_block_operations.is_none() {
        s.unavailable.push("input_block_operations");
    }
    if s.output_block_operations.is_none() {
        s.unavailable.push("output_block_operations");
    }
    s
}

#[cfg(test)]
mod native_process_tests {
    use super::*;

    #[test]
    fn process_identity_and_schema() -> Result<()> {
        let s = process_snapshot();
        assert_eq!(s.pid, std::process::id());
        assert_eq!(s.schema_version, 1);
        assert!(s.sampled_at_unix_ms.is_some());
        assert!(serde_json::to_value(&s)?["unavailable"].is_array());
        Ok(())
    }

    #[test]
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    fn process_counters_monotonic() {
        let a = process_snapshot();
        let start = std::time::Instant::now();
        let mut n = 0u64;
        while start.elapsed() < std::time::Duration::from_millis(30) {
            n = n.wrapping_add(std::hint::black_box(1));
        }
        std::hint::black_box(n);
        let b = process_snapshot();
        assert!(b.cpu_user_seconds.unwrap() >= a.cpu_user_seconds.unwrap());
        assert!(b.cpu_system_seconds.unwrap() >= a.cpu_system_seconds.unwrap());
        assert!(b.peak_rss_bytes.unwrap() >= a.peak_rss_bytes.unwrap());
        assert!(b.peak_rss_bytes.unwrap() > 0);
        assert!(b.input_block_operations.unwrap() >= a.input_block_operations.unwrap());
        assert!(b.output_block_operations.unwrap() >= a.output_block_operations.unwrap());
    }

    #[test]
    fn process_live_json() -> Result<()> {
        let s = process_snapshot();
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        assert!(s.unavailable.is_empty());
        println!("PROCESS_SNAPSHOT={}", serde_json::to_string(&s)?);
        Ok(())
    }
}
