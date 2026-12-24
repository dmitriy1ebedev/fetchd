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
