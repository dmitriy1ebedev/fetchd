use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentMap {
    pub version: u32,
    pub url: String,
    pub sha256: String,
    pub size: u64,
    pub parallel: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block_bytes: Option<u64>,
    pub completed: Vec<bool>,
    #[serde(default)]
    pub digests: Vec<Option<String>>,
}
impl SegmentMap {
    pub fn new(url: String, sha256: String, size: u64, parallel: usize) -> Result<Self> {
        let mib = std::env::var("FETCHD_CHECKPOINT_MIB")
            .ok()
            .map(|s| s.parse::<u64>())
            .transpose()?
            .unwrap_or(if size >= 1024 * 1024 * 1024 { 64 } else { 16 });
        ensure!([16, 32, 64, 128].contains(&mib), "invalid checkpoint size");
        let block = mib * 1024 * 1024;
        let count = crate::segments::checkpoint_ranges_sized(size, parallel, block)?.len();
        let m = Self {
            version: 3,
            block_bytes: Some(block),
            url,
            sha256,
            size,
            parallel,
            completed: vec![false; count],
            digests: vec![None; count],
        };
        m.validate()?;
        Ok(m)
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            matches!(self.version, 1..=3),
            "unsupported checkpoint version"
        );
        crate::source::Source::Http(self.url.clone()).resolve()?;
        ensure!(
            self.sha256.len() == 64 && self.sha256.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid checksum"
        );
        ensure!(
            self.completed.len() == self.layout()?.len(),
            "invalid segment map"
        );
        ensure!(
            self.digests.is_empty() || self.digests.len() == self.completed.len(),
            "invalid segment digests"
        );
        Ok(())
    }
    pub fn matches(&self, url: &str, sha: &str, size: u64, parallel: usize) -> bool {
        self.url == url
            && self.sha256.eq_ignore_ascii_case(sha)
            && self.size == size
            && (1..=16).contains(&parallel)
    }
    pub fn layout(&self) -> Result<Vec<(u64, u64)>> {
        if self.version == 1 {
            crate::segments::ranges(self.size, self.parallel)
        } else if self.version == 3 {
            crate::segments::checkpoint_ranges_sized(
                self.size,
                self.parallel,
                self.block_bytes
                    .ok_or_else(|| anyhow::anyhow!("missing block size"))?,
            )
        } else {
            crate::segments::checkpoint_ranges(self.size, self.parallel)
        }
    }
    pub fn remaining(&self) -> Result<Vec<(usize, u64, u64)>> {
        self.validate()?;
        Ok(self
            .layout()?
            .into_iter()
            .enumerate()
            .filter(|(i, _)| !self.completed[*i])
            .map(|(i, (a, b))| (i, a, b))
            .collect())
    }
}
