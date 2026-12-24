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
    pub completed: Vec<bool>,
    #[serde(default)]
    pub digests: Vec<Option<String>>,
}
impl SegmentMap {
    pub fn new(url: String, sha256: String, size: u64, parallel: usize) -> Result<Self> {
        let count = crate::segments::ranges(size, parallel)?.len();
        let m = Self {
            version: 1,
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
        ensure!(self.version == 1, "unsupported checkpoint version");
        crate::source::Source::Http(self.url.clone()).resolve()?;
        ensure!(
            self.sha256.len() == 64 && self.sha256.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid checksum"
        );
        ensure!(
            self.completed.len() == crate::segments::ranges(self.size, self.parallel)?.len(),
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
            && self.parallel == parallel
    }
    pub fn remaining(&self) -> Result<Vec<(usize, u64, u64)>> {
        self.validate()?;
        Ok(crate::segments::ranges(self.size, self.parallel)?
            .into_iter()
            .enumerate()
            .filter(|(i, _)| !self.completed[*i])
            .map(|(i, (a, b))| (i, a, b))
            .collect())
    }
}
