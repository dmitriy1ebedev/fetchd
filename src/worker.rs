use crate::{queue::Queue, transport};
use anyhow::{Context, Result, ensure};
use std::{path::PathBuf, time::Duration};

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Idle,
    Completed(String),
    Failed(String),
    Controlled(String),
}

pub struct Worker {
    database: PathBuf,
    lease_ttl: i64,
    timeout: Duration,
    max_attempts: i64,
    segment_parallel: usize,
}

impl Worker {
    pub fn new(database: PathBuf, lease_ttl: i64, timeout: Duration) -> Result<Self> {
        ensure!((30..=3600).contains(&lease_ttl), "invalid worker lease TTL");

        ensure!(!timeout.is_zero(), "invalid worker timeout");

        Ok(Self {
            database,
            lease_ttl,
            timeout,
            max_attempts: 1,
            segment_parallel: 1,
        })
    }

    pub fn with_max_attempts(mut self, n: i64) -> Result<Self> {
        ensure!((1..=20).contains(&n), "invalid attempt limit");
        self.max_attempts = n;
        Ok(self)
    }
    pub fn with_segments(mut self, n: usize) -> Result<Self> {
        ensure!((1..=16).contains(&n), "invalid segment parallelism");
        self.segment_parallel = n;
        Ok(self)
    }
    pub async fn run_once(&self) -> Result<Outcome> {
        let mut queue = Queue::open(&self.database)?;

        let Some(job) = queue.claim_leased(self.lease_ttl)? else {
            return Ok(Outcome::Idle);
        };

        let owner = job.worker.as_deref().context("lease owner missing")?;

        let destination = PathBuf::from(&job.destination);

        let size = job.expected_size.map(u64::try_from).transpose()?;

        let mut heartbeat = tokio::time::interval(Duration::from_secs((self.lease_ttl / 3) as u64));

        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        let gate = |publish: bool| -> Result<()> {
            let q = Queue::open_existing(&self.database)?;
            ensure!(q.lease_valid(&job.id, owner)?, "lease lost");
            if publish {
                q.begin_publication(&job.id, owner)?;
            } else {
                ensure!(q.requested_control(&job.id)?.is_none(), "control requested");
            }
            Ok(())
        };
        let mut progress_tick = tokio::time::interval(Duration::from_secs(1));
        progress_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut partial = destination.as_os_str().to_os_string();
        partial.push(".part");
        let partial = PathBuf::from(partial);
        let segmented = self.segment_parallel > 1
            && size.is_some_and(|n| n >= 8 * 1024 * 1024)
            && job.sha256.is_some();
        let fallback = std::sync::atomic::AtomicBool::new(false);
        let live_bytes = std::sync::atomic::AtomicU64::new(0);
        let transfer = tokio::time::timeout(self.timeout, async {
            if self.segment_parallel > 1
                && let (Some(n), Some(sha)) = (size, job.sha256.as_deref())
                && n >= 8 * 1024 * 1024
            {
                let result = crate::segments::download_with_progress(
                    &job.url,
                    &destination,
                    sha,
                    n,
                    self.segment_parallel,
                    &gate,
                    &live_bytes,
                )
                .await;
                match result {
                    Ok(()) => return Ok(sha.to_ascii_lowercase()),
                    Err(e) if e.is::<crate::segments::RangeUnsupported>() => {
                        fallback.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                    Err(e) => return Err(e),
                }
            }
            {
                transport::download_controlled(
                    job.url.clone(),
                    destination.clone(),
                    job.sha256.clone(),
                    size,
                    1,
                    &gate,
                    &|digest| {
                        Queue::open_existing(&self.database)?.record_digest(&job.id, owner, digest)
                    },
                )
                .await
            }
        });

        tokio::pin!(transfer);

        let result = loop {
            tokio::select! {
                result = &mut transfer => {
                    break result;
                }

                _ = progress_tick.tick() => {
                    if segmented && !fallback.load(std::sync::atomic::Ordering::Relaxed) {
                        queue.progress_leased(&job.id, owner, i64::try_from(live_bytes.load(std::sync::atomic::Ordering::Relaxed))?)?;
                    } else if let Ok(meta)=std::fs::symlink_metadata(&partial)
                        && meta.is_file()
                        && size.is_none_or(|n|meta.len()<=n)
                    {
                        queue.progress_leased(&job.id,owner,i64::try_from(meta.len())?)?;
                    }
                }
                _ = heartbeat.tick() => {
                    queue.renew_lease(
                        &job.id,
                        owner,
                        self.lease_ttl,
                    )?;
                }
            }
        };

        match result {
            Ok(Ok(digest)) => {
                let metadata = tokio::fs::symlink_metadata(&destination).await?;

                ensure!(metadata.file_type().is_file(), "invalid completed file");

                let downloaded = i64::try_from(metadata.len())?;

                if let Some(expected) = job.expected_size {
                    ensure!(downloaded == expected, "completed size mismatch");
                }

                queue.progress_leased(&job.id, owner, downloaded)?;

                if let Some(expected) = &job.sha256 {
                    ensure!(
                        digest.eq_ignore_ascii_case(expected),
                        "published digest mismatch"
                    );
                }
                queue.record_digest(&job.id, owner, &digest)?;
                queue.finish_leased(&job.id, owner, true)?;

                Ok(Outcome::Completed(job.id.clone()))
            }

            failure => {
                if failure.is_err() {
                    anyhow::bail!("transfer timeout; lease recovery required");
                }
                if queue.settle_control(&job.id, owner)? {
                    return Ok(Outcome::Controlled(job.id.clone()));
                }
                // Publication may have happened even if the transfer returned an error.
                if queue.get(&job.id)?.is_some_and(|j| j.state == "VERIFYING") {
                    anyhow::bail!("publication outcome uncertain; recovery required");
                }
                let transient = match failure {
                    Err(_) => anyhow::bail!("transfer timeout; lease recovery required"),
                    Ok(Err(ref e)) => {
                        let m = e.to_string();
                        m == "HTTP transport failed"
                            || m == "HTTP body interrupted; partial preserved"
                            || m == "incomplete response; partial preserved"
                            || matches!(
                                m.as_str(),
                                "HTTP 408"
                                    | "HTTP 429"
                                    | "HTTP 500"
                                    | "HTTP 502"
                                    | "HTTP 503"
                                    | "HTTP 504"
                            )
                    }
                    _ => false,
                };
                if transient && queue.schedule_retry(&job.id, owner, self.max_attempts)? {
                    return Ok(Outcome::Controlled(job.id.clone()));
                }
                if queue.settle_control(&job.id, owner)? {
                    return Ok(Outcome::Controlled(job.id.clone()));
                }
                queue.finish_leased(&job.id, owner, false)?;

                Ok(Outcome::Failed(job.id.clone()))
            }
        }
    }
}
