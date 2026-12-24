use anyhow::{Context, Result, bail, ensure};
use clap::Parser;
use fetchd_core::{queue::Queue, transport};
use std::{io::Write, path::PathBuf, time::Duration};

#[derive(Parser)]
struct Cli {
    #[arg(long)]
    database: PathBuf,
    #[arg(long, default_value_t = 30)]
    lease: i64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    ensure!((30..=120).contains(&cli.lease), "invalid probe lease");
    let mut queue = Queue::open(&cli.database)?;
    let job = queue.claim_leased(cli.lease)?.context("no queued job")?;
    let owner = job.worker.as_deref().context("missing owner")?;
    ensure!(job.sha256.is_some(), "trusted checksum required");
    let size = job.expected_size.map(u64::try_from).transpose()?;
    let transfer = tokio::time::timeout(
        Duration::from_secs(120),
        transport::download(
            job.url.clone(),
            PathBuf::from(&job.destination),
            job.sha256.clone(),
            size,
            1,
        ),
    );
    tokio::pin!(transfer);
    let mut heartbeat = tokio::time::interval(Duration::from_secs((cli.lease / 3) as u64));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            result = &mut transfer => { result??; break; }
            _ = heartbeat.tick() => queue.renew_lease(&job.id, owner, cli.lease)?,
        }
    }
    queue.renew_lease(&job.id, owner, cli.lease)?;
    let meta = std::fs::symlink_metadata(&job.destination)?;
    ensure!(meta.is_file(), "published destination is not regular");
    ensure!(
        size.is_none_or(|n| n == meta.len()),
        "published size mismatch"
    );
    println!("PUBLISHED_BEFORE_COMMIT: {}", job.id);
    std::io::stdout().flush()?;
    tokio::time::sleep(Duration::from_secs(150)).await;
    bail!("fault injection deadline reached without supervisor SIGKILL")
}
