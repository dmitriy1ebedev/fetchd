use anyhow::Result;
use clap::{Parser, Subcommand};
use fetchd_core::{recovery::recover, worker::Worker};
use std::{path::PathBuf, time::Duration};

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Run {
        #[arg(long)]
        database: PathBuf,

        #[arg(long, default_value_t = 30)]
        lease: i64,

        #[arg(long, default_value_t = 120)]
        timeout: u64,
    },

    Recover {
        #[arg(long)]
        database: PathBuf,

        #[arg(long, default_value_t = 3)]
        attempts: i64,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Run {
            database,
            lease,
            timeout,
        } => {
            let worker = Worker::new(database, lease, Duration::from_secs(timeout))?;

            let outcome = worker.run_once().await?;

            println!("OUTCOME: {outcome:?}");
        }

        Command::Recover { database, attempts } => {
            let report = recover(&database, attempts)?;

            println!("RECOVERY: {report:?}");
        }
    }

    println!("=== END OF PROBE ===");

    Ok(())
}
