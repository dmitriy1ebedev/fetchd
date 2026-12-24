use anyhow::Result;
use clap::{Parser, Subcommand};
use fetchd_core::{source::Source, transport};
use std::path::PathBuf;

const VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Parser)]
#[command(name = "fetch", version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Version,
    /// Download through an explicitly installed browser adapter; URL is read from stdin.
    Browser {
        #[arg(long)]
        out: PathBuf,
        #[arg(long, default_value = "webkit", value_parser = ["webkit", "chromium"])]
        engine: String,
        #[arg(long, default_value = "zip", value_parser = ["zip", "binary"])]
        format: String,
    },
    Segmented {
        #[arg(long)]
        url: String,
        #[arg(long)]
        out: PathBuf,
        #[arg(long)]
        sha256: String,
        #[arg(long)]
        size: u64,
        #[arg(long, default_value_t = 4)]
        parallel: usize,
    },
    Metadata {
        #[arg(long,value_parser=["hf","github"])]
        provider: String,
        #[arg(long)]
        repo: String,
        #[arg(long)]
        revision: String,
    },
    Batch {
        #[arg(long)]
        manifest: PathBuf,
        #[arg(long)]
        root: PathBuf,
        #[arg(long, default_value_t = 4)]
        parallel: usize,
        #[arg(long, default_value_t = 5)]
        retries: u32,
        #[arg(long)]
        check: bool,
    },
    Hf {
        #[arg(long)]
        repo: String,
        #[arg(long, default_value = "main")]
        revision: String,
        #[arg(long)]
        file: String,
        #[arg(long)]
        out: PathBuf,
        #[arg(long)]
        sha256: String,
        #[arg(long)]
        size: u64,
        #[arg(long, default_value_t = 5)]
        retries: u32,
    },
    Github {
        #[arg(long)]
        repo: String,
        #[arg(long)]
        tag: String,
        #[arg(long)]
        asset: String,
        #[arg(long)]
        out: PathBuf,
        #[arg(long)]
        sha256: String,
        #[arg(long)]
        size: u64,
        #[arg(long, default_value_t = 5)]
        retries: u32,
    },
    Get {
        #[arg(long)]
        url: String,
        #[arg(long)]
        out: PathBuf,
        #[arg(long)]
        sha256: Option<String>,
        #[arg(long)]
        size: Option<u64>,
        #[arg(long, default_value_t = 5)]
        retries: u32,
    },
}

async fn run() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Command::Browser {
            out,
            engine,
            format,
        } => {
            let home =
                std::env::var_os("HOME").ok_or_else(|| anyhow::anyhow!("HOME unavailable"))?;
            let root = PathBuf::from(home).join("AI-Server/fetchd/adapters");
            let mut command = if engine == "webkit" {
                std::process::Command::new(root.join("fetchd-webkit"))
            } else {
                let mut cmd = std::process::Command::new("node");
                cmd.arg(root.join("browser/cli.mjs"));
                cmd
            };
            let status = command.arg(out).arg(format).status()?;
            anyhow::ensure!(status.success(), "browser adapter failed");
        }

        Command::Segmented {
            url,
            out,
            sha256,
            size,
            parallel,
        } => fetchd_core::segments::download(&url, &out, &sha256, size, parallel).await?,
        Command::Metadata {
            provider,
            repo,
            revision,
        } => {
            let m = fetchd_core::metadata::discover(&provider, &repo, &revision).await?;
            println!("{}", serde_json::to_string_pretty(&m)?);
        }
        Command::Batch {
            manifest,
            root,
            parallel,
            retries,
            check,
        } => {
            let m = fetchd_core::batch::Manifest::load(&manifest)?;
            println!("BATCH files={} bytes={}", m.files.len(), m.validate()?);
            if !check {
                m.run(root, parallel, retries).await?;
            }
        }
        Command::Version => {
            println!("fetchd Rust {VERSION}");
        }
        Command::Hf {
            repo,
            revision,
            file,
            out,
            sha256,
            size,
            retries,
        } => {
            let url = Source::HuggingFace {
                repo,
                revision,
                file,
            }
            .resolve()?;
            transport::download(url.into(), out, Some(sha256), Some(size), retries).await?;
        }
        Command::Github {
            repo,
            tag,
            asset,
            out,
            sha256,
            size,
            retries,
        } => {
            let url = Source::GitHub { repo, tag, asset }.resolve()?;
            transport::download(url.into(), out, Some(sha256), Some(size), retries).await?;
        }
        Command::Get {
            url,
            out,
            sha256,
            size,
            retries,
        } => {
            transport::download(
                Source::Http(url).resolve()?.into(),
                out,
                sha256,
                size,
                retries,
            )
            .await?;
        }
    }

    Ok(())
}

#[tokio::main]
async fn main() {
    match run().await {
        Ok(()) => {
            if std::env::args().nth(1).as_deref() != Some("metadata") {
                println!("=== RESULT: PASS ===");
            }
            if std::env::args().nth(1).as_deref() != Some("metadata") {
                println!("=== END OF COMMAND ===");
            }
        }

        Err(e) => {
            eprintln!("ERROR: {e}");
            eprintln!("=== RESULT: FAIL ===");
            if std::env::args().nth(1).as_deref() != Some("metadata") {
                println!("=== END OF COMMAND ===");
            }
            std::process::exit(1);
        }
    }
}
