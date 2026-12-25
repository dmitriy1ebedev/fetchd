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
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },

    /// Read-only diagnostics of the local daemon.
    Doctor {
        #[arg(long, default_value_t = 8765)]
        port: u16,
        #[arg(long)]
        token_file: std::path::PathBuf,
        #[arg(long)]
        json: bool,
    },

    /// Read resource telemetry from the local fetchd daemon.
    Metrics {
        #[arg(long, default_value_t = 8765)]
        port: u16,
        #[arg(long)]
        token_file: std::path::PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// Read status from the local fetchd daemon.
    Status {
        #[arg(long, default_value_t = 8765)]
        port: u16,
        #[arg(long)]
        token_file: std::path::PathBuf,
        #[arg(long)]
        json: bool,
    },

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

#[derive(Subcommand)]
enum ConfigAction {
    Active {
        #[arg(long, default_value_t = 8765)]
        port: u16,
        #[arg(long)]
        token_file: PathBuf,
    },
    Reload {
        #[arg(long, default_value_t = 8765)]
        port: u16,
        #[arg(long)]
        token_file: PathBuf,
    },
    History {
        #[arg(long)]
        file: std::path::PathBuf,
    },
    Rollback {
        #[arg(long)]
        file: std::path::PathBuf,
        #[arg(long)]
        id: String,
        #[arg(long)]
        expect_revision: String,
    },

    Show {
        #[arg(long)]
        file: std::path::PathBuf,
    },
    Validate {
        #[arg(long)]
        file: std::path::PathBuf,
    },
    Schema,
    Set {
        #[arg(long)]
        file: std::path::PathBuf,
        #[arg(long)]
        key: String,
        #[arg(long)]
        value: String,
        #[arg(long)]
        expect_revision: String,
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

        Command::Metrics {
            port,
            token_file,
            json,
        } => {
            native_control_request(port, &token_file, "metrics", json).await?;
        }
        Command::Status {
            port,
            token_file,
            json,
        } => {
            native_control_request(port, &token_file, "status", json).await?;
        }

        Command::Doctor {
            port,
            token_file,
            json,
        } => {
            native_control_request(port, &token_file, "doctor", json).await?;
        }

        Command::Config { action } => {
            use fetchd_core::native_config as nc;
            let value = match action {
                ConfigAction::Active { port, token_file } => {
                    native_control_request(port, &token_file, "config/active", true).await?;
                    return Ok(());
                }
                ConfigAction::Reload { port, token_file } => {
                    native_control_request(port, &token_file, "config/reload", true).await?;
                    return Ok(());
                }
                ConfigAction::Show { file } => nc::show(&file)?,
                ConfigAction::Validate { file } => nc::validate(&file)?,
                ConfigAction::Schema => nc::schema(),
                ConfigAction::History { file } => nc::history(&file)?,
                ConfigAction::Rollback {
                    file,
                    id,
                    expect_revision,
                } => nc::rollback(&file, &id, &expect_revision)?,

                ConfigAction::Set {
                    file,
                    key,
                    value,
                    expect_revision,
                } => nc::set(&file, &key, serde_json::from_str(&value)?, &expect_revision)?,
            };
            println!("{}", serde_json::to_string(&value)?);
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
            if !matches!(
                std::env::args().nth(1).as_deref(),
                Some("metadata" | "metrics" | "status" | "doctor" | "config")
            ) {
                println!("=== RESULT: PASS ===");
            }
            if !matches!(
                std::env::args().nth(1).as_deref(),
                Some("metadata" | "metrics" | "status" | "doctor" | "config")
            ) {
                println!("=== END OF COMMAND ===");
            }
        }

        Err(e) => {
            eprintln!("ERROR: {e}");
            eprintln!("=== RESULT: FAIL ===");
            if !matches!(
                std::env::args().nth(1).as_deref(),
                Some("metadata" | "metrics" | "status" | "doctor" | "config")
            ) {
                println!("=== END OF COMMAND ===");
            }
            std::process::exit(1);
        }
    }
}

async fn native_control_request(
    port: u16,
    token_file: &std::path::Path,
    endpoint: &str,
    compact: bool,
) -> anyhow::Result<()> {
    use std::io::Read;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    anyhow::ensure!(port != 0, "invalid daemon port");
    anyhow::ensure!(
        matches!(
            endpoint,
            "metrics" | "status" | "doctor" | "config/active" | "config/reload"
        ),
        "invalid endpoint"
    );
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(token_file)?;
    let metadata = file.metadata()?;
    anyhow::ensure!(
        metadata.is_file()
            && metadata.mode() & 0o077 == 0
            && metadata.uid() == rustix::process::geteuid().as_raw()
            && metadata.len() <= 4096,
        "token file must be private and owned by current user"
    );
    let mut token = String::new();
    file.take(4097).read_to_string(&mut token)?;
    anyhow::ensure!(
        token.len() <= 4096 && !token.trim().is_empty(),
        "invalid token"
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(10))
        .build()?;
    let url = format!("http://127.0.0.1:{port}/api/v1/{endpoint}");
    let response = client
        .request(
            if endpoint == "config/reload" {
                reqwest::Method::POST
            } else {
                reqwest::Method::GET
            },
            url,
        )
        .bearer_auth(token.trim())
        .send()
        .await?
        .error_for_status()?;
    let value: serde_json::Value = response.json().await?;
    if compact {
        println!("{}", serde_json::to_string(&value)?);
    } else {
        println!("{}", serde_json::to_string_pretty(&value)?);
    }
    Ok(())
}
