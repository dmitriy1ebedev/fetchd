use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};

#[derive(Parser)]
#[command(about = "CLI client for fetchd API")]
struct Args {
    /// API port (or FETCHD_PORT)
    #[arg(long, default_value_t = 8765)]
    port: u16,
    /// Bearer token file (or FETCHD_TOKEN_FILE; default: $HOME/fetchd/token)
    #[arg(long)]
    token_file: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Daemon health (liveness + version)
    Health,
    /// Daemon + queue status
    Status,
    /// List jobs
    List,
    /// Show one job
    Show { id: String },
    /// Add a download job
    Add {
        #[arg(long)]
        url: String,
        #[arg(long, default_value="http", value_parser=["http","webkit","chromium"])]
        engine: String,
        #[arg(long)]
        out: String,
        #[arg(long)]
        sha256: Option<String>,
        #[arg(long)]
        size: Option<i64>,
        #[arg(long)]
        key: String,
    },
    /// Pause a job
    Pause { id: String },
    /// Resume a job
    Resume { id: String },
    /// Cancel a job
    Cancel { id: String },
    /// Retry a failed job
    Retry { id: String },
    /// Set job priority (-100..100)
    Priority { id: String, value: i64 },
    /// Manage tracker account cookie sessions
    #[command(subcommand)]
    Accounts(AccountsCmd),
    /// Seed a .torrent whose data is already placed in the torrent root
    Seed {
        /// .torrent file to register in seed mode
        #[arg(long)]
        file: PathBuf,
    },
    /// Import a .torrent URL from an authenticated tracker site
    Import {
        /// Tracker site (rutracker|rutor|rustorka|nnmclub)
        #[arg(long)]
        site: String,
        /// .torrent URL on the site
        #[arg(long)]
        url: String,
    },
    /// Poll job until terminal state (COMPLETED/FAILED/CANCELLED)
    Wait {
        id: String,
        /// Poll interval in milliseconds
        #[arg(long, default_value_t = 1000)]
        poll_ms: u64,
        /// Timeout in seconds (0 = no timeout)
        #[arg(long, default_value_t = 0)]
        timeout_secs: u64,
    },
}

#[derive(Subcommand)]
enum AccountsCmd {
    /// Install a cookie file (exported from a logged-in browser session)
    Install {
        /// Tracker site (rutracker|rutor|rustorka|nnmclub)
        #[arg(long)]
        site: String,
        /// Netscape-format cookie file to install
        #[arg(long)]
        file: PathBuf,
        /// Daemon state dir (must match the running daemon)
        #[arg(long)]
        state_dir: PathBuf,
    },
    /// List sites with an installed, validated cookie session
    List {
        /// Daemon state dir (must match the running daemon)
        #[arg(long)]
        state_dir: PathBuf,
    },
}

fn resolve_token_file(arg: Option<PathBuf>) -> Result<PathBuf> {
    if let Some(p) = arg {
        return Ok(p);
    }
    if let Ok(p) = std::env::var("FETCHD_TOKEN_FILE")
        && !p.trim().is_empty()
    {
        return Ok(PathBuf::from(p));
    }
    if let Ok(home) = std::env::var("HOME") {
        for rel in ["fetchd/token", ".config/fetchd/token"] {
            let p = PathBuf::from(&home).join(rel);
            if p.is_file() {
                return Ok(p);
            }
        }
    }
    bail!("token file not specified (use --token-file or FETCHD_TOKEN_FILE)")
}

fn resolve_port(arg: u16) -> u16 {
    if arg != 8765 {
        return arg;
    }
    match std::env::var("FETCHD_PORT") {
        Ok(v) => v.parse().unwrap_or(arg),
        Err(_) => arg,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let a = Args::parse();
    let port = resolve_port(a.port);
    let token_file = resolve_token_file(a.token_file)?;
    let t = std::fs::read_to_string(&token_file)
        .with_context(|| format!("read token file {}", token_file.display()))?;
    let c = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let b = format!("http://127.0.0.1:{port}/api/v1");

    if let Command::Wait {
        id,
        poll_ms,
        timeout_secs,
    } = a.command
    {
        uuid::Uuid::parse_str(&id)?;
        let started = std::time::Instant::now();
        loop {
            let r = c
                .get(format!("{b}/jobs/{id}"))
                .bearer_auth(t.trim())
                .send()
                .await?;
            let status = r.status();
            let body: Value = r.json().await?;
            let state = body.get("state").and_then(Value::as_str).unwrap_or("");
            let terminal = matches!(state, "COMPLETED" | "FAILED" | "CANCELLED");
            if terminal || status != reqwest::StatusCode::OK {
                println!("{}", serde_json::to_string_pretty(&body)?);
                ensure!(status.is_success(), "request rejected: {status}");
                ensure!(state == "COMPLETED", "job ended in state {state}");
                return Ok(());
            }
            if timeout_secs > 0 && started.elapsed() >= Duration::from_secs(timeout_secs) {
                println!("{}", serde_json::to_string_pretty(&body)?);
                bail!("wait timeout after {timeout_secs}s (state {state})");
            }
            tokio::time::sleep(Duration::from_millis(poll_ms.max(100))).await;
        }
    }

    // Tracker account commands operate on the local state dir / torrent API.
    if let Command::Accounts(cmd) = a.command {
        match cmd {
            AccountsCmd::Install {
                site,
                file,
                state_dir,
            } => {
                fetchd_core::tracker_accounts::install_cookie_file(&state_dir, &site, &file)?;
                println!("installed tracker account: {site}");
                return Ok(());
            }
            AccountsCmd::List { state_dir } => {
                let sites = fetchd_core::tracker_accounts::installed_sites(&state_dir);
                println!("{}", serde_json::to_string_pretty(&sites)?);
                return Ok(());
            }
        }
    }
    if let Command::Seed { file } = a.command {
        let bytes = std::fs::read(&file)
            .with_context(|| format!("read torrent file {}", file.display()))?;
        let name = file
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| "torrent.bin".to_string());
        let part = reqwest::multipart::Part::bytes(bytes).file_name(name);
        let form = reqwest::multipart::Form::new().part("file", part);
        let r = c
            .post(format!("http://127.0.0.1:{port}/torrent/upload?seed=1"))
            .bearer_auth(t.trim())
            .multipart(form)
            .send()
            .await?;
        let status = r.status();
        let body: Value = r.json().await?;
        println!("{}", serde_json::to_string_pretty(&body)?);
        ensure!(status.is_success(), "request rejected: {status}");
        return Ok(());
    }
    if let Command::Import { site, url } = a.command {
        let r = c
            .post(format!("http://127.0.0.1:{port}/torrent/import"))
            .bearer_auth(t.trim())
            .json(&json!({"site":site,"url":url}))
            .send()
            .await?;
        let status = r.status();
        let body: Value = r.json().await?;
        println!("{}", serde_json::to_string_pretty(&body)?);
        ensure!(status.is_success(), "request rejected: {status}");
        return Ok(());
    }

    let control = |id: String, action: &str, p: Option<i64>| -> Result<reqwest::RequestBuilder> {
        uuid::Uuid::parse_str(&id)?;
        Ok(c.post(format!("{b}/jobs/{id}/control"))
            .json(&json!({"action":action,"priority":p})))
    };
    let r = match a.command {
        Command::Health => c.get(format!("{b}/health")),
        Command::Status => c.get(format!("{b}/status")),
        Command::List => c.get(format!("{b}/jobs")),
        Command::Show { id } => {
            uuid::Uuid::parse_str(&id)?;
            c.get(format!("{b}/jobs/{id}"))
        }
        Command::Add {
            url,
            out,
            sha256,
            size,
            key,
            engine,
        } => c.post(format!("{b}/jobs")).json(&json!({"url":url,"engine":engine,"destination":out,"sha256":sha256,"expected_size":size,"priority":0,"idempotency_key":key})),
        Command::Pause { id } => control(id, "pause", None)?,
        Command::Resume { id } => control(id, "resume", None)?,
        Command::Cancel { id } => control(id, "cancel", None)?,
        Command::Retry { id } => control(id, "retry", None)?,
        Command::Priority { id, value } => control(id, "priority", Some(value))?,
        Command::Wait { .. }
        | Command::Accounts(_)
        | Command::Seed { .. }
        | Command::Import { .. } => unreachable!(),
    };
    let r = r.bearer_auth(t.trim()).send().await?;
    let status = r.status();
    let body: Value = r.json().await?;
    println!("{}", serde_json::to_string_pretty(&body)?);
    ensure!(status.is_success(), "request rejected: {status}");
    Ok(())
}
