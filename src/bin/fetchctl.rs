use anyhow::{Result, ensure};
use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};
#[derive(Parser)]
struct Args {
    #[arg(long, default_value_t = 8765)]
    port: u16,
    #[arg(long)]
    token_file: PathBuf,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Daemon health (liveness + version)
    Health,
    /// Daemon + queue status
    Status,
    List,
    Show {
        id: String,
    },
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
    Pause {
        id: String,
    },
    Resume {
        id: String,
    },
    Cancel {
        id: String,
    },
    Retry {
        id: String,
    },
    Priority {
        id: String,
        value: i64,
    },
}
#[tokio::main]
async fn main() -> Result<()> {
    let a = Args::parse();
    let t = std::fs::read_to_string(a.token_file)?;
    let c = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let b = format!("http://127.0.0.1:{}/api/v1", a.port);
    let control = |id: String, action: &str, p: Option<i64>| -> Result<reqwest::RequestBuilder> {
        uuid::Uuid::parse_str(&id)?;
        Ok(c.post(format!("{b}/jobs/{id}/control"))
            .json(&json!({"action":action,"priority":p})))
    };
    let r=match a.command{Command::Health=>c.get(format!("{b}/health")),Command::Status=>c.get(format!("{b}/status")),Command::List=>c.get(format!("{b}/jobs")),Command::Show{id}=>{uuid::Uuid::parse_str(&id)?;c.get(format!("{b}/jobs/{id}"))},Command::Add{url,out,sha256,size,key,engine}=>c.post(format!("{b}/jobs")).json(&json!({"url":url,"engine":engine,"destination":out,"sha256":sha256,"expected_size":size,"priority":0,"idempotency_key":key})),Command::Pause{id}=>control(id,"pause",None)?,Command::Resume{id}=>control(id,"resume",None)?,Command::Cancel{id}=>control(id,"cancel",None)?,Command::Retry{id}=>control(id,"retry",None)?,Command::Priority{id,value}=>control(id,"priority",Some(value))?};
    let r = r.bearer_auth(t.trim()).send().await?;
    let status = r.status();
    let body: Value = r.json().await?;
    println!("{}", serde_json::to_string_pretty(&body)?);
    ensure!(status.is_success(), "request rejected: {status}");
    Ok(())
}
