use anyhow::{Result, ensure};
use clap::Parser;
use fetchd_core::{
    api::{load_api, router},
    daemon::DaemonGuard,
};
use std::path::PathBuf;
#[derive(Parser)]
struct Args {
    #[arg(long)]
    state_dir: PathBuf,
    #[arg(long)]
    root: PathBuf,
    #[arg(long)]
    token_file: PathBuf,
    #[arg(long, default_value_t = 8765)]
    port: u16,
    #[arg(long)]
    experimental: bool,
}
#[tokio::main]
async fn main() -> Result<()> {
    let a = Args::parse();
    ensure!(a.experimental, "experimental only");
    let g = DaemonGuard::acquire(&a.state_dir)?;
    let s = load_api(g.database(), a.root, a.token_file)?;
    let l = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, a.port)).await?;
    println!("API READY: {}", l.local_addr()?);
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    axum::serve(l, router(s))
        .with_graceful_shutdown(async move {
            let _ = term.recv().await;
        })
        .await?;
    drop(g);
    Ok(())
}
