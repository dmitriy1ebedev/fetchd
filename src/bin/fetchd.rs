use anyhow::{Result, ensure};
use clap::Parser;
use fetchd_core::{
    daemon::{DaemonConfig, DaemonGuard},
    scheduler::run_scheduler,
};
use std::path::PathBuf;
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::watch,
};

#[derive(Parser)]
#[command(version, about = "fetchd native download daemon")]
struct Cli {
    #[arg(long)]
    state_dir: PathBuf,
    #[arg(long)]
    config: Option<PathBuf>,
    #[arg(long)]
    check: bool,
    #[arg(long, requires = "token_file")]
    root: Option<PathBuf>,
    #[arg(long, requires = "root")]
    token_file: Option<PathBuf>,
    #[arg(long, default_value_t = 8765)]
    port: u16,
    #[arg(long)]
    experimental: bool,
}
#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_target(false)
        .with_ansi(false)
        .init();
    let cli = Cli::parse();
    let config = match cli.config {
        Some(path) => DaemonConfig::load(&path)?,
        None => DaemonConfig::default(),
    };
    config.validate()?;
    let guard = DaemonGuard::acquire(&cli.state_dir)?;
    if cli.check {
        println!("CONFIG AND SINGLETON: PASS");
        return Ok(());
    }
    ensure!(
        cli.experimental,
        "daemon execution requires explicit --experimental until production acceptance"
    );
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let (tx, rx) = watch::channel(false);
    let listener = tokio::spawn(async move {
        tokio::select! { _=term.recv()=>{},_=interrupt.recv()=>{} }
        let _ = tx.send(true);
    });
    let result = if let (Some(root), Some(token_file)) = (cli.root, cli.token_file) {
        let api = fetchd_core::api::load_api(guard.database(), root, token_file)?;
        let socket =
            tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, cli.port)).await?;
        println!("API READY: {}", socket.local_addr()?);
        let mut api_rx = rx.clone();
        let server = async move {
            axum::serve(socket, fetchd_core::api::router(api))
                .with_graceful_shutdown(async move {
                    let _ = api_rx.wait_for(|v| *v).await;
                })
                .await
        };
        let scheduler = run_scheduler(guard, config, rx);
        tokio::pin!(server);
        tokio::pin!(scheduler);
        tokio::select! {
            result=&mut scheduler=>result,
            result=&mut server=>{
                result?;
                scheduler.await
            }
        }
    } else {
        run_scheduler(guard, config, rx).await
    };
    listener.abort();
    println!("SCHEDULER REPORT: {:?}", result?);
    println!("=== DAEMON STOPPED ===");
    Ok(())
}
