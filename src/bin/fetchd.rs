use anyhow::{Context, Result, ensure};
use clap::Parser;
use fetchd_core::{
    daemon::{DaemonConfig, DaemonGuard},
    scheduler::run_scheduler_observed,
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
    #[arg(long, requires_all = ["root", "token_file"])]
    torrent_root: Option<PathBuf>,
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
    let (config, revision) = match &cli.config {
        Some(path) => fetchd_core::native_config::load_runtime(path)?,
        None => (DaemonConfig::default(), "builtin-default".to_string()),
    };
    let (active_tx, active_rx) = watch::channel(revision);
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
    let mut hup = signal(SignalKind::hangup())?;
    let (reload_tx, reload_rx) = watch::channel(None);
    let runtime = fetchd_core::api::RuntimeConfig {
        path: cli.config.clone(),
        reload: reload_tx.clone(),
        active: active_rx,
    };
    let reload_path = cli.config.clone();
    let reload_listener = tokio::spawn(async move {
        while hup.recv().await.is_some() {
            let Some(path) = reload_path.clone() else {
                tracing::warn!("config reload rejected: no explicit config file");
                continue;
            };
            match tokio::task::spawn_blocking(move || {
                fetchd_core::native_config::load_runtime(&path)
            })
            .await
            {
                Ok(Ok(update)) => {
                    if reload_tx.send(Some(update)).is_err() {
                        break;
                    }
                }
                _ => tracing::warn!("config reload rejected: invalid or unsafe configuration"),
            }
        }
    });

    let listener = tokio::spawn(async move {
        tokio::select! { _=term.recv()=>{},_=interrupt.recv()=>{} }
        let _ = tx.send(true);
    });
    let result = if let (Some(root), Some(token_file)) = (cli.root, cli.token_file) {
        let api = fetchd_core::api::load_api(guard.database(), root.clone(), token_file)?;
        let token_hash = api.token_hash;
        let mut routes = fetchd_core::api::router_runtime(api, runtime);
        if let Some(torrent_root) = cli.torrent_root {
            ensure!(torrent_root.is_absolute(), "torrent root must be absolute");
            let canonical = std::fs::canonicalize(&torrent_root)?;
            let metadata = std::fs::symlink_metadata(&torrent_root)?;
            use std::os::unix::fs::MetadataExt;
            ensure!(
                metadata.is_dir()
                    && !metadata.file_type().is_symlink()
                    && metadata.mode() & 0o077 == 0
                    && metadata.uid() == rustix::process::geteuid().as_raw(),
                "torrent root must be private"
            );
            ensure!(
                !canonical.starts_with(guard.state_dir())
                    && !guard.state_dir().starts_with(&canonical),
                "torrent root overlaps daemon state"
            );
            let published = std::fs::canonicalize(&root)?;
            ensure!(
                !canonical.starts_with(&published) && !published.starts_with(&canonical),
                "torrent root overlaps downloads"
            );
            let core =
                std::sync::Arc::new(fetchd_core::torrent::TorrentCore::new(canonical).await?);
            routes = routes.merge(fetchd_core::torrent_http::router_with_state_dir(
                core,
                token_hash,
                Some(cli.state_dir.clone()),
            ));
        }

        let bind: std::net::IpAddr = match std::env::var("FETCHD_BIND_ADDR") {
            Ok(v) => v
                .parse()
                .with_context(|| format!("invalid FETCHD_BIND_ADDR: {v}"))?,
            Err(_) => std::net::Ipv4Addr::LOCALHOST.into(),
        };
        let socket = tokio::net::TcpListener::bind((bind, cli.port)).await?;
        println!("API READY: {}", socket.local_addr()?);
        let mut api_rx = rx.clone();
        let server = async move {
            axum::serve(socket, routes)
                .with_graceful_shutdown(async move {
                    let _ = api_rx.wait_for(|v| *v).await;
                })
                .await
        };
        let scheduler = run_scheduler_observed(guard, config, rx, reload_rx, active_tx);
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
        run_scheduler_observed(guard, config, rx, reload_rx, active_tx).await
    };
    listener.abort();
    reload_listener.abort();
    println!("SCHEDULER REPORT: {:?}", result?);
    println!("=== DAEMON STOPPED ===");
    Ok(())
}
