use fetchd_core::torrent::TorrentCore;
use std::sync::Arc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let addr: std::net::SocketAddr = args.next().expect("listen address").parse()?;
    let root = std::path::PathBuf::from(args.next().expect("torrent root"));
    anyhow::ensure!(root.is_absolute(), "absolute root required");
    let core = Arc::new(TorrentCore::new(root).await?);
    let router = fetchd_core::torrent_http::router(core);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("LAMPA READY: {}", listener.local_addr()?);
    axum::serve(listener, router).await?;
    Ok(())
}
