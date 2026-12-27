use anyhow::{Result, bail, ensure};
use fetchd_core::{api, torrent::TorrentCore};
use std::{os::unix::fs::MetadataExt, path::PathBuf, sync::Arc};

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let addr: std::net::SocketAddr = args.next().expect("listen address").parse()?;
    let root = PathBuf::from(args.next().expect("torrent root"));
    ensure!(root.is_absolute(), "absolute root required");
    let token_file = args
        .next()
        .map(PathBuf::from)
        .or_else(|| std::env::var("FETCHD_TOKEN_FILE").ok().map(PathBuf::from))
        .ok_or_else(|| anyhow::anyhow!("token file required (arg 3 or FETCHD_TOKEN_FILE)"))?;
    let token_hash = api::load_token_hash(token_file)?;
    let lan = std::env::var("FETCHD_ALLOW_LAN").as_deref() == Ok("1");
    if !addr.ip().is_loopback() && !lan {
        bail!("non-loopback listen requires FETCHD_ALLOW_LAN=1 (auth remains mandatory)");
    }
    let meta = std::fs::symlink_metadata(&root)?;
    ensure!(
        meta.is_dir()
            && !meta.file_type().is_symlink()
            && meta.mode() & 0o077 == 0
            && meta.uid() == rustix::process::geteuid().as_raw(),
        "torrent root must be private and user-owned"
    );
    let core = Arc::new(TorrentCore::new(root).await?);
    let router = fetchd_core::torrent_http::router(core, token_hash);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("LAMPA READY: {}", listener.local_addr()?);
    axum::serve(listener, router).await?;
    Ok(())
}
