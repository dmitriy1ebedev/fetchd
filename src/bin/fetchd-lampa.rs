use fetchd_core::torrent::TorrentCore;
use std::sync::Arc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let addr: std::net::SocketAddr = args.next().expect("listen address").parse()?;
    let root = std::path::PathBuf::from(args.next().expect("torrent root"));
    anyhow::ensure!(root.is_absolute(), "absolute root required");
    // Fail closed: the standalone listener must reuse the secure token-file
    // loader (private, single-link, owner-only) and the auth-protected router.
    // No unauthenticated variant is exposed.
    let token_file = std::path::PathBuf::from(
        args.next()
            .expect("token file (64 hex characters, private permissions)"),
    );
    let token_hash = fetchd_core::api::load_token_hash(token_file)?;
    let root = fetchd_core::api::private_root(root)?;
    let core = Arc::new(TorrentCore::new(root).await?);
    let router = fetchd_core::torrent_http::router_with_auth(
        core,
        fetchd_core::torrent_http::TorrentAuth { token_hash },
    );
    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("LAMPA READY: {}", listener.local_addr()?);
    axum::serve(listener, router).await?;
    Ok(())
}
