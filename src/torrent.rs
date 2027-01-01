use anyhow::{Context, Result};
use librqbit::{AddTorrent, AddTorrentOptions, ManagedTorrent, Session, SessionOptions};
use std::{path::PathBuf, sync::Arc};

/// Shared native BitTorrent session. Its storage root must be dedicated
/// to torrent data, not the published download directory.
pub struct TorrentCore {
    session: Arc<Session>,
    #[cfg(test)]
    initial_test_peers: Vec<std::net::SocketAddr>,
}

impl TorrentCore {
    pub async fn new(root: PathBuf) -> Result<Self> {
        tokio::fs::create_dir_all(&root).await?;
        let session = Session::new_with_opts(
            root,
            SessionOptions {
                dht: None,
                persistence: None,
                ..Default::default()
            },
        )
        .await?;
        Ok(Self {
            session,
            #[cfg(test)]
            initial_test_peers: Vec::new(),
        })
    }

    pub async fn add_magnet(&self, magnet: &str) -> Result<Arc<ManagedTorrent>> {
        anyhow::ensure!(magnet.starts_with("magnet:?"), "expected magnet URI");
        self.add(AddTorrent::Url(magnet.into()), false).await
    }

    pub async fn add_metainfo(&self, data: Vec<u8>) -> Result<Arc<ManagedTorrent>> {
        anyhow::ensure!(data.len() <= 8 * 1024 * 1024, "metainfo too large");
        self.add(AddTorrent::from_bytes(data), false).await
    }

    /// Seed mode: hash-check files already present in the storage root and
    /// seed them (librqbit `overwrite` semantics). Use only for owner-provided
    /// torrent roots; mismatching files are re-downloaded.
    pub async fn add_metainfo_seeding(&self, data: Vec<u8>) -> Result<Arc<ManagedTorrent>> {
        anyhow::ensure!(data.len() <= 8 * 1024 * 1024, "metainfo too large");
        self.add(AddTorrent::from_bytes(data), true).await
    }

    /// Magnet variant of seed mode.
    pub async fn add_magnet_seeding(&self, magnet: &str) -> Result<Arc<ManagedTorrent>> {
        anyhow::ensure!(magnet.starts_with("magnet:?"), "expected magnet URI");
        self.add(AddTorrent::Url(magnet.into()), true).await
    }

    async fn add(&self, source: AddTorrent<'_>, overwrite: bool) -> Result<Arc<ManagedTorrent>> {
        self.session
            .add_torrent(
                source,
                Some(AddTorrentOptions {
                    overwrite,
                    #[cfg(test)]
                    initial_peers: Some(self.initial_test_peers.clone()),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("torrent handle unavailable")
    }

    #[cfg(test)]
    pub(crate) fn with_test_peers(mut self, peers: Vec<std::net::SocketAddr>) -> Self {
        self.initial_test_peers = peers;
        self
    }
    pub async fn remove(&self, handle: &Arc<ManagedTorrent>) -> Result<()> {
        self.session.delete(handle.id().into(), false).await
    }
    pub async fn pause(&self, handle: &Arc<ManagedTorrent>) -> Result<()> {
        self.session.pause(handle).await
    }

    pub async fn resume(&self, handle: &Arc<ManagedTorrent>) -> Result<()> {
        self.session.unpause(handle).await
    }
}
