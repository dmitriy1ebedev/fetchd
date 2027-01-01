use anyhow::{Context, Result};
use librqbit::{
    AddTorrent, AddTorrentOptions, DhtSessionConfig, ManagedTorrent, Session, SessionOptions,
};
use std::{path::PathBuf, sync::Arc};

/// Shared native BitTorrent session. Its storage root must be dedicated
/// to torrent data, not the published download directory.
pub struct TorrentCore {
    session: Arc<Session>,
    dht_enabled: bool,
    #[cfg(test)]
    initial_test_peers: Vec<std::net::SocketAddr>,
}

impl TorrentCore {
    /// DHT comes from `FETCHD_ENABLE_DHT` ("0" by default; the Lampa/LAN test
    /// daemon sets it to "1"). Without DHT, magnet-only adds cannot discover
    /// peers, so playback speed stays 0. Tests keep DHT off for hermetic runs.
    pub fn dht_wanted() -> bool {
        std::env::var("FETCHD_ENABLE_DHT")
            .ok()
            .as_deref()
            .unwrap_or_default()
            == "1"
    }

    pub async fn new(root: PathBuf) -> Result<Self> {
        Self::with_dht(root, Self::dht_wanted()).await
    }

    async fn with_dht(root: PathBuf, dht: bool) -> Result<Self> {
        tokio::fs::create_dir_all(&root).await?;
        let dht_enabled = dht;
        let session = Session::new_with_opts(
            root,
            SessionOptions {
                dht: dht.then_some(DhtSessionConfig {
                    bootstrap_addrs: None,
                    port: None,
                    persistence: None,
                }),
                persistence: None,
                ..Default::default()
            },
        )
        .await?;
        Ok(Self {
            session,
            dht_enabled,
            #[cfg(test)]
            initial_test_peers: Vec::new(),
        })
    }

    pub fn dht_enabled(&self) -> bool {
        self.dht_enabled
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Test cores build DHT-off sessions; DHT on/off follows FETCHD_ENABLE_DHT.
    #[tokio::test]
    async fn dht_flag_follows_env() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        // env unset -> DHT off
        unsafe { std::env::remove_var("FETCHD_ENABLE_DHT") };
        assert!(!TorrentCore::dht_wanted());
        let core = TorrentCore::new(tmp.path().join("dht-core")).await?;
        assert!(!core.dht_enabled());
        // env set -> DHT on
        unsafe { std::env::set_var("FETCHD_ENABLE_DHT", "1") };
        assert!(TorrentCore::dht_wanted());
        unsafe { std::env::remove_var("FETCHD_ENABLE_DHT") };
        Ok(())
    }
}
