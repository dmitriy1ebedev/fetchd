use std::{
    collections::VecDeque,
    io::SeekFrom,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    task::{Poll, Waker},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::Context;
use dashmap::DashMap;

use librqbit_core::lengths::{CurrentPiece, Lengths, ValidPieceIndex};
use tokio::{
    io::{AsyncRead, AsyncSeek},
    sync::OwnedSemaphorePermit,
};
use tracing::{debug, trace};

use crate::{ManagedTorrent, file_info::FileInfo, storage::TorrentStorage};

use super::{ManagedTorrentHandle, TorrentMetadata};

type StreamId = usize;

// 32 mb lookahead by default.
const PER_STREAM_BUF_DEFAULT: u64 = 32 * 1024 * 1024;
const READ_AHEAD_MIN: u64 = 1024 * 1024;
const READ_AHEAD_MAX: u64 = 128 * 1024 * 1024;

// Minimum interval between stall-driven peer wakeups; prevents reconnect storms.
const STALL_WAKE_MIN_INTERVAL_MS: u64 = 2_000;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn validate_read_ahead(bytes: u64) -> anyhow::Result<()> {
    anyhow::ensure!(
        (READ_AHEAD_MIN..=READ_AHEAD_MAX).contains(&bytes),
        "read-ahead must be between 1 and 128 MiB"
    );
    Ok(())
}

struct StreamState {
    file_id: usize,
    file_len: u64,
    file_abs_offset: u64,
    position: u64,
    waker: Option<Waker>,
    read_ahead_bytes: u64,
}

impl StreamState {
    fn current_piece(&self, lengths: &Lengths) -> Option<CurrentPiece> {
        lengths.compute_current_piece(self.position, self.file_abs_offset)
    }

    fn queue<'a>(&self, lengths: &'a Lengths) -> impl Iterator<Item = ValidPieceIndex> + use<'a> {
        let start = self.file_abs_offset + self.position;
        let end = start
            .saturating_add(self.read_ahead_bytes)
            .min(self.file_abs_offset.saturating_add(self.file_len));
        let dpl = lengths.default_piece_length();
        let start_id = (start / dpl as u64).try_into().unwrap();
        let end_id = end.div_ceil(dpl as u64).try_into().unwrap();
        (start_id..end_id).filter_map(|i| lengths.validate_piece_index(i))
    }
}

#[derive(Default)]
pub(crate) struct TorrentStreams {
    pub(crate) demand_changed: tokio::sync::Notify,
    /// Notified when an active stream stalls on a missing piece; wakes peers
    /// waiting out their backoff so they can retry instead of sleeping for up
    /// to an hour while the player waits.
    pub(crate) stall_changed: tokio::sync::Notify,
    last_stall_wake_ms: AtomicU64,
    next_stream_id: AtomicUsize,
    streams: DashMap<StreamId, StreamState>,
}

impl TorrentStreams {
    /// Signal a stalled stream. Throttled so poll storms cannot turn into a
    /// peer reconnect storm.
    pub(crate) fn notify_stall(&self) {
        let now = now_ms();
        let last = self.last_stall_wake_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) < STALL_WAKE_MIN_INTERVAL_MS {
            return;
        }
        if self
            .last_stall_wake_ms
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            self.stall_changed.notify_waiters();
        }
    }

    fn next_id(&self) -> usize {
        self.next_stream_id.fetch_add(1, Ordering::Relaxed)
    }

    fn register_waker(&self, stream_id: StreamId, waker: Waker) {
        if let Some(mut s) = self.streams.get_mut(&stream_id) {
            let vm = s.value_mut();
            vm.waker = Some(waker);
        }
    }

    /// Inclusive piece-index band covering all active reader windows,
    /// extended forward so background traffic converges on what the player
    /// will need next (TorrServer-style priority ladder: cache.go
    /// setLoadPriority/clearPriority). `None` when no stream is active.
    pub(crate) fn stream_band(
        &self,
        lengths: &Lengths,
    ) -> Option<(ValidPieceIndex, ValidPieceIndex)> {
        // Forward extent per stream: the read-ahead window times this factor,
        // so the background fills the ground the reader is about to cover.
        const FORWARD_EXTENT: u64 = 8;
        let dpl = u64::from(lengths.default_piece_length());
        let mut min_start: Option<u32> = None;
        let mut max_end: Option<u32> = None;
        for s in self.streams.iter() {
            let pieces: Vec<_> = s.queue(lengths).collect();
            let (Some(first), Some(last)) = (pieces.first(), pieces.last()) else {
                continue;
            };
            min_start = Some(min_start.map_or(first.get(), |m| m.min(first.get())));
            let start_byte = s.file_abs_offset + s.position;
            let extent = s.read_ahead_bytes.saturating_mul(FORWARD_EXTENT);
            let end_byte = start_byte
                .saturating_add(extent)
                .min(s.file_abs_offset + s.file_len);
            let end_piece: u32 = u32::try_from(end_byte / dpl).unwrap_or(u32::MAX);
            let end_piece = end_piece.max(last.get());
            max_end = Some(max_end.map_or(end_piece, |m| m.max(end_piece)));
        }
        let (min_start, max_end) = (min_start?, max_end?);
        let start = lengths.validate_piece_index(min_start)?;
        let end = lengths.validate_piece_index(max_end)?;
        Some((start, end))
    }

    // Interleave 1st, 2nd etc pieces from each active stream in turn until they get 1/10th of the file .
    pub(crate) fn iter_next_pieces<'a>(
        &'a self,
        lengths: &'a Lengths,
    ) -> impl Iterator<Item = ValidPieceIndex> + 'a {
        struct Interleave<I> {
            all: VecDeque<I>,
        }

        impl<I: Iterator<Item = ValidPieceIndex>> Iterator for Interleave<I> {
            type Item = ValidPieceIndex;

            fn next(&mut self) -> Option<Self::Item> {
                while let Some(mut it) = self.all.pop_front() {
                    if let Some(piece) = it.next() {
                        self.all.push_back(it);
                        return Some(piece);
                    }
                }
                None
            }
        }

        let mut all: Vec<_> = self.streams.iter().map(|s| s.queue(lengths)).collect();

        // Shuffle to decrease determinism and make queueing fairer.
        use rand::seq::SliceRandom;
        all.shuffle(&mut rand::rng());

        Interleave { all: all.into() }
    }

    pub(crate) fn wake_streams_on_piece_completed(
        &self,
        piece_id: ValidPieceIndex,
        lengths: &Lengths,
    ) {
        for mut w in self.streams.iter_mut() {
            if w.value().current_piece(lengths).map(|p| p.id) == Some(piece_id)
                && let Some(waker) = w.value_mut().waker.take()
            {
                debug!(
                    stream_id = *w.key(),
                    piece_id = piece_id.get(),
                    "waking stream"
                );
                waker.wake();
            }
        }
    }

    fn drop_stream(&self, stream_id: StreamId) -> Option<StreamState> {
        debug!(stream_id, "dropping stream");
        let removed = self.streams.remove(&stream_id).map(|s| s.1);
        self.demand_changed.notify_waiters();
        removed
    }

    pub(crate) fn streamed_file_ids(&self) -> impl Iterator<Item = usize> + '_ {
        self.streams.iter().map(|s| s.value().file_id)
    }
}

pub struct FileStream {
    torrent: ManagedTorrentHandle,
    metadata: Arc<TorrentMetadata>,
    streams: Arc<TorrentStreams>,
    stream_id: usize,
    file_id: usize,
    position: u64,

    // file params
    file_len: u64,
    file_torrent_abs_offset: u64,

    _blocking_permit: OwnedSemaphorePermit,
}

macro_rules! map_io_err {
    ($e:expr) => {
        $e.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
    };
}

macro_rules! poll_try_io {
    ($e:expr) => {{
        let e = map_io_err!($e);
        match e {
            Ok(r) => r,
            Err(e) => {
                debug!("stream error {e:#}");
                return Poll::Ready(Err(e));
            }
        }
    }};
}

impl AsyncRead for FileStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        tbuf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        // if the file is over, return 0
        if self.position == self.file_len {
            debug!(
                stream_id = self.stream_id,
                file_id = self.file_id,
                "stream completed, EOF"
            );
            return Poll::Ready(Ok(()));
        }

        let current = poll_try_io!(
            self.metadata
                .lengths()
                .compute_current_piece(self.position, self.file_torrent_abs_offset)
                .context("invalid position")
        );

        // if the piece is not there, register to wake when it is
        // check if we have the piece for real
        let have = poll_try_io!(self.torrent.with_chunk_tracker(|ct| {
            let have = ct.get_have_pieces().as_slice()[current.id.get() as usize];
            if !have {
                self.streams
                    .register_waker(self.stream_id, cx.waker().clone());
            }
            have
        }));
        if !have {
            // A stream is blocked on this piece: wake peers sleeping in backoff
            // so one holding the piece can retry sooner.
            self.streams.notify_stall();
            debug!(stream_id = self.stream_id, file_id = self.file_id, piece_id = %current.id, "poll pending, not have");
            return Poll::Pending;
        }

        // actually stream the piece
        let buf = tbuf.initialize_unfilled();
        let file_remaining = self.file_len - self.position;
        let bytes_to_read: usize = poll_try_io!(
            (buf.len() as u64)
                .min(current.piece_remaining as u64)
                .min(file_remaining)
                .try_into()
        );

        let buf = &mut buf[..bytes_to_read];

        let start = Instant::now();
        poll_try_io!(poll_try_io!(self.torrent.shared.spawner.block_in_place(
            || {
                self.torrent.with_storage_and_file(
                    self.file_id,
                    |files, _fi| {
                        files.pread_exact(self.file_id, self.position, buf)?;
                        Ok::<_, anyhow::Error>(())
                    },
                    &self.metadata,
                )
            }
        )));

        trace!(
            buflen = buf.len(),
            stream_id = self.stream_id,
            file_id = self.file_id,
            read_time = ?start.elapsed(),
            "will write bytes"
        );

        self.as_mut().advance(bytes_to_read as u64);
        tbuf.advance(bytes_to_read);

        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for FileStream {
    fn start_seek(
        mut self: std::pin::Pin<&mut Self>,
        position: std::io::SeekFrom,
    ) -> std::io::Result<()> {
        let end_i64 = map_io_err!(TryInto::<i64>::try_into(self.file_len))?;
        let new_pos: i64 = match position {
            SeekFrom::Start(s) => map_io_err!(s.try_into())?,
            SeekFrom::End(e) => map_io_err!(TryInto::<i64>::try_into(self.file_len))? + e,
            SeekFrom::Current(o) => map_io_err!(TryInto::<i64>::try_into(self.position))? + o,
        };

        if new_pos < 0 || new_pos > end_i64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                anyhow::anyhow!("invalid seek"),
            ));
        }

        self.as_mut().set_position(map_io_err!(new_pos.try_into())?);
        debug!(stream_id = self.stream_id, position = self.position, "seek");
        Ok(())
    }

    fn poll_complete(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<u64>> {
        Poll::Ready(Ok(self.position))
    }
}

impl Drop for FileStream {
    fn drop(&mut self) {
        self.streams.drop_stream(self.stream_id);
    }
}

impl ManagedTorrent {
    fn with_storage_and_file<F, R>(
        &self,
        file_id: usize,
        f: F,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<R>
    where
        F: FnOnce(&dyn TorrentStorage, &FileInfo) -> R,
    {
        self.with_state(|s| {
            let files = match s {
                crate::ManagedTorrentState::Paused(p) => &*p.files,
                crate::ManagedTorrentState::Live(l) => &*l.files,
                s => anyhow::bail!("with_storage_and_file: invalid state: {}", s.name()),
            };
            let fi = metadata.file_infos.get(file_id).context("invalid file")?;
            Ok(f(files, fi))
        })
    }

    fn streams(&self) -> anyhow::Result<Arc<TorrentStreams>> {
        self.with_state(|s| match s {
            crate::ManagedTorrentState::Paused(p) => Ok(p.streams.clone()),
            crate::ManagedTorrentState::Live(l) => Ok(l.streams.clone()),
            s => anyhow::bail!("streams: invalid state {}", s.name()),
        })
    }

    fn maybe_reconnect_needed_peers_for_file(&self, file_id: usize) -> bool {
        // If we have the full file, don't bother.
        if self.is_file_finished(file_id) {
            return false;
        }
        self.with_state(|state| {
            if let crate::ManagedTorrentState::Live(l) = &state {
                l.reconnect_all_not_needed_peers();
            }
        });
        true
    }

    fn is_file_finished(&self, file_id: usize) -> bool {
        let metadata = self.metadata.load();
        let metadata = match metadata.as_ref() {
            Some(r) => r,
            None => return false,
        };
        // TODO: would be nice to remove locking
        self.with_chunk_tracker(|ct| ct.is_file_finished(&metadata.file_infos[file_id]))
            .unwrap_or(false)
    }

    pub async fn stream(self: Arc<Self>, file_id: usize) -> anyhow::Result<FileStream> {
        self.stream_with_read_ahead(file_id, PER_STREAM_BUF_DEFAULT)
            .await
    }

    pub async fn stream_with_read_ahead(
        self: Arc<Self>,
        file_id: usize,
        read_ahead_bytes: u64,
    ) -> anyhow::Result<FileStream> {
        self.stream_with_read_ahead_at(file_id, 0, read_ahead_bytes)
            .await
    }

    /// Seek-aware variant: the stream is registered at `start_position`
    /// instead of 0, so librqbit downloads the pieces around the requested
    /// range first. The returned reader is already positioned at `start_position`.
    pub async fn stream_with_read_ahead_at(
        self: Arc<Self>,
        file_id: usize,
        start_position: u64,
        read_ahead_bytes: u64,
    ) -> anyhow::Result<FileStream> {
        validate_read_ahead(read_ahead_bytes)?;

        // Streams need live or paused state, so wait out the initial check
        // of existing data instead of failing while it runs.
        self.wait_until_initialized().await?;
        let metadata = self
            .metadata
            .load_full()
            .context("torrent metadata is not resolved")?;
        let (fd_len, fd_offset) = self.with_storage_and_file(
            file_id,
            |_fd, fi| (fi.len, fi.offset_in_torrent),
            &metadata,
        )?;
        anyhow::ensure!(
            start_position <= fd_len,
            "start position beyond file length"
        );
        let streams = self.streams()?;
        let blocking_permit = self.shared().spawner.semaphore().acquire_owned().await?;
        let s = FileStream {
            stream_id: streams.next_id(),
            streams: streams.clone(),
            file_id,
            position: start_position,

            file_len: fd_len,
            file_torrent_abs_offset: fd_offset,
            _blocking_permit: blocking_permit,
            torrent: self,
            metadata,
        };
        s.torrent.maybe_reconnect_needed_peers_for_file(file_id);
        streams.streams.insert(
            s.stream_id,
            StreamState {
                file_id,
                position: start_position,
                waker: None,
                read_ahead_bytes,
                file_len: fd_len,
                file_abs_offset: fd_offset,
            },
        );

        debug!(
            stream_id = s.stream_id,
            file_id,
            position = start_position,
            "started stream at position"
        );

        streams.demand_changed.notify_waiters();
        Ok(s)
    }
}

impl FileStream {
    pub fn read_ahead_bytes(&self) -> u64 {
        self.streams
            .streams
            .get(&self.stream_id)
            .map(|s| s.read_ahead_bytes)
            .unwrap_or(PER_STREAM_BUF_DEFAULT)
    }

    pub fn set_read_ahead_bytes(&mut self, bytes: u64) -> anyhow::Result<()> {
        validate_read_ahead(bytes)?;
        let mut state = self
            .streams
            .streams
            .get_mut(&self.stream_id)
            .context("stream is not registered")?;
        let changed = state.read_ahead_bytes != bytes;
        state.read_ahead_bytes = bytes;
        drop(state);
        if changed {
            self.streams.demand_changed.notify_waiters();
        }
        Ok(())
    }

    pub fn position(&self) -> u64 {
        self.position
    }

    fn advance(&mut self, diff: u64) {
        self.set_position(self.position + diff)
    }

    fn set_position(&mut self, new_pos: u64) {
        self.position = new_pos;
        self.streams
            .streams
            .get_mut(&self.stream_id)
            .unwrap()
            .value_mut()
            .position = new_pos;
        self.streams.demand_changed.notify_waiters();
    }

    pub fn len(&self) -> u64 {
        self.file_len
    }
}

#[cfg(test)]
mod stall_wake_tests {
    use super::*;

    fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }

    // A stalled stream must be able to wake peers waiting out their backoff,
    // so a missing piece held by a sleeping peer does not stall playback.
    #[tokio::test]
    async fn notify_stall_wakes_registered_waiters() {
        let ts = TorrentStreams::default();
        let notified = ts.stall_changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        ts.notify_stall();

        tokio::time::timeout(std::time::Duration::from_secs(1), &mut notified)
            .await
            .expect("stall notify must wake the waiter");
    }

    // Rapid stall notifications must be throttled: repeated wakes would turn
    // dead peers into a reconnect storm.
    #[tokio::test]
    async fn notify_stall_is_throttled() {
        let ts = TorrentStreams::default();
        ts.notify_stall();

        let notified = ts.stall_changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        // Second call inside the throttle window must not wake anyone.
        ts.notify_stall();
        let res = tokio::time::timeout(std::time::Duration::from_millis(200), &mut notified).await;
        assert!(
            res.is_err(),
            "stall notify must be throttled inside the window"
        );

        // After the window expires, notify works again.
        ts.last_stall_wake_ms
            .store(now_ms() - 10_000, Ordering::Relaxed);
        ts.notify_stall();
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut notified)
            .await
            .expect("stall notify must wake after the throttle window");
    }
}
