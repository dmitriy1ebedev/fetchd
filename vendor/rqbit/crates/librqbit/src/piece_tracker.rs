//! Coordinates piece download state by wrapping ChunkTracker with inflight piece tracking.
//!
//! This module provides the [`PieceTracker`] type which encapsulates the relationship between
//! queued pieces (in ChunkTracker) and in-flight pieces (being downloaded by a peer).
//!
//! The key invariant maintained is: a piece is in exactly one state at any time:
//! - HAVE (completed)
//! - QUEUED (available to download)
//! - IN_FLIGHT (currently being downloaded)
//! - NOT_NEEDED (not selected for download)

use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

use buffers::ByteBuf;
use librqbit_core::lengths::ValidPieceIndex;
use peer_binary_protocol::Piece;

use crate::{
    chunk_tracker::{ChunkMarkingResult, ChunkTracker},
    file_info::FileInfo,
    type_aliases::{FileInfos, FilePriorities, PeerHandle},
};

/// How many of the next pieces a stream needs count as urgent: they may be
/// requested from several peers at once (port of ikatson/rqbit#696).
pub const URGENT_PIECES: usize = 4;

/// Peers that may download an urgent piece besides its owner.
pub const MAX_HELPERS: usize = 2;

/// A peer joins an urgent piece once it has been in flight as long as the
/// peer needs on average for a whole piece, and at most this long.
pub const HELP_AFTER_MAX: Duration = Duration::from_secs(1);

/// Tracks a piece currently being downloaded.
#[derive(Debug, Clone)]
pub struct InflightPiece {
    pub generation: u64,
    pub peer: PeerHandle,
    /// Other peers downloading the same (urgent) piece. Chunks from them
    /// count too; whoever completes the piece first finishes it.
    pub helpers: Vec<PeerHandle>,
    pub started: Instant,
}

impl InflightPiece {
    /// The owner or a helper.
    pub fn is_downloaded_by(&self, peer: PeerHandle) -> bool {
        self.peer == peer || self.helpers.contains(&peer)
    }
}

/// Result of attempting to acquire a piece.
#[derive(Debug)]
pub enum AcquireResult {
    /// A new piece was reserved from the queue.
    Reserved(ValidPieceIndex),
    /// A piece was stolen from a slower peer.
    Stolen {
        piece: ValidPieceIndex,
        from_peer: PeerHandle,
    },
    /// The peer joins the download of an urgent piece as a helper.
    Helping(ValidPieceIndex),
    /// No pieces are available for this peer.
    NoneAvailable,
}

/// Parameters for acquiring a piece.
pub struct AcquireRequest<'a, I, P, S>
where
    I: Iterator<Item = ValidPieceIndex>,
    P: Fn(ValidPieceIndex) -> bool,
    S: Fn(ValidPieceIndex) -> bool,
{
    /// The peer requesting a piece.
    pub peer: PeerHandle,
    /// The peer's average piece download time (for steal calculations).
    pub peer_avg_time: Option<Duration>,
    /// Priority pieces to check first (e.g., for streaming).
    pub priority_pieces: I,
    /// Inclusive piece-index band around active reader positions. Background
    /// peers prefer queued pieces inside this band so bulk traffic converges
    /// on what the player needs next (TorrServer-style priority ladder).
    /// `None` when no stream is active.
    pub band: Option<(ValidPieceIndex, ValidPieceIndex)>,
    /// File download priority ordering.
    pub file_priorities: &'a FilePriorities,
    /// File metadata for iterating pieces.
    pub file_infos: &'a FileInfos,
    /// Returns true if the peer has the given piece.
    pub peer_has_piece: P,
    /// Returns true if the piece can be stolen (e.g., not locked for writing).
    pub can_steal: S,
}

/// Coordinates piece download state.
///
/// Wraps a [`ChunkTracker`] with tracking of which pieces are currently being downloaded
/// (in-flight) and by which peer. This ensures that:
///
/// - A piece is only assigned to one peer at a time (unless stolen)
/// - Pieces are properly requeued when a peer dies
/// - State transitions maintain invariants
pub struct PieceTracker {
    chunks: ChunkTracker,
    inflight: HashMap<ValidPieceIndex, InflightPiece>,
    /// Owner optimization 2027-01-02: while a reader is active, at most this
    /// many outside-band (background) pieces may be in flight at once. Bulk
    /// downloads then drip instead of saturating peers and bandwidth while
    /// the stream is served. `None` = unlimited (default).
    background_inflight_cap: Option<usize>,
}

impl PieceTracker {
    // === CONSTRUCTION ===

    /// Create a new PieceTracker wrapping the given ChunkTracker.
    pub fn new(chunks: ChunkTracker) -> Self {
        Self {
            chunks,
            inflight: HashMap::new(),
            background_inflight_cap: None,
        }
    }

    /// Cap concurrent background (outside-band) pieces while a reader is
    /// active. `None` removes the cap (unlimited background downloads).
    pub fn set_background_inflight_cap(&mut self, cap: Option<usize>) {
        self.background_inflight_cap = cap;
    }

    /// Read-only access to the underlying ChunkTracker.
    pub fn chunks(&self) -> &ChunkTracker {
        &self.chunks
    }

    /// Consume the PieceTracker, requeuing any in-flight pieces.
    ///
    /// This is used when pausing a torrent - any pieces that were being downloaded
    /// need to be put back in the queue so they can be re-downloaded on resume.
    pub fn into_chunks(mut self) -> ChunkTracker {
        // Requeue all in-flight pieces so they'll be re-downloaded on resume
        for piece in self.inflight.into_keys() {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        self.chunks
    }

    // === PIECE ACQUISITION ===

    /// Attempt to acquire a piece for the requesting peer.
    ///
    /// The acquisition strategy is:
    /// 1. Try to steal a piece from a peer that's 10x slower
    /// 2. Try to reserve a piece from the queue (priority pieces first)
    /// 3. Try to steal a piece from a peer that's 3x slower
    ///
    /// If `Stolen` is returned, the caller MUST call `peers.on_steal()` to notify
    /// the old peer and update counters.
    #[cfg(test)]
    pub fn acquire_piece<I, P, S>(&mut self, req: AcquireRequest<I, P, S>) -> AcquireResult
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        self.acquire_piece_with_background(req, true)
    }

    /// Reserve streaming pieces, optionally allowing ordinary background work.
    pub fn acquire_piece_with_background<I, P, S>(
        &mut self,
        mut req: AcquireRequest<I, P, S>,
        allow_background: bool,
    ) -> AcquireResult
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        if !allow_background {
            if let Some(result) = self.try_help_or_reserve(&mut req) {
                return result;
            }
            return AcquireResult::NoneAvailable;
        }

        // 1. Try steal with 10x threshold (very slow peer)
        if let Some(result) = self.try_steal(&req, 10.0) {
            return result;
        }

        // 2. Try reserve from priority_pieces then queued pieces
        // First check priority pieces that aren't already downloaded or in-flight
        if let Some(result) = self.try_help_or_reserve(&mut req) {
            return result;
        }

        // Then check naturally ordered queued pieces
        // Note: iter_queued_pieces only returns pieces in queue_pieces (not in-flight)
        let queued: Vec<_> = self
            .chunks
            .iter_queued_pieces(req.file_priorities, req.file_infos)
            .collect();

        // Band pass: while a reader is active, prefer queued pieces near the
        // playback position (TorrServer ladder: pieces outside the reader
        // windows are lowest priority). Without this, background traffic runs
        // to the far end of the file and the reader starves (owner bug
        // 2027-01-02: 7-17 s/MiB stream reads on a cold multi-file pack).
        if let Some((band_start, band_end)) = req.band {
            let (lo, hi) = (band_start.get(), band_end.get());
            for piece in &queued {
                if piece.get() >= lo && piece.get() <= hi && (req.peer_has_piece)(*piece) {
                    return self.reserve_piece(*piece, req.peer);
                }
            }

            // Background throttle: once the band is exhausted, refuse new
            // outside-band reservations while the cap of concurrent background
            // pieces is reached. The peer simply waits; completing pieces free
            // slots. Stream/band pieces above are never gated.
            if let Some(cap) = self.background_inflight_cap {
                let bg_inflight = self
                    .inflight
                    .keys()
                    .filter(|p| p.get() < lo || p.get() > hi)
                    .count();
                if bg_inflight >= cap {
                    return AcquireResult::NoneAvailable;
                }
            }
        }

        for piece in queued {
            if (req.peer_has_piece)(piece) {
                return self.reserve_piece(piece, req.peer);
            }
        }

        // 3. Try steal with 3x threshold (moderately slow peer)
        if let Some(result) = self.try_steal(&req, 3.0) {
            return result;
        }

        AcquireResult::NoneAvailable
    }

    /// Walk the priority pieces in order: reserve the first free one, or
    /// help with one of the first [`URGENT_PIECES`] if it is taking long.
    ///
    /// Port of ikatson/rqbit#696: a single slow peer otherwise holds back
    /// the stream (head-of-line blocking); helpers race the owner for the
    /// pieces the reader needs next.
    fn try_help_or_reserve<I, P, S>(
        &mut self,
        req: &mut AcquireRequest<I, P, S>,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let help_after = req
            .peer_avg_time
            .unwrap_or(Duration::ZERO)
            .min(HELP_AFTER_MAX);
        let mut needed = 0;
        for piece in &mut req.priority_pieces {
            if self.chunks.is_piece_have(piece) {
                continue;
            }
            let urgent = needed < URGENT_PIECES;
            needed += 1;
            if !(req.peer_has_piece)(piece) {
                continue;
            }
            match self.inflight.get_mut(&piece) {
                None => return Some(self.reserve_piece(piece, req.peer)),
                Some(info)
                    if urgent
                        && !info.is_downloaded_by(req.peer)
                        && info.helpers.len() < MAX_HELPERS
                        && info.started.elapsed() >= help_after =>
                {
                    info.helpers.push(req.peer);
                    return Some(AcquireResult::Helping(piece));
                }
                Some(_) => {}
            }
        }
        None
    }

    /// Reserve a piece: remove from queue, add to inflight.
    fn allocate_generation() -> u64 {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        NEXT.try_update(
            std::sync::atomic::Ordering::Relaxed,
            std::sync::atomic::Ordering::Relaxed,
            |n| n.checked_add(1),
        )
        .expect("reservation generation exhausted")
    }

    fn reserve_piece(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> AcquireResult {
        let generation = Self::allocate_generation();
        self.chunks.reserve_needed_piece(piece);
        self.inflight.insert(
            piece,
            InflightPiece {
                peer,
                helpers: Vec::new(),
                started: Instant::now(),
                generation,
            },
        );
        AcquireResult::Reserved(piece)
    }

    /// Try to steal a piece from a slower peer.
    fn try_steal<I, P, S>(
        &mut self,
        req: &AcquireRequest<I, P, S>,
        threshold: f64,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let my_avg = req.peer_avg_time?;
        let min_elapsed = Duration::from_secs_f64(my_avg.as_secs_f64() * threshold);

        // Find the slowest piece from another peer that exceeds threshold
        // and that the stealing peer actually has (can download)
        let (piece, old_peer, _) = self
            .inflight
            .iter()
            .filter(|(_, info)| info.peer != req.peer)
            .filter(|(p, _)| (req.peer_has_piece)(**p))
            .map(|(p, info)| (*p, info.peer, info.started.elapsed()))
            .filter(|(_, _, elapsed)| *elapsed >= min_elapsed)
            .max_by_key(|(_, _, elapsed)| *elapsed)?;

        // Check can_steal (e.g., per_piece_lock)
        if !(req.can_steal)(piece) {
            return None;
        }

        // Update ownership (piece stays in inflight, just changes owner)
        let info = self.inflight.get_mut(&piece)?;
        info.peer = req.peer;
        info.helpers.retain(|h| *h != req.peer);
        info.generation = Self::allocate_generation();
        info.started = Instant::now();

        Some(AcquireResult::Stolen {
            piece,
            from_peer: old_peer,
        })
    }

    // === PIECE COMPLETION ===

    /// Remove piece from inflight tracking (e.g., after all chunks received).
    ///
    /// Returns download duration if piece was in-flight.
    /// Note: Does NOT mark the piece as downloaded - caller should do hash check
    /// and then call `mark_piece_hash_ok` or `mark_piece_hash_failed`.
    pub fn take_inflight(&mut self, piece: ValidPieceIndex) -> Option<Duration> {
        let inflight = self.inflight.remove(&piece)?;
        Some(inflight.started.elapsed())
    }

    /// Mark piece as downloaded after successful hash verification.
    pub fn mark_piece_hash_ok(&mut self, piece: ValidPieceIndex) {
        self.chunks.mark_piece_downloaded(piece);
    }

    /// Mark piece as failed after hash verification failure - requeues the piece.
    pub fn mark_piece_hash_failed(&mut self, piece: ValidPieceIndex) {
        self.chunks.mark_piece_broken_if_not_have(piece);
    }

    /// Release all pieces owned by a peer (on peer death).
    ///
    /// Moves all pieces owned by the peer from IN_FLIGHT back to QUEUED,
    /// unless a helper is downloading it: then the first helper owns it
    /// (keeping the current generation so its in-flight chunks still count).
    /// Returns the number of pieces released.
    pub fn release_pieces_owned_by(&mut self, peer: PeerHandle) -> usize {
        for info in self.inflight.values_mut() {
            info.helpers.retain(|h| *h != peer);
            if info.peer == peer && !info.helpers.is_empty() {
                info.peer = info.helpers.remove(0);
            }
        }

        // Collect pieces to release (can't modify while iterating)
        let pieces_to_release: Vec<_> = self
            .inflight
            .iter()
            .filter(|(_, info)| info.peer == peer)
            .map(|(p, _)| *p)
            .collect();

        let count = pieces_to_release.len();
        for piece in pieces_to_release {
            self.inflight.remove(&piece);
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        count
    }

    /// Snapshot obsolete reservations without changing scheduler state.
    #[allow(dead_code)]
    pub(crate) fn obsolete_reservations(
        &self,
        needed: impl Fn(ValidPieceIndex) -> bool,
    ) -> Vec<(ValidPieceIndex, PeerHandle)> {
        self.inflight
            .iter()
            .filter(|(piece, _)| !needed(**piece))
            .map(|(piece, info)| (*piece, info.peer))
            .collect()
    }

    /// Release only a reservation still owned by the expected peer.
    #[allow(dead_code)]
    pub(crate) fn release_piece_if_owned(
        &mut self,
        piece: ValidPieceIndex,
        peer: PeerHandle,
    ) -> bool {
        if !self
            .inflight
            .get(&piece)
            .is_some_and(|info| info.peer == peer)
        {
            return false;
        }
        self.inflight.remove(&piece);
        self.chunks.mark_piece_broken_if_not_have(piece);
        true
    }

    #[allow(dead_code)]
    pub(crate) fn release_piece_if_generation(
        &mut self,
        piece: ValidPieceIndex,
        peer: PeerHandle,
        generation: u64,
    ) -> bool {
        if !self
            .inflight
            .get(&piece)
            .is_some_and(|info| info.peer == peer && info.generation == generation)
        {
            return false;
        }
        self.release_piece_if_owned(piece, peer)
    }

    /// Capture the exact reservation identity for deferred cancellation.
    #[allow(dead_code)]
    pub(crate) fn obsolete_reservation_generations(
        &self,
        needed: impl Fn(ValidPieceIndex) -> bool,
    ) -> Vec<(ValidPieceIndex, PeerHandle, u64)> {
        self.inflight
            .iter()
            .filter(|(piece, _)| !needed(**piece))
            .map(|(piece, info)| (*piece, info.peer, info.generation))
            .collect()
    }

    // === QUERIES ===

    /// Get the inflight info for a piece, if it's currently being downloaded.
    pub fn get_inflight(&self, piece: ValidPieceIndex) -> Option<&InflightPiece> {
        self.inflight.get(&piece)
    }

    /// Check if a piece is currently in-flight.
    #[allow(dead_code)]
    pub fn is_inflight(&self, piece: ValidPieceIndex) -> bool {
        self.inflight.contains_key(&piece)
    }

    /// Get the number of pieces currently in-flight.
    #[allow(dead_code)]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    // === PASS-THROUGH METHODS ===

    /// Mark a chunk as downloaded. Returns the result indicating if the piece is complete.
    pub fn mark_chunk_downloaded(
        &mut self,
        piece: &Piece<ByteBuf<'_>>,
    ) -> Option<ChunkMarkingResult> {
        self.chunks.mark_chunk_downloaded(piece)
    }

    /// Update which files are selected for download. Returns `(hns, changed)`; see
    /// `ChunkTracker::update_only_files`.
    pub fn update_only_files(
        &mut self,
        file_infos: &FileInfos,
        new_only_files: &HashSet<usize>,
    ) -> anyhow::Result<(crate::chunk_tracker::HaveNeededSelected, bool)> {
        self.chunks.update_only_files(file_infos, new_only_files)
    }

    /// Update per-file have bytes when a piece completes. Returns remaining bytes for the file.
    pub fn update_file_have_on_piece_completed(
        &mut self,
        piece_id: ValidPieceIndex,
        file_id: usize,
        file_info: &FileInfo,
    ) -> u64 {
        self.chunks
            .update_file_have_on_piece_completed(piece_id, file_id, file_info)
    }

    /// Flush the have pieces bitfield to disk.
    pub fn flush_have_pieces(&mut self, flush_async: bool) -> anyhow::Result<()> {
        self.chunks.get_have_pieces_mut().flush(flush_async)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bitv::BitV as BitVTrait, type_aliases::BF};
    use librqbit_core::lengths::Lengths;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn peer(id: u8) -> PeerHandle {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
    }

    /// Create a simple ChunkTracker for testing.
    /// Creates a torrent with the specified number of pieces, all selected.
    fn make_test_chunk_tracker(num_pieces: u32) -> ChunkTracker {
        // Create a simple single-file torrent
        let piece_length = 16384u32; // 16KB pieces
        let total_length = piece_length as u64 * num_pieces as u64;

        let lengths = Lengths::new(total_length, piece_length).unwrap();

        let bf_len = lengths.piece_bitfield_bytes();

        // No pieces downloaded yet (empty have)
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());

        // All pieces selected
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }

        // Single file spanning all pieces
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: total_length,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];

        ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap()
    }

    fn make_test_file_infos(num_pieces: u32) -> FileInfos {
        let piece_length = 16384u64;
        vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: piece_length * num_pieces as u64,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }]
    }

    fn make_default_file_priorities(file_infos: &FileInfos) -> FilePriorities {
        (0..file_infos.len()).collect()
    }

    #[test]
    fn test_new_piece_tracker() {
        let chunks = make_test_chunk_tracker(10);
        let tracker = PieceTracker::new(chunks);
        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn test_reserve_piece_from_queue() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true, // Peer has all pieces
            can_steal: |_| true,
        });

        // Should reserve piece 0 (first in queue)
        match result {
            AcquireResult::Reserved(piece) => {
                assert_eq!(piece.get(), 0);
                assert!(tracker.is_inflight(piece));
                assert_eq!(tracker.inflight_count(), 1);
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    /// Owner bug 2027-01-02: while a reader is active, background peers must
    /// prefer queued pieces inside the stream band (near the playback
    /// position) over pieces at the far end of the file — the TorrServer
    /// priority ladder. Without the band pass, natural queue order serves the
    /// far piece first and the reader starves.
    #[test]
    fn background_prefers_band_pieces_near_reader() {
        let chunks = make_test_chunk_tracker(20);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(20);
        let file_priorities = make_default_file_priorities(&file_infos);
        let lengths = Lengths::new(16384u64 * 20, 16384).unwrap();
        let band_start = lengths.validate_piece_index(10).unwrap();
        let band_end = lengths.validate_piece_index(15).unwrap();

        // Peer has piece 0 (start of file) and piece 12 (inside the band).
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: Some((band_start, band_end)),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() == 0 || p.get() == 12,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                assert_eq!(piece.get(), 12, "band piece must win over the far piece 0");
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    /// Owner optimization 2027-01-02: while a reader is active, throttle
    /// background (outside-band) downloads by capping how many background
    /// pieces may be in flight at once, so bulk traffic does not saturate
    /// peers and bandwidth while the stream is served. Band pieces are never
    /// gated; `None` (default) keeps unlimited background work.
    #[test]
    fn background_inflight_cap_gates_background_only() {
        let chunks = make_test_chunk_tracker(20);
        let mut tracker = PieceTracker::new(chunks);
        tracker.set_background_inflight_cap(Some(2));

        let file_infos = make_test_file_infos(20);
        let file_priorities = make_default_file_priorities(&file_infos);
        let lengths = Lengths::new(16384u64 * 20, 16384).unwrap();
        let band_start = lengths.validate_piece_index(5).unwrap();
        let band_end = lengths.validate_piece_index(8).unwrap();

        let acquire = |tracker: &mut PieceTracker, id: u8, has: fn(ValidPieceIndex) -> bool| {
            tracker.acquire_piece_with_background(
                AcquireRequest {
                    peer: peer(id),
                    peer_avg_time: None,
                    priority_pieces: std::iter::empty(),
                    band: Some((band_start, band_end)),
                    file_priorities: &file_priorities,
                    file_infos: &file_infos,
                    peer_has_piece: has,
                    can_steal: |_| true,
                },
                true,
            )
        };

        // Two background peers fill the cap (pieces 0 and 1, outside the band).
        assert!(matches!(
            acquire(&mut tracker, 1, |p| p.get() == 0),
            AcquireResult::Reserved(p) if p.get() == 0
        ));
        assert!(matches!(
            acquire(&mut tracker, 2, |p| p.get() == 1),
            AcquireResult::Reserved(p) if p.get() == 1
        ));

        // A third background peer is gated: no background slot left.
        assert!(matches!(
            acquire(&mut tracker, 3, |p| p.get() == 2),
            AcquireResult::NoneAvailable
        ));

        // Band pieces are never gated: an in-band piece is still reserved.
        assert!(matches!(
            acquire(&mut tracker, 4, |p| p.get() == 6),
            AcquireResult::Reserved(p) if p.get() == 6
        ));

        // Completing a background piece frees a slot for the next one.
        let freed = tracker.take_inflight(lengths.validate_piece_index(0).unwrap());
        assert!(freed.is_some());
        assert!(matches!(
            acquire(&mut tracker, 5, |p| p.get() == 2),
            AcquireResult::Reserved(p) if p.get() == 2
        ));
    }

    #[test]
    fn test_reserve_filters_by_peer_has_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer only has piece 2 and later
        // Note: iter_queued_pieces iterates in order: first, last, middle
        // So for 0..5: 0, 4, 1, 2, 3
        // With filter >= 2, we get 4 first (skips 0, takes 4)
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() >= 2,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                // Got piece 4 (first one peer has in iteration order)
                assert!(piece.get() >= 2, "Should have gotten a piece >= 2");
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_complete_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve a piece first
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Complete the piece (take_inflight + hash check + mark_piece_hash_ok)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        assert!(!tracker.is_inflight(piece));
        // Simulate successful hash check
        tracker.mark_piece_hash_ok(piece);
        assert!(tracker.chunks().is_piece_have(piece));
    }

    #[test]
    fn test_fail_piece_requeues() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert!(tracker.is_inflight(piece));

        // Fail the piece (take_inflight + hash check fails + mark_piece_hash_failed)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        // Simulate failed hash check
        tracker.mark_piece_hash_failed(piece);

        // Should no longer be in-flight
        assert!(!tracker.is_inflight(piece));
        // Should not be in have
        assert!(!tracker.chunks().is_piece_have(piece));
        // Should be back in queue - verify by trying to reserve it again
        let result2 = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p == piece, // Only has the failed piece
            can_steal: |_| true,
        });

        match result2 {
            AcquireResult::Reserved(p) => assert_eq!(p, piece),
            _ => panic!("Expected piece to be re-reservable after fail"),
        }
    }

    #[test]
    fn fetchd_background_disabled_preserves_ordinary_queue() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let _peer_b = peer(2);

        // Peer A reserves first two pieces (order: 0, 4, 1, 2, 3)
        // So peer A gets pieces 0 and 4

        let before = tracker.inflight_count();
        let result = tracker.acquire_piece_with_background(
            AcquireRequest {
                peer: peer_a,
                peer_avg_time: None,
                priority_pieces: std::iter::empty(),
                band: None,
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            },
            false,
        );
        assert!(matches!(result, AcquireResult::NoneAvailable));
        assert_eq!(tracker.inflight_count(), before);
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });
        assert!(matches!(result, AcquireResult::Reserved(_)));
        assert_eq!(tracker.inflight_count(), before + 1);
    }

    #[test]
    fn test_release_pieces_owned_by_peer() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves first two pieces (order: 0, 4, 1, 2, 3)
        // So peer A gets pieces 0 and 4
        let piece_a1 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };
        let piece_a2 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Peer B reserves next piece
        let piece_b = match tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert_eq!(tracker.inflight_count(), 3);
        assert!(tracker.is_inflight(piece_a1));
        assert!(tracker.is_inflight(piece_a2));
        assert!(tracker.is_inflight(piece_b));

        // Peer A dies
        let released = tracker.release_pieces_owned_by(peer_a);
        assert_eq!(released, 2);
        assert_eq!(tracker.inflight_count(), 1); // Only peer B's piece remains

        // Verify peer B's piece is still in-flight
        assert!(tracker.is_inflight(piece_b));
        // Verify peer A's pieces are no longer in-flight
        assert!(!tracker.is_inflight(piece_a1));
        assert!(!tracker.is_inflight(piece_a2));
    }

    #[test]
    fn fetchd_selective_cancellation_preserves_other_readers() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);
        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);
        let a = peer(1);
        let b = peer(2);
        let c = peer(3);
        let mut reserve = |owner| match tracker.acquire_piece(AcquireRequest {
            peer: owner,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected reservation"),
        };
        let obsolete = reserve(a);
        let reader_one = reserve(a);
        let reader_two = reserve(b);
        let candidates = tracker.obsolete_reservations(|p| p == reader_one || p == reader_two);
        assert_eq!(candidates, vec![(obsolete, a)]);
        assert!(!tracker.release_piece_if_owned(obsolete, b));
        assert_eq!(tracker.inflight_count(), 3);
        assert!(tracker.release_piece_if_owned(obsolete, a));
        assert!(!tracker.release_piece_if_owned(obsolete, a));
        assert!(tracker.is_inflight(reader_one));
        assert!(tracker.is_inflight(reader_two));
        assert_eq!(tracker.inflight_count(), 2);
        let result = tracker.acquire_piece_with_background(
            AcquireRequest {
                peer: c,
                peer_avg_time: None,
                priority_pieces: std::iter::once(obsolete),
                band: None,
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |p| p == obsolete,
                can_steal: |_| false,
            },
            false,
        );
        assert!(matches!(result, AcquireResult::Reserved(p) if p == obsolete));
        assert!(!tracker.release_piece_if_owned(obsolete, a));
        assert!(tracker.is_inflight(obsolete));
        assert_eq!(tracker.inflight_count(), 3);
        assert!(tracker.obsolete_reservations(|_| true).is_empty());
    }

    #[test]
    fn fetchd_same_peer_generation_fencing() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(5));
        let files = make_test_file_infos(5);
        let priorities = make_default_file_priorities(&files);
        let owner = peer(1);
        let first = match tracker.acquire_piece(AcquireRequest {
            peer: owner,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &priorities,
            file_infos: &files,
            peer_has_piece: |_| true,
            can_steal: |_| false,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected reservation"),
        };
        let old = tracker.get_inflight(first).unwrap().generation;
        assert!(tracker.release_piece_if_generation(first, owner, old));
        let result = tracker.acquire_piece_with_background(
            AcquireRequest {
                peer: owner,
                peer_avg_time: None,
                priority_pieces: std::iter::once(first),
                band: None,
                file_priorities: &priorities,
                file_infos: &files,
                peer_has_piece: |p| p == first,
                can_steal: |_| false,
            },
            false,
        );
        assert!(matches!(result, AcquireResult::Reserved(p) if p == first));
        let current = tracker.get_inflight(first).unwrap().generation;
        assert_ne!(old, current);
        assert!(!tracker.release_piece_if_generation(first, owner, old));
        assert!(!tracker.release_piece_if_generation(first, peer(2), current));
        assert!(tracker.is_inflight(first));
        assert!(tracker.release_piece_if_generation(first, owner, current));
        assert!(!tracker.is_inflight(first));
    }

    #[test]
    fn fetchd_steal_invalidates_cancellation_snapshot() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(5));
        let files = make_test_file_infos(5);
        let priorities = make_default_file_priorities(&files);
        let a = peer(1);
        let b = peer(2);
        let piece = match tracker.acquire_piece(AcquireRequest {
            peer: a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &priorities,
            file_infos: &files,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected reservation"),
        };
        let old = tracker.get_inflight(piece).unwrap().generation;
        assert_eq!(
            tracker.obsolete_reservation_generations(|_| false),
            vec![(piece, a, old)]
        );
        let stolen = tracker.acquire_piece(AcquireRequest {
            peer: b,
            peer_avg_time: Some(Duration::ZERO),
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &priorities,
            file_infos: &files,
            peer_has_piece: |p| p == piece,
            can_steal: |_| true,
        });
        assert!(matches!(stolen, AcquireResult::Stolen {
            piece: p, from_peer
        } if p == piece && from_peer == a));
        let current = tracker.get_inflight(piece).unwrap().generation;
        assert_ne!(old, current);
        assert!(!tracker.release_piece_if_generation(piece, a, old));
        assert!(!tracker.release_piece_if_generation(piece, b, old));
        assert!(
            tracker
                .obsolete_reservation_generations(|p| p == piece)
                .is_empty()
        );
        assert_eq!(
            tracker.obsolete_reservation_generations(|_| false),
            vec![(piece, b, current)]
        );
        assert!(tracker.release_piece_if_generation(piece, b, current));
        assert!(!tracker.is_inflight(piece));
    }

    #[test]
    fn test_into_chunks_requeues_inflight() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve pieces 0 and 1
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        assert_eq!(tracker.inflight_count(), 2);

        // Convert back to chunks (simulates pause)
        let chunks = tracker.into_chunks();

        // Create a new tracker and verify pieces are back in queue
        let mut new_tracker = PieceTracker::new(chunks);
        let result = new_tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 0 again (was requeued)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 0),
            _ => panic!("Expected to reserve piece 0 after into_chunks"),
        }
    }

    #[test]
    fn test_priority_pieces_checked_first() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Priority pieces: piece 3, then piece 2
        let piece3 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(3)
            .unwrap();
        let piece2 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(2)
            .unwrap();
        let priority = vec![piece3, piece2];

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: priority.into_iter(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 3 (first priority piece)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 3),
            _ => panic!("Expected Reserved(3), got {:?}", result),
        }
    }

    #[test]
    fn test_none_available_when_no_pieces() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer has no pieces
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| false, // Peer has nothing
            can_steal: |_| true,
        });

        match result {
            AcquireResult::NoneAvailable => {}
            _ => panic!("Expected NoneAvailable, got {:?}", result),
        }
    }

    #[test]
    fn test_take_inflight_nonexistent_piece_returns_none() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);
        let piece = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(0)
            .unwrap();

        // Try to take a piece that's not in-flight
        let result = tracker.take_inflight(piece);
        assert!(result.is_none());
    }

    #[test]
    fn test_steal_only_pieces_peer_has() {
        // This test verifies the fix for a bug where try_steal didn't check
        // if the stealing peer actually has the piece in their bitfield.
        // Without this check, a peer could "steal" a piece they can't download,
        // leaving it stuck in inflight forever.

        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves pieces 0 and 4 (first two in iteration order)
        let piece_0 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 0);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        let piece_4 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 4);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        // Sleep briefly so pieces become stealable
        std::thread::sleep(Duration::from_millis(5));

        // Peer B tries to acquire with:
        // - Very short avg_time (1ms) so 3x threshold = 3ms < 5ms elapsed
        // - peer_has_piece returns true ONLY for piece 4, NOT piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: Some(Duration::from_millis(1)),
            priority_pieces: std::iter::empty(),
            band: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() == 4, // Peer B only has piece 4
            can_steal: |_| true,
        });

        // Should steal piece 4 (which peer B has), NOT piece 0 (which peer B doesn't have)
        match result {
            AcquireResult::Stolen { piece, from_peer } => {
                assert_eq!(piece, piece_4, "Should steal piece 4 (the one peer B has)");
                assert_eq!(from_peer, peer_a);
                // Verify piece 0 is still owned by peer A (wasn't stolen)
                assert_eq!(tracker.get_inflight(piece_0).unwrap().peer, peer_a);
            }
            _ => panic!("Expected Stolen, got {:?}", result),
        }
    }

    // === Urgent stream pieces with helpers (port of ikatson/rqbit#696) ===

    fn urgent_index(i: u32) -> ValidPieceIndex {
        Lengths::new(16384 * 20, 16384)
            .unwrap()
            .validate_piece_index(i)
            .unwrap()
    }

    fn acquire_urgent(
        tracker: &mut PieceTracker,
        peer: PeerHandle,
        priority: &[u32],
        file_infos: &FileInfos,
    ) -> AcquireResult {
        let file_priorities = make_default_file_priorities(file_infos);
        tracker.acquire_piece(AcquireRequest {
            peer,
            peer_avg_time: None,
            priority_pieces: priority.iter().map(|i| urgent_index(*i)),
            band: None,
            file_priorities: &file_priorities,
            file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        })
    }

    #[test]
    fn urgent_pieces_get_helpers_up_to_the_limit() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        let urgent = [0];
        assert!(matches!(
            acquire_urgent(&mut tracker, peer(1), &urgent, &file_infos),
            AcquireResult::Reserved(p) if p == urgent_index(0)
        ));
        for helper in (2..).take(MAX_HELPERS) {
            assert!(matches!(
                acquire_urgent(&mut tracker, peer(helper), &urgent, &file_infos),
                AcquireResult::Helping(p) if p == urgent_index(0)
            ));
        }
        // Full: the next peer takes another piece.
        assert!(matches!(
            acquire_urgent(&mut tracker, peer(9), &urgent, &file_infos),
            AcquireResult::Reserved(p) if p != urgent_index(0)
        ));
        let info = tracker.get_inflight(urgent_index(0)).unwrap();
        assert_eq!(info.helpers.len(), MAX_HELPERS);
        assert!(info.is_downloaded_by(peer(2)));
        assert!(!info.is_downloaded_by(peer(9)));
    }

    #[test]
    fn a_peer_never_helps_with_its_own_piece() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        acquire_urgent(&mut tracker, peer(1), &[0], &file_infos);
        assert!(matches!(
            acquire_urgent(&mut tracker, peer(1), &[0], &file_infos),
            AcquireResult::Reserved(p) if p != urgent_index(0)
        ));
    }

    #[test]
    fn only_the_first_needed_pieces_are_urgent() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        let window: Vec<u32> = (0..10).collect();
        for p in 0..10 {
            assert!(matches!(
                acquire_urgent(&mut tracker, peer(1), &window, &file_infos),
                AcquireResult::Reserved(r) if r == urgent_index(p)
            ));
        }
        // Every helper slot of the urgent pieces fills before anything else.
        let mut helped = Vec::new();
        for _ in 0..URGENT_PIECES * MAX_HELPERS {
            match acquire_urgent(&mut tracker, peer(2), &window, &file_infos) {
                AcquireResult::Helping(p) => helped.push(p.get()),
                // One peer helps once per piece, so fresh peers fill the rest.
                AcquireResult::Reserved(_) => {}
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(helped, (0..).take(URGENT_PIECES).collect::<Vec<u32>>());
        assert!(
            tracker
                .get_inflight(urgent_index(URGENT_PIECES.try_into().unwrap()))
                .unwrap()
                .helpers
                .is_empty(),
            "pieces past the urgent ones get no helpers"
        );
    }

    #[test]
    fn a_helper_takes_over_when_the_owner_dies() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        acquire_urgent(&mut tracker, peer(1), &[0], &file_infos);
        acquire_urgent(&mut tracker, peer(2), &[0], &file_infos);
        assert_eq!(tracker.release_pieces_owned_by(peer(1)), 0);
        let info = tracker.get_inflight(urgent_index(0)).unwrap();
        assert_eq!(info.peer, peer(2));
        assert!(info.helpers.is_empty());

        // A dead helper just leaves.
        acquire_urgent(&mut tracker, peer(3), &[0], &file_infos);
        tracker.release_pieces_owned_by(peer(3));
        assert!(
            !tracker
                .get_inflight(urgent_index(0))
                .unwrap()
                .is_downloaded_by(peer(3))
        );
    }
}
