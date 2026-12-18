//! Streaming-first BitTorrent client for host-selected v1 and hybrid swarms.
//!
//! A [Swarm] owns the sockets, metadata and a bounded in-memory media cache.
//! Give it trusted peer addresses or already routed streams. Input torrent
//! files cannot initiate discovery or DNS lookups. Keep the swarm across
//! seeks. Each [Range] owns exactly one independent, cancellable demand.
//! Call blocking reads off the UI thread or from an async blocking pool.
//! With the `tokio` feature a range also implements `AsyncRead`. Pass it
//! to `tokio_util::io::ReaderStream::with_capacity(range, 64 * 1024)` for a
//! streaming HTTP body. Dropping that body retires only its own demand.
mod admission;
#[cfg(feature = "tokio")]
mod asynchronous;
mod bencode;
mod cache;
mod engine;
mod ffi;
mod hints;
mod hybrid;
mod index;
mod leaves;
pub mod magnet;
mod meta;
mod peer;
mod scheduler;
mod upload;
mod wire;

use cache::Cache;
pub use hints::{tracker_tiers, MAX_HINTS};
use index::Layout;
pub use index::{build_index, build_paged_index, MAX_INDEX, MAX_PAGE};
pub use meta::{File, Metadata};
use mio::{Poll, Token, Waker};
use std::{
    collections::{BTreeMap, VecDeque},
    io::{self, Error, ErrorKind, Result},
    net::{SocketAddr, TcpStream},
    sync::{Arc, Condvar, Mutex, MutexGuard},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
pub use upload::UploadBudget;

pub const BLOCK: usize = 16 * 1024;
pub const MAX_INFO: usize = 4 * 1024 * 1024;
pub const MAX_PIECE: usize = 32 * 1024 * 1024;
pub const MAX_PIECES: usize = 200_000;
const MAX_PEERS: usize = 96;
const PAGE_BUDGET: usize = 32 << 20;
const MAX_READERS: usize = 64;
const WAKE: Token = Token(0);

fn invalid(reason: &'static str) -> Error {
    Error::new(ErrorKind::InvalidInput, reason)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Policy {
    /// Connect only to explicit numeric endpoints, never to metainfo hints.
    Direct,
    /// The host owns every network path, including discovery and DNS.
    AttachedOnly,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Priority {
    Play,
    Warm,
    Idle,
}

#[derive(Default, Clone, Copy, Debug)]
#[repr(C)]
pub struct Stats {
    pub received_bytes: u64,
    pub verified_bytes: u64,
    pub discarded_bytes: u64,
    pub requests: u64,
    pub cancels: u64,
    pub hedges: u64,
    pub bad_hashes: u64,
    pub cache_bytes: u64,
    pub pending_bytes: u64,
    pub peers: u64,
    pub ranges: u64,
    /// Unique requested data accepted into partial units, before hashing.
    pub accepted_bytes: u64,
    /// Connected peers that have unchoked us.
    pub ready_peers: u64,
    /// Failed connections and disconnected peers, excluding route resets.
    pub peer_drops: u64,
    /// Peers advertising every piece of the known torrent, including
    /// choked peers. Availability claims are not proof of data integrity.
    pub complete_peers: u64,
}

/// Anonymous milestones for a host's existing logger. No addresses,
/// torrent identifiers, filenames, media positions or free-form messages.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u64)]
pub enum EventKind {
    Metadata = 1,
    FirstByte = 2,
    Abandoned = 3,
    Offline = 4,
    Online = 5,
    BadHash = 6,
    /// First authenticated leaf page from a BEP 52 peer, once per swarm.
    HybridProof = 7,
    /// A read has a v1 source but no v2 source for the required hashes.
    /// Once per swarm. The host can add a v2 peer or supply a .torrent.
    NeedPieceLayers = 8,
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Event {
    pub sequence: u64,
    pub kind: EventKind,
    /// From swarm open for metadata and the first hybrid proof, or from Play range creation for
    /// first verified read and abandonment. Zero for untimed events.
    pub elapsed_us: u64,
}

enum Connect {
    Direct(SocketAddr),
    Routed(TcpStream),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Handshake {
    Compatible,
    V2,
}

#[derive(Clone, Copy)]
struct Demand {
    pos: u64,
    end: u64,
    probe_end: u64,
    priority: Priority,
    cache_only: bool,
    waiting: Option<Instant>,
    first_read: Option<Instant>,
}

impl Demand {
    fn needs(&self, priority: Priority) -> bool {
        !self.cache_only && self.priority == priority && self.pos < self.end
    }
}

#[derive(Default)]
struct State {
    layout: Option<Arc<Layout>>,
    pending_pages: BTreeMap<usize, Box<[u8]>>,
    page_bytes: usize,
    cache: Cache,
    readers: BTreeMap<u64, Demand>,
    #[cfg(feature = "tokio")]
    waiters: BTreeMap<u64, std::task::Waker>,
    next_reader: u64,
    incoming: Vec<(Connect, Handshake)>,
    // Includes the batch drained by the worker until the next publication.
    admitted: usize,
    peer_limit: Option<usize>,
    upload: Option<UploadBudget>,
    offer: Option<u64>,
    online: bool,
    generation: u64,
    applied: u64,
    closed: bool,
    stats: Stats,
    events: VecDeque<Event>,
}

impl State {
    fn record(&mut self, kind: EventKind, elapsed: Duration) {
        let sequence = self.events.back().map_or(1, |e| e.sequence + 1);
        if self.events.len() == 64 {
            self.events.pop_front();
        }
        self.events.push_back(Event {
            sequence,
            kind,
            elapsed_us: elapsed.as_micros() as u64,
        });
    }

    fn open(&self) -> Result<()> {
        if self.closed {
            Err(ErrorKind::BrokenPipe.into())
        } else {
            Ok(())
        }
    }

    fn connected(&self) -> Result<()> {
        self.open()?;
        if !self.online {
            return Err(ErrorKind::NotConnected.into());
        }
        Ok(())
    }

    fn layout(&self) -> Result<&Arc<Layout>> {
        self.open()?;
        self.layout
            .as_ref()
            .ok_or_else(|| ErrorKind::WouldBlock.into())
    }

    fn file(&self, index: usize) -> Result<&File> {
        self.layout()?
            .meta
            .files
            .get(index)
            .filter(|f| !f.padding)
            .ok_or_else(|| invalid("missing file or padding"))
    }
}

struct Shared {
    opened: Instant,
    hash: [u8; 20],
    hybrid_pin: Option<[u8; 32]>,
    id: [u8; 20],
    budget: usize,
    uploaded: std::sync::atomic::AtomicU64,
    state: Mutex<State>,
    changed: Condvar,
    wake: Waker,
}

impl Shared {
    fn v2_topic(&self) -> Option<&[u8; 20]> {
        self.hybrid_pin.as_ref()?.first_chunk()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn notify_worker(&self) {
        let _ = self.wake.wake();
    }

    // The peer extension and a host cache lookup can finish concurrently.
    // Preserve the first layout, including any index installed since then.
    fn publish(&self, meta: Metadata, torrent: Option<&[u8]>) -> Result<Arc<Layout>> {
        // Check the full SHA-256 and the v1/v2 file layout before making
        // peer metadata visible. Do not hash under the reader lock.
        let tree = match (&self.hybrid_pin, torrent) {
            (Some(pin), Some(bytes)) => Some(hybrid::Hybrid::new(&meta, bytes, pin)?),
            (Some(pin), None) => Some(hybrid::Hybrid::from_info(&meta, pin)?),
            (None, _) => None,
        };
        let mut s = self.lock();
        s.open()?;
        if let Some(layout) = s.layout.clone() {
            drop(s);
            if layout.meta.info != meta.info {
                return Err(invalid("conflicting metadata"));
            }
            // BEP 9 omits the piece layers. A matching provider result can
            // fill the missing roots without invalidating any active reads.
            if let (Some(_), Some(current), Some(full)) = (torrent, layout.tree(), tree) {
                current.merge(&full)?;
            }
            return Ok(layout);
        }
        let layout = Arc::new(match tree {
            Some(tree) => Layout::hybrid(meta, tree),
            None => Layout::classic(meta),
        });
        s.layout = Some(layout.clone());
        s.record(EventKind::Metadata, self.opened.elapsed());
        self.changed.notify_all();
        Ok(layout)
    }

    fn until<T>(
        &self,
        timeout: Duration,
        mut f: impl FnMut(&mut State) -> Result<Option<T>>,
    ) -> Result<T> {
        let started = Instant::now();
        let mut s = self.lock();
        loop {
            s.open()?;
            if let Some(value) = f(&mut s)? {
                return Ok(value);
            }
            s.connected()?;
            let left = timeout.saturating_sub(started.elapsed());
            if left.is_zero() {
                return Err(ErrorKind::TimedOut.into());
            }
            s = self
                .changed
                .wait_timeout(s, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    fn stop(&self) {
        let mut s = self.lock();
        s.closed = true;
        s.incoming.clear();
        s.pending_pages.clear();
        s.readers.clear();
        s.cache = Cache::default();
        self.changed.notify_all();
        self.notify_worker();
        drop(s);
        #[cfg(feature = "tokio")]
        self.wake_readers();
    }
}

/// One instance per trusted swarm and routing policy. Share using Arc.
pub struct Swarm {
    shared: Arc<Shared>,
    policy: Policy,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl Swarm {
    /// Open metainfo (no hash), verified raw info (with hash), or a bare
    /// v1 infohash (empty bytes). No media is requested until a range exists.
    pub fn open(
        bytes: &[u8],
        hash: Option<[u8; 20]>,
        cache_bytes: usize,
        policy: Policy,
    ) -> Result<Self> {
        let opened = Instant::now();
        let meta = match hash {
            None => Some(Metadata::from_torrent(bytes)?),
            Some(id) if id == [0; 20] => return Err(invalid("zero infohash")),
            Some(_) if bytes.is_empty() => None,
            Some(id) => Some(Metadata::from_info(bytes, id)?),
        };
        let hash = meta.as_ref().map(|m| m.hash).or(hash).unwrap();
        Self::start(
            opened,
            hash,
            None,
            meta.map(Layout::classic),
            cache_bytes,
            policy,
        )
    }

    /// Authenticate a complete hybrid .torrent against the trusted SHA-256
    /// of its raw info dictionary. Discovery defaults to the v1 identity.
    /// In this mode all media is verified exclusively against the v2 tree.
    /// A v1-only peer can supply the bytes of a complete v2 piece.
    /// Reserve at least a piece of cache for the whole-piece fallback.
    pub fn open_hybrid(
        torrent: &[u8],
        info_sha256: [u8; 32],
        cache_bytes: usize,
        policy: Policy,
    ) -> Result<Self> {
        let opened = Instant::now();
        let meta = Metadata::from_torrent(torrent)?;
        let hash = meta.hash;
        let tree = hybrid::Hybrid::new(&meta, torrent, &info_sha256)?;
        let layout = Layout::hybrid(meta, tree);
        Self::start(
            opened,
            hash,
            Some(info_sha256),
            Some(layout),
            cache_bytes,
            policy,
        )
    }

    /// Open a hybrid magnet with a trusted full SHA-256 topic. Either
    /// BEP 9 or provide_metadata can resolve the info dictionary. To stream
    /// multi-piece files supply a v2 peer or a matching full .torrent.
    pub fn open_hybrid_hash(
        hash: [u8; 20],
        info_sha256: [u8; 32],
        cache_bytes: usize,
        policy: Policy,
    ) -> Result<Self> {
        if hash == [0; 20] || info_sha256 == [0; 32] {
            return Err(invalid("missing hybrid topics"));
        }
        Self::start(
            Instant::now(),
            hash,
            Some(info_sha256),
            None,
            cache_bytes,
            policy,
        )
    }

    fn start(
        opened: Instant,
        hash: [u8; 20],
        hybrid_pin: Option<[u8; 32]>,
        layout: Option<Layout>,
        cache_bytes: usize,
        policy: Policy,
    ) -> Result<Self> {
        let budget = if cache_bytes == 0 {
            48 << 20
        } else {
            cache_bytes
        };
        if !(BLOCK..=512 << 20).contains(&budget) {
            return Err(invalid("cache must be between 16 KiB and 512 MiB"));
        }
        let mut id = [0; 20];
        id[..8].copy_from_slice(b"-SK0200-");
        getrandom::getrandom(&mut id[8..]).map_err(|_| io::Error::other("peer id unavailable"))?;
        let poll = Poll::new()?;
        let mut initial = State {
            layout: layout.map(Arc::new),
            online: true,
            ..State::default()
        };
        if initial.layout.is_some() {
            initial.record(EventKind::Metadata, opened.elapsed());
        }
        let shared = Arc::new(Shared {
            opened,
            hash,
            hybrid_pin,
            id,
            budget,
            uploaded: std::sync::atomic::AtomicU64::new(0),
            wake: Waker::new(poll.registry(), WAKE)?,
            changed: Condvar::new(),
            state: Mutex::new(initial),
        });
        let state = Arc::clone(&shared);
        let worker = thread::Builder::new()
            .name("seikai-peer".into())
            .spawn(move || {
                // Wake waiters even on a fatal poll error or panic.
                struct Exit(Arc<Shared>);
                impl Drop for Exit {
                    fn drop(&mut self) {
                        self.0.stop();
                    }
                }
                let exit = Exit(state);
                let _ = engine::run(&exit.0, poll);
            })?;
        Ok(Self {
            shared,
            policy,
            worker: Mutex::new(Some(worker)),
        })
    }

    pub fn peer_id(&self) -> [u8; 20] {
        self.shared.id
    }

    /// Cap live and queued sockets and free stalled slots under demand.
    /// The default is 96 with ordinary connection timeouts only.
    pub fn set_peer_limit(&self, limit: usize) -> Result<()> {
        if !(1..=MAX_PEERS).contains(&limit) {
            return Err(invalid("invalid peer limit"));
        }
        let mut s = self.shared.lock();
        s.open()?;
        if limit < s.admitted {
            return Err(ErrorKind::WouldBlock.into());
        }
        s.peer_limit = Some(limit);
        self.shared.notify_worker();
        Ok(())
    }

    /// Opt in before connecting peers, or while offline. One shared
    /// allowance can cover multiple independent classic v1 swarms.
    pub fn set_upload_budget(&self, budget: Option<&UploadBudget>) -> Result<()> {
        let mut s = self.shared.lock();
        s.open()?;
        if s.admitted != 0 {
            return Err(ErrorKind::WouldBlock.into());
        }
        if budget.is_some()
            && (self.shared.hybrid_pin.is_some()
                || s.layout.as_ref().is_some_and(|l| l.has_index()))
        {
            return Err(invalid("uploads require classic v1 verification"));
        }
        s.offer = None;
        if let Some(old) = &s.upload {
            old.watch(&self.shared, false);
        }
        if let Some(new) = budget {
            new.watch(&self.shared, true);
        }
        s.upload = budget.cloned();
        Ok(())
    }

    /// Media payload bytes written to peer sockets, excluding control messages.
    pub fn uploaded(&self) -> u64 {
        self.shared
            .uploaded
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn enqueue(&self, source: Connect, mode: Handshake) -> Result<()> {
        if mode == Handshake::V2 && self.shared.hybrid_pin.is_none() {
            return Err(invalid("v2 peer requires a hybrid swarm"));
        }
        let mut s = self.shared.lock();
        s.connected()?;
        if s.admitted >= s.peer_limit.unwrap_or(MAX_PEERS) {
            return Err(ErrorKind::WouldBlock.into());
        }
        if let Connect::Routed(stream) = &source {
            #[cfg(target_vendor = "apple")]
            {
                use std::os::fd::AsRawFd;
                let value: libc::c_int = 1;
                // The host may not ignore SIGPIPE (e.g. a Swift process).
                // SAFETY: the stream owns this fd and value is a live int.
                let status = unsafe {
                    libc::setsockopt(
                        stream.as_raw_fd(),
                        libc::SOL_SOCKET,
                        libc::SO_NOSIGPIPE,
                        std::ptr::addr_of!(value).cast(),
                        std::mem::size_of_val(&value) as _,
                    )
                };
                if status != 0 {
                    return Err(Error::last_os_error());
                }
            }
            stream.set_nonblocking(true)?;
        }
        s.incoming.push((source, mode));
        s.admitted += 1;
        self.shared.notify_worker();
        Ok(())
    }

    /// Enqueue a nonblocking connection. The host approves all addresses.
    pub fn add_peer(&self, addr: SocketAddr) -> Result<()> {
        self.direct(addr, Handshake::Compatible)
    }

    /// Start with the v2 identity for a known v2 peer of a hybrid swarm.
    pub fn add_peer_v2(&self, addr: SocketAddr) -> Result<()> {
        self.direct(addr, Handshake::V2)
    }

    fn direct(&self, addr: SocketAddr, mode: Handshake) -> Result<()> {
        if self.policy != Policy::Direct {
            return Err(ErrorKind::PermissionDenied.into());
        }
        let ip = addr.ip().to_canonical();
        if addr.port() == 0 || ip.is_unspecified() || ip.is_multicast() {
            return Err(invalid("invalid peer address"));
        }
        self.enqueue(Connect::Direct(addr), mode)
    }

    pub fn attach(&self, stream: TcpStream) -> Result<()> {
        self.enqueue(Connect::Routed(stream), Handshake::Compatible)
    }

    /// The host used the truncated v2 identity for discovery or MSE.
    /// Both sides of this connection must use the v2 handshake.
    pub fn attach_v2(&self, stream: TcpStream) -> Result<()> {
        self.enqueue(Connect::Routed(stream), Handshake::V2)
    }

    /// Call with false when the host loses its tunnel. Acknowledgment
    /// includes socket teardown. No prior endpoint is automatically redialed.
    pub fn online(&self, enabled: bool) -> Result<()> {
        let mut s = self.shared.lock();
        s.open()?;
        if s.online != enabled {
            s.online = enabled;
            s.record(
                if enabled {
                    EventKind::Online
                } else {
                    EventKind::Offline
                },
                Duration::ZERO,
            );
            s.generation += 1;
            s.incoming.clear();
            self.shared.changed.notify_all();
            self.shared.notify_worker();
        }
        let generation = s.generation;
        while s.applied < generation {
            s.open()?;
            s = self
                .shared
                .changed
                .wait(s)
                .unwrap_or_else(|e| e.into_inner());
        }
        Ok(())
    }

    pub fn stats(&self) -> Stats {
        let s = self.shared.lock();
        Stats {
            cache_bytes: s.cache.bytes as u64,
            ranges: s.readers.len() as u64,
            ..s.stats
        }
    }

    /// Poll without consuming another listener's events. Pass zero initially,
    /// then the last sequence seen. A gap means older events rolled out of
    /// the 64-entry history. No logger or callback runs on the peer thread.
    pub fn next_event(&self, after: u64) -> Option<Event> {
        let s = self.shared.lock();
        let first = s.events.front()?.sequence;
        let index = after.saturating_add(1).saturating_sub(first);
        s.events.get(usize::try_from(index).ok()?).copied()
    }

    pub fn wait(&self, timeout: Duration) -> Result<Arc<Metadata>> {
        self.shared
            .until(timeout, |s| Ok(s.layout.as_ref().map(|x| x.meta.clone())))
    }

    /// Race a cached info dictionary or a provider's .torrent against BEP 9.
    /// Inputs must match all pinned hashes. Already connected peers
    /// and in-progress reads survive. Identical results are idempotent.
    pub fn provide_metadata(&self, bytes: &[u8]) -> Result<()> {
        let meta = Metadata::for_swarm(bytes, self.shared.hash)?;
        let torrent = (bytes != meta.info).then_some(bytes);
        self.shared.publish(meta, torrent)?;
        self.shared.notify_worker();
        Ok(())
    }

    /// Install once before serving any reads. The caller authenticates the
    /// pin out of band. There is no peer-provided downgrade or trust switch.
    pub fn set_index(&self, bytes: &[u8], pin: [u8; 32]) -> Result<()> {
        let meta = self.wait(Duration::ZERO)?;
        let layout = Layout::indexed(meta, bytes, &pin)?;
        let mut s = self.shared.lock();
        s.open()?;
        if s.next_reader != 0 || s.layout()?.has_index() || s.upload.is_some() {
            return Err(invalid("verification mode is already fixed"));
        }
        s.layout = Some(Arc::new(layout));
        self.shared.notify_worker();
        Ok(())
    }

    /// Authenticate a piece's block hashes against the installed SKI2 root.
    /// Pages are optional and idempotent, including during an active read.
    /// After 32 MiB of pages, unindexed pieces continue to use v1 hashes.
    pub fn set_page(&self, piece: usize, hashes: &[u8]) -> Result<()> {
        let layout = self.shared.lock().layout()?.clone();
        layout.check_page(piece, hashes)?;
        let mut s = self.shared.lock();
        s.open()?;
        if !layout.has_page(piece) && !s.pending_pages.contains_key(&piece) {
            if s.page_bytes + hashes.len() > PAGE_BUDGET {
                return Err(ErrorKind::WouldBlock.into());
            }
            s.page_bytes += hashes.len();
            s.pending_pages.insert(piece, hashes.into());
            self.shared.notify_worker();
        }
        while !layout.has_page(piece) {
            s.open()?;
            s = self
                .shared
                .changed
                .wait(s)
                .unwrap_or_else(|e| e.into_inner());
        }
        Ok(())
    }

    pub fn buffered(&self, file: usize, offset: u64) -> Result<u64> {
        let s = self.shared.lock();
        let f = s.file(file)?;
        if offset > f.length {
            return Err(invalid("offset beyond file"));
        }
        Ok(s.cache
            .buffered(s.layout()?, f.offset + offset, f.offset + f.length))
    }

    /// Verified bytes currently cached for a file, including disjoint
    /// intervals. May decrease on eviction. Use buffered() at the playhead
    /// to decide whether playback can continue.
    pub fn cached(&self, file: usize) -> Result<u64> {
        let s = self.shared.lock();
        let f = s.file(file)?;
        Ok(s.cache.covered(s.layout()?, f.offset, f.offset + f.length))
    }

    /// All coordinates are relative to the selected file. A new request
    /// never invalidates a concurrent one. Drop or cancel stale requests.
    pub fn request(
        &self,
        file: usize,
        offset: u64,
        length: u64,
        priority: Priority,
    ) -> Result<Range> {
        let mut s = self.shared.lock();
        let f = s.file(file)?;
        if offset > f.length || length > f.length - offset {
            return Err(invalid("range outside file"));
        }
        let pos = f.offset + offset;
        let layout = s.layout()?;
        if !layout.fits(pos, length, self.shared.budget) {
            return Err(invalid("cache smaller than verification unit"));
        }
        if s.readers.len() >= MAX_READERS {
            return Err(ErrorKind::WouldBlock.into());
        }
        // Small verified reads (e.g. replaying a container header) need
        // no socket work. Do not wake the peer loop or preempt a different
        // player. A later cache miss promotes the cursor under this lock.
        let cache_only = length <= 1 << 20 && s.cache.buffered(layout, pos, pos + length) == length;
        s.next_reader += 1;
        let id = s.next_reader;
        s.readers.insert(
            id,
            Demand {
                pos,
                end: pos + length,
                probe_end: pos + length.min(64 << 10),
                priority,
                cache_only,
                waiting: None,
                first_read: (priority == Priority::Play && length > 0).then(Instant::now),
            },
        );
        if !cache_only {
            self.shared.notify_worker();
        }
        Ok(Range {
            shared: self.shared.clone(),
            id,
        })
    }

    pub fn stop(&self) {
        self.shared.stop();
        let mut worker = self.worker.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(thread) = worker.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Swarm {
    fn drop(&mut self) {
        self.stop();
    }
}

/// One independent cursor. Cancellation wakes blocked reads immediately.
pub struct Range {
    shared: Arc<Shared>,
    id: u64,
}

impl Range {
    pub fn read(&self, dst: &mut [u8], timeout: Duration) -> Result<usize> {
        if dst.is_empty() {
            return Err(invalid("empty destination"));
        }
        self.consume(dst.len(), timeout, |i, bytes| {
            dst[i..i + bytes.len()].copy_from_slice(bytes)
        })
    }

    pub(crate) fn read_uninit(
        &self,
        dst: &mut [std::mem::MaybeUninit<u8>],
        timeout: Duration,
    ) -> Result<usize> {
        if dst.is_empty() {
            return Err(invalid("empty destination"));
        }
        self.consume(dst.len(), timeout, |i, bytes| {
            for (out, &byte) in dst[i..].iter_mut().zip(bytes) {
                out.write(byte);
            }
        })
    }

    /// Consume verified bytes without copying, e.g. for background warming.
    pub fn advance(&self, timeout: Duration) -> Result<usize> {
        self.consume(1 << 20, timeout, |_, _| {})
    }

    fn consume(
        &self,
        capacity: usize,
        timeout: Duration,
        mut put: impl FnMut(usize, &[u8]),
    ) -> Result<usize> {
        let result = self.shared.until(timeout, |s| {
            self.consume_ready(s, capacity, !timeout.is_zero(), &mut put)
        });
        if result.is_err() {
            let mut s = self.shared.lock();
            if let Some(d) = s.readers.get_mut(&self.id) {
                if d.waiting.take().is_some() && s.readers.len() > 1 {
                    self.shared.notify_worker();
                }
            }
        }
        result
    }

    fn consume_ready(
        &self,
        s: &mut State,
        capacity: usize,
        waiting: bool,
        put: impl FnMut(usize, &[u8]),
    ) -> Result<Option<usize>> {
        let d = *s.readers.get(&self.id).ok_or(ErrorKind::Interrupted)?;
        if d.pos == d.end {
            return Ok(Some(0));
        }
        let layout = s.layout()?.clone();
        let n = s.cache.read(&layout, d, capacity, put);
        if n == 0 {
            if d.cache_only {
                // Another reader can evict a cached range before the first
                // read. Wake the worker even if only one reader remains.
                s.readers.get_mut(&self.id).unwrap().cache_only = false;
                self.shared.notify_worker();
            }
            if d.waiting.is_none() && waiting {
                s.readers.get_mut(&self.id).unwrap().waiting = Some(Instant::now());
                if !d.cache_only && s.readers.len() > 1 {
                    self.shared.notify_worker();
                }
            }
            return Ok(None);
        }
        let pos = d.pos + n as u64;
        let reader = s.readers.get_mut(&self.id).unwrap();
        reader.pos = pos;
        reader.waiting = None;
        if let Some(start) = reader.first_read.take() {
            s.record(EventKind::FirstByte, start.elapsed());
        }
        if !d.cache_only
            && (layout.start(pos) != layout.start(d.pos)
                || pos == d.end
                || (d.pos < d.probe_end && pos >= d.probe_end)
                || (d.waiting.is_some() && s.readers.len() > 1))
        {
            self.shared.notify_worker();
        }
        Ok(Some(n))
    }

    pub fn cancel(&self) {
        let mut s = self.shared.lock();
        if let Some(d) = s.readers.remove(&self.id) {
            if let Some(start) = d.first_read {
                s.record(EventKind::Abandoned, start.elapsed());
            }
            if !d.cache_only {
                self.shared.notify_worker();
                self.shared.changed.notify_all();
            }
        }
        #[cfg(feature = "tokio")]
        if let Some(waker) = s.waiters.remove(&self.id) {
            drop(s);
            waker.wake();
        }
    }
}

impl Drop for Range {
    fn drop(&mut self) {
        self.cancel();
    }
}
