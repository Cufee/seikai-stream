use crate::{
    invalid, leaves,
    scheduler::{Peers, Scheduler},
    upload::Uplink,
    wire::{self, Message},
    Connect, Handshake, Metadata, Shared, BLOCK,
};
use mio::net::TcpStream;
use std::{
    collections::{HashMap, HashSet},
    io::{ErrorKind, Read, Result, Write},
    time::{Duration, Instant},
};

const MAX_REQUESTS: usize = 256;
const DEFAULT_REQQ: usize = 64;
const PROBE_INTERVAL: Duration = Duration::from_secs(4);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(6);
const IDLE_TIMEOUT: Duration = Duration::from_secs(150);
const KEEPALIVE: Duration = Duration::from_secs(60);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
const METADATA_STALL: Duration = Duration::from_millis(350);
const METADATA_TIMEOUT: Duration = Duration::from_secs(4);
// One canceled window may still arrive alongside the active one. Allow
// room for its piece headers and control frames. Only matched requests
// are exempt, and each is removed from the bounded pending map once.
const EXTRA_PER_DRAIN: usize = MAX_REQUESTS * BLOCK + 2 * wire::MAX_FRAME;

pub(crate) struct Sent {
    pub at: Instant,
    pub length: usize,
    measure_rtt: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum Block {
    Missing,
    Requested,
    Received,
}

struct Fetch {
    bytes: Vec<u8>,
    blocks: Vec<Block>,
    next: usize,
    pending: usize,
    count: usize,
    resumed: bool,
    updated: Instant,
}

// BEP 9 has no cancel. Keep just the indices that can still arrive,
// never a third dictionary. A displaced source gets one chance to resume.
struct Retired {
    size: usize,
    pending: Vec<usize>,
    can_resume: bool,
    answered: bool,
}

impl Fetch {
    fn new(n: usize, retired: Option<Retired>) -> Self {
        let mut blocks = vec![Block::Missing; n.div_ceil(BLOCK)];
        let mut pending = 0;
        if let Some(r) = &retired {
            for &index in &r.pending {
                blocks[index] = Block::Requested;
            }
            pending = r.pending.len();
        }
        Self {
            bytes: vec![0; n],
            blocks,
            next: 0,
            pending,
            count: 0,
            resumed: retired.is_some(),
            updated: Instant::now(),
        }
    }

    fn fill(&mut self, out: &mut Vec<u8>, id: u8) {
        while self.next < self.blocks.len() && self.pending < 8 {
            if self.blocks[self.next] == Block::Missing {
                wire::metadata_request(out, id, self.next);
                self.blocks[self.next] = Block::Requested;
                self.pending += 1;
            }
            self.next += 1;
        }
    }
}

// A second displacement would permanently lose this transfer. Protect
// at most one resumed dictionary while the other slot keeps hedging.
fn protected_fetch(peers: &Peers) -> Option<usize> {
    peers
        .iter()
        .filter_map(|(&id, p)| {
            let f = p.fetch.as_ref()?;
            (f.resumed && f.count != 0).then_some((f.count, std::cmp::Reverse(id)))
        })
        .max()
        .map(|(_, std::cmp::Reverse(id))| id)
}

// A requested late block is stronger evidence than an offer. It can
// reclaim a vacant or stalled slot, or one with no bytes yet. Never evict
// either of two recently progressing dictionaries.
fn reclaim_slot(peers: &mut Peers, now: Instant) -> bool {
    let mut active = peers
        .iter()
        .filter_map(|(&id, p)| Some((id, p.fetch.as_ref()?)));
    let (Some(a), Some(b)) = (active.next(), active.next()) else {
        return true;
    };
    let protected = protected_fetch(peers);
    let candidate = [a, b]
        .into_iter()
        .filter_map(|(id, f)| {
            let fresh = now.duration_since(f.updated) < METADATA_STALL;
            (Some(id) != protected && (!fresh || f.count == 0)).then_some((
                fresh,
                f.count,
                std::cmp::Reverse(id),
            ))
        })
        .min();
    if let Some((_, _, std::cmp::Reverse(id))) = candidate {
        peers.get_mut(&id).unwrap().retire_metadata(true);
        return true;
    }
    false
}

// Keep at most two full dictionaries and eight outstanding blocks per
// active source. An alternate cannot displace a progressing transfer.
// Give the slowest slot to a fresh consenting peer at most once per
// stall interval. Retain the better copy, breaking ties in favor of the
// older connection so a slow but healthy swarm can still finish.
pub(crate) fn schedule_metadata(
    peers: &mut Peers,
    now: Instant,
    next_switch: &mut Option<Instant>,
) -> Option<Instant> {
    let mut active = peers.values().filter(|p| p.fetching()).count();
    let mut alternate = None;
    for (&id, p) in peers.iter_mut().filter(|(_, p)| p.can_fetch()) {
        if active == 2 {
            alternate = Some(id);
            break;
        }
        if p.start_metadata() {
            active += 1;
        }
    }
    let timeout = |peers: &Peers| {
        peers
            .values()
            .filter_map(|p| p.fetch.as_ref().map(|f| f.updated + METADATA_TIMEOUT))
            .min()
    };
    let Some(alternate) = alternate else {
        return timeout(peers);
    };
    let mut deadline = None;
    let mut stalled = None;
    let protected = protected_fetch(peers);
    for (&id, p) in peers.iter() {
        let Some(f) = &p.fetch else { continue };
        if Some(id) == protected {
            continue;
        }
        let at = (f.updated + METADATA_STALL).max(next_switch.unwrap_or(now));
        if now < at {
            deadline = Some(deadline.map_or(at, |d: Instant| d.min(at)));
            continue;
        }
        let score = (f.count, std::cmp::Reverse(id));
        if stalled.is_none_or(|old| score < old) {
            stalled = Some(score);
        }
    }
    if let Some((_, std::cmp::Reverse(id))) = stalled {
        peers.get_mut(&id).unwrap().retire_metadata(true);
        peers.get_mut(&alternate).unwrap().start_metadata();
        *next_switch = Some(now + METADATA_STALL);
        deadline = *next_switch;
    }
    timeout(peers).into_iter().chain(deadline).min()
}

// A reply can race CANCEL only if it names the same block. Track a
// conservative span in constant space even across a burst of seeks.
struct Canceled {
    first: u64,
    last: u64,
    at: Instant,
    until: Instant,
}

// Estimate service time from gaps while the link is busy. Aggregate a
// short burst before sampling so several blocks in one recv don't imply
// a near-infinite rate. The fastest response approximates a free queue.
struct Speed {
    since: Option<Instant>,
    bytes: usize,
    rate: f64,
    fastest: f64,
    measured: bool,
    initial_slots: usize,
    slow_start: usize,
    // Distinct full-block delivery times in the first rate sample.
    pace: Option<(Instant, usize)>,
    canceled: Option<Canceled>,
}

impl Speed {
    fn new() -> Self {
        Self {
            since: None,
            bytes: 0,
            rate: 0.0,
            fastest: 1.0,
            measured: false,
            initial_slots: 4,
            slow_start: 0,
            pace: None,
            canceled: None,
        }
    }

    fn request(&self, at: Instant, offset: u64, length: usize) -> Sent {
        // A later CANCEL for an unrelated block must not invalidate an
        // outstanding request's RTT. This happens when a proof arrives
        // before the first reply and reduces a piece to a few blocks.
        Sent {
            at,
            length,
            measure_rtt: self
                .canceled
                .as_ref()
                .is_none_or(|c| at > c.until || offset < c.first || offset > c.last),
        }
    }

    fn canceled(&mut self, now: Instant, offset: u64) {
        // BEP 3 has no request ids. If the player reopens a range, an old
        // response racing CANCEL can look like a near-zero RTT for the new
        // request. Don't let it collapse the connection's entire pipeline.
        self.slow_start = 0;
        self.pace = None;
        let until = now + Duration::from_secs_f64((3.0 * self.fastest).clamp(0.25, 2.0));
        if let Some(c) = self.canceled.as_mut().filter(|c| now <= c.until) {
            c.first = c.first.min(offset);
            c.last = c.last.max(offset);
            c.at = now;
            c.until = until;
        } else {
            self.canceled = Some(Canceled {
                first: offset,
                last: offset,
                at: now,
                until,
            });
        }
    }

    fn sample(&mut self, sent: Sent, now: Instant, idle: bool) {
        let delay = now.duration_since(sent.at).as_secs_f64().max(0.0001);
        // The handshake only seeds the estimate. A cold response includes
        // one network round trip and one block of serialization. Counting
        // that delay as transfer time can drain the whole initial queue.
        if sent.measure_rtt && !self.measured && sent.length == BLOCK {
            self.fastest = delay.min(1.0);
            self.measured = true;
            if !idle && self.canceled.as_ref().is_none_or(|c| sent.at >= c.at) {
                self.slow_start = self.initial_slots + 1;
                self.bytes = 0;
                self.since = Some(now);
                self.pace = Some((now, 0));
                return;
            }
        }
        if sent.measure_rtt {
            self.fastest = self.fastest.min(delay);
            // The initial request window can limit the first burst.
            // Grow by one slot per reply near the unloaded RTT. Once the
            // peer starts queueing, rely on measured throughput alone.
            if delay <= self.fastest * 1.2 + 0.004 {
                self.slow_start = (self.slow_start.max(self.initial_slots) + 1).min(MAX_REQUESTS);
            } else if delay > self.fastest * 1.4 + 0.010 {
                self.slow_start = 0;
            }
        }
        let start = self.since.get_or_insert(sent.at);
        self.bytes += sent.length;
        let elapsed = now.duration_since(*start).as_secs_f64();
        // A single burst can span several reads. Count spaced deliveries
        // before using their rate to estimate a round trip of data.
        if let Some((last, intervals)) = &mut self.pace {
            if sent.measure_rtt
                && sent.length == BLOCK
                && now.duration_since(*last) >= Duration::from_millis(1)
            {
                *last = now;
                *intervals += 1;
            }
            if *intervals < 2 && elapsed < 0.25 {
                return;
            }
            if self.slow_start != 0 && elapsed >= 0.006 && sent.measure_rtt {
                let blocks = self.bytes / BLOCK;
                let flight = (blocks as f64 * self.fastest / elapsed.max(0.020)).ceil() as usize;
                let ceiling = DEFAULT_REQQ.min(self.initial_slots + 8 * *intervals);
                self.slow_start = self.slow_start.max(flight.min(ceiling));
            }
        }
        // Wait for a full burst. The first block of a long-RTT response
        // alone underestimates capacity; its coalesced tail alone inflates
        // it. Keep growing the pipeline while the path is still filling.
        if elapsed >= 0.04 && (idle || self.bytes >= 4 * BLOCK || elapsed >= 0.25) {
            self.pace = None;
            let sample = (self.bytes as f64 / elapsed).min(256.0 * 1024.0 * 1024.0);
            self.rate = if self.rate == 0.0 {
                sample
            } else {
                let weight = if sample > self.rate { 0.65 } else { 0.4 };
                self.rate + weight * (sample - self.rate)
            };
            self.since = if idle { None } else { Some(now) };
            self.bytes = 0;
        }
    }

    fn queued(&mut self, now: Instant) {
        if self
            .since
            .is_some_and(|t| now.duration_since(t) > Duration::from_millis(250))
        {
            self.bytes = 0;
            self.since = None;
            self.pace = None;
        }
    }

    fn capacity(&self, reqq: usize) -> usize {
        let slots = if self.rate == 0.0 {
            self.initial_slots
        } else {
            // Keep a round trip plus a short cushion in flight. Long queues
            // can't be recalled reliably after a seek on slow remote clients.
            (self.rate * (self.fastest * 1.3 + 0.010) / BLOCK as f64).ceil() as usize
        };
        slots.max(self.slow_start).max(2).min(reqq)
    }
}

pub(crate) struct Peer {
    pub socket: TcpStream,
    pub output: Vec<u8>,
    input: Vec<u8>,
    pub pending: HashMap<u64, Sent>,
    pub choked: bool,
    pub first_unchoke: Option<Instant>,
    pub connected: bool,
    pub handshaken: bool,
    mode: Handshake,
    extended: bool,
    pub proofs: Option<leaves::Requests>,
    pub upload: Uplink,
    pub retry_at: Option<Instant>,
    pub last_rx: Instant,
    pub last_tx: Instant,
    pub created: Instant,
    pub last_useful: Option<Instant>,
    pub last_payload: Option<Instant>,
    queue_progress: Instant,
    pub probe_after: Option<Instant>,
    // Never rotate an unresolved block back to a silent connection.
    // Actual payload progress makes that connection eligible again.
    pub retired_blocks: HashSet<u64>,
    pub defer_hedges: Option<Instant>,
    bits: Vec<u8>,
    available: usize,
    bitfield: bool,
    highest: Option<usize>,
    reqq: usize,
    speed: Speed,
    metadata_id: u8,
    metadata_size: Option<usize>,
    fetch: Option<Fetch>,
    retired: Option<Retired>,
    metadata_served: usize,
}

impl Peer {
    pub fn new(source: Connect, shared: &Shared, mode: Handshake) -> Result<Self> {
        let (socket, connected) = match source {
            Connect::Direct(addr) => (TcpStream::connect(addr)?, false),
            Connect::Routed(stream) => (TcpStream::from_std(stream), true),
        };
        // TCP_NODELAY is unavailable on a host-provided Unix socketpair.
        let _ = socket.set_nodelay(true);
        let now = Instant::now();
        let topic = match mode {
            Handshake::Compatible => &shared.hash,
            Handshake::V2 => shared
                .v2_topic()
                .ok_or_else(|| invalid("missing v2 identity"))?,
        };
        let mut output = wire::handshake(topic, &shared.id).to_vec();
        if mode == Handshake::Compatible && shared.v2_topic().is_some() {
            // Offer a v2 upgrade on the v1 swarm. Only the returned v2
            // infohash authorizes sending the hash request messages.
            output[27] |= 0x10;
        }
        // Coalesce the bitfield or download interest with the first write.
        // Extension messages still require negotiation.
        let upload = Uplink::initial_seed(shared, &mut output).unwrap_or_else(|| {
            wire::interested(&mut output);
            Uplink::default()
        });
        Ok(Self {
            socket,
            connected,
            handshaken: false,
            mode,
            extended: false,
            proofs: None,
            upload,
            retry_at: None,
            output,
            input: Vec::new(),
            pending: HashMap::new(),
            choked: true,
            first_unchoke: None,
            created: now,
            last_useful: None,
            last_payload: None,
            queue_progress: now,
            probe_after: None,
            retired_blocks: HashSet::new(),
            defer_hedges: None,
            last_rx: now,
            last_tx: now,
            bits: Vec::new(),
            available: 0,
            bitfield: false,
            highest: None,
            reqq: DEFAULT_REQQ,
            speed: Speed::new(),
            metadata_id: 0,
            metadata_size: None,
            fetch: None,
            retired: None,
            metadata_served: 0,
        })
    }

    pub fn has(&self, index: usize) -> bool {
        self.bits
            .get(index / 8)
            .is_some_and(|b| b & (0x80 >> (index % 8)) != 0)
    }

    pub fn accepting(&self) -> bool {
        !self.choked && self.retry_at.is_none()
    }

    pub fn free_slots(&self) -> usize {
        if self.accepting() {
            self.capacity().saturating_sub(self.pending.len())
        } else {
            0
        }
    }

    fn payload_progress(&mut self, issued: Instant) {
        self.last_useful = Some(self.last_rx);
        self.last_payload = Some(self.last_rx);
        // A fast burst can fill a queue that subsequently takes longer
        // than the inactivity timeout to drain. Credit service at the
        // front of the queue only. Newer traffic cannot mask a skipped
        // earlier batch, and hedges still use the original request time.
        if self.queue_progress != self.last_rx && self.pending.values().all(|s| s.at >= issued) {
            self.queue_progress = self.last_rx;
        }
        self.probe_after = None;
        self.retired_blocks.clear();
        self.defer_hedges = None;
    }

    pub fn request_deadline(&self, sent: &Sent) -> Instant {
        self.queue_progress.max(sent.at) + REQUEST_TIMEOUT
    }

    pub fn recent_payload(&self, now: Instant) -> bool {
        self.last_payload
            .is_some_and(|t| now.duration_since(t) < Duration::from_secs(1))
    }

    pub fn can_hedge(&self, now: Instant, background: impl Fn(u64) -> bool) -> bool {
        // Probe once before opening a silent source's full window.
        // Background work needn't delay a playhead probe. If other
        // foreground requests are stuck, allow one more probe after 2s.
        self.defer_hedges.is_none_or(|at| at <= now)
            && (self.recent_payload(now)
                || self.pending.iter().all(|(&offset, sent)| {
                    background(offset) || now.duration_since(sent.at) >= Duration::from_secs(2)
                }))
    }

    pub fn missed_deadline(&mut self, now: Instant) {
        self.probe_after = Some(now + PROBE_INTERVAL);
    }

    pub fn defer_probe(&self, now: Instant) -> bool {
        // After a missed deadline test one request before reopening the
        // whole queue. Never block the only remaining source of a piece.
        self.probe_after
            .is_some_and(|at| now < at || !self.pending.is_empty())
    }

    pub fn complete(&self, meta: &Metadata) -> bool {
        self.available == meta.pieces.len()
    }

    pub fn rate(&self) -> f64 {
        if self.speed.rate > 0.0 {
            self.speed.rate
        } else {
            512.0 * 1024.0
        }
    }

    pub fn capacity(&self) -> usize {
        self.speed.capacity(self.reqq)
    }

    pub fn send_request(&mut self, offset: u64, length: usize, pl: u64, now: Instant) {
        if self.pending.is_empty() {
            self.speed.queued(now);
        }
        if self.probe_after.is_some() {
            self.missed_deadline(now);
        }
        wire::request(
            &mut self.output,
            (offset / pl) as u32,
            (offset % pl) as u32,
            length as u32,
        );
        self.pending
            .insert(offset, self.speed.request(now, offset, length));
    }

    pub fn retain_requests(
        &mut self,
        now: Instant,
        pl: u64,
        mut keep: impl FnMut(u64, &Sent) -> bool,
    ) -> u64 {
        let before = self.pending.len();
        self.pending.retain(|&offset, sent| {
            if keep(offset, sent) {
                return true;
            }
            wire::cancel(
                &mut self.output,
                (offset / pl) as u32,
                (offset % pl) as u32,
                sent.length as u32,
            );
            self.speed.canceled(now, offset);
            false
        });
        (before - self.pending.len()) as u64
    }

    pub fn cancel_request(&mut self, offset: u64, pl: u64, now: Instant) {
        let sent = self.pending.remove(&offset).unwrap();
        wire::cancel(
            &mut self.output,
            (offset / pl) as u32,
            (offset % pl) as u32,
            sent.length as u32,
        );
        self.speed.canceled(now, offset);
    }

    pub fn eta(&self) -> f64 {
        let base = if self.speed.rate == 0.0 {
            0.035
        } else {
            self.speed.fastest
        };
        base + (self.pending.len() + 1) as f64 * BLOCK as f64 / self.rate()
    }

    pub fn hedge_delay(&self) -> Duration {
        let delay = if self.speed.rate == 0.0 {
            0.35
        } else {
            1.6 * self.eta()
        };
        Duration::from_secs_f64(delay.clamp(0.15, 2.0))
    }

    pub fn first_response_grace(&self) -> Duration {
        // It is safe to race a long-RTT source, but do not cancel its
        // original request before it has had a chance to answer.
        if self.last_payload.is_none() {
            Duration::from_secs_f64(self.speed.fastest * 1.25 + 0.035)
        } else {
            Duration::ZERO
        }
    }

    // The assigned peer can be completely silent while a new peer is
    // ready. Its entire outstanding queue is a poor deadline for a block
    // needed to complete the decoder's current verification unit.
    pub fn stall_delay(&self) -> Duration {
        let delay = (self.speed.fastest * 1.25 + 0.035).clamp(0.085, 0.600);
        Duration::from_secs_f64(delay)
    }

    pub fn proof_delay(&self) -> Duration {
        self.hedge_delay().min(Duration::from_millis(450))
    }

    // Socket events wake the worker immediately. Quiet connections only
    // need a timer when an action can become due without any new traffic.
    pub fn deadline(&self, now: Instant) -> Instant {
        let mut at = self.last_rx + IDLE_TIMEOUT;
        if !self.handshaken {
            at = at.min(self.created + HANDSHAKE_TIMEOUT);
        } else if self.output.is_empty() {
            at = at.min(self.last_tx + KEEPALIVE);
        }
        for next in [self.retry_at, self.defer_hedges, self.probe_after]
            .into_iter()
            .flatten()
        {
            if next > now {
                at = at.min(next);
            }
        }
        if let Some(next) = self
            .proofs
            .as_ref()
            .and_then(|r| r.deadline(now, self.proof_delay()))
        {
            at = at.min(next);
        }
        at
    }

    pub fn fetching(&self) -> bool {
        self.fetch.is_some()
    }

    fn can_fetch(&self) -> bool {
        self.fetch.is_none()
            && self
                .retired
                .as_ref()
                .is_none_or(|r| r.can_resume && r.answered)
            && self.metadata_id != 0
            && self.metadata_size.is_some()
    }

    fn retire_metadata(&mut self, retry: bool) {
        if let Some(fetch) = self.fetch.take() {
            let pending = fetch
                .blocks
                .iter()
                .enumerate()
                .filter_map(|(i, block)| (*block == Block::Requested).then_some(i))
                .collect();
            self.retired = Some(Retired {
                size: fetch.bytes.len(),
                pending,
                can_resume: retry && !fetch.resumed,
                answered: false,
            });
        } else if let Some(r) = &mut self.retired {
            r.can_resume &= retry;
        }
    }

    pub fn start_metadata(&mut self) -> bool {
        if let (Some(n), id @ 1..) = (self.metadata_size, self.metadata_id) {
            let mut fetch = Fetch::new(n, self.retired.take());
            fetch.fill(&mut self.output, id);
            self.fetch = Some(fetch);
            return true;
        }
        false
    }

    pub fn maintain(&mut self, now: Instant, meta: Option<&Metadata>) -> Result<()> {
        if self.retry_at.is_some_and(|at| at <= now) {
            self.retry_at = None;
        }
        if let Some(proofs) = &mut self.proofs {
            proofs.expire(now);
        }
        if !self.handshaken && now.duration_since(self.created) >= HANDSHAKE_TIMEOUT
            || now.duration_since(self.last_rx) >= IDLE_TIMEOUT
            || (now.duration_since(self.queue_progress) >= REQUEST_TIMEOUT
                && self
                    .pending
                    .values()
                    .any(|sent| now >= self.request_deadline(sent)))
        {
            return Err(ErrorKind::TimedOut.into());
        }
        if let Some(m) = meta {
            self.fetch = None;
            self.retired = None;
            self.check_bits(m.pieces.len())?;
        } else if self
            .fetch
            .as_ref()
            .is_some_and(|f| now.duration_since(f.updated) >= METADATA_TIMEOUT)
        {
            return Err(ErrorKind::TimedOut.into());
        }
        if self.handshaken
            && self.output.is_empty()
            && now.duration_since(self.last_tx) >= KEEPALIVE
        {
            self.output.extend_from_slice(&[0; 4]);
        }
        Ok(())
    }

    fn check_bits(&self, count: usize) -> Result<()> {
        let spare = (8 - count % 8) % 8;
        if self.highest.is_some_and(|i| i >= count)
            || (self.bitfield
                && (self.bits.len() != count.div_ceil(8)
                    || self.bits.last().unwrap() & ((1 << spare) - 1) != 0))
        {
            return Err(invalid("invalid bitfield"));
        }
        Ok(())
    }

    pub fn flush(&mut self, shared: &Shared) -> Result<()> {
        if !self.connected {
            return Ok(());
        }
        if self.output.len() > 256 << 10 {
            return Err(invalid("peer write backlog"));
        }
        let mut written = 0;
        while written < self.output.len() {
            match self.socket.write(&self.output[written..]) {
                Ok(0) => return Err(ErrorKind::WriteZero.into()),
                Ok(n) => {
                    self.upload.written(n, shared);
                    written += n;
                    self.last_tx = Instant::now();
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        self.output.drain(..written);
        Ok(())
    }

    pub fn ready(
        peers: &mut Peers,
        id: usize,
        scheduler: &mut Scheduler,
        shared: &Shared,
        buf: &mut [u8],
    ) -> Result<()> {
        let Some(peer) = peers.get_mut(&id) else {
            return Ok(());
        };
        if scheduler.meta().is_some() || !peer.retired.as_ref().is_some_and(|r| r.can_resume) {
            return peer.read(id, scheduler, shared, buf, None);
        }
        // Only a displaced metadata source can require another peer's
        // slot. Keep the ordinary playback path in place in the map.
        let mut peer = peers.remove(&id).unwrap();
        let result = peer.read(id, scheduler, shared, buf, Some(peers));
        peers.insert(id, peer);
        result
    }

    fn read(
        &mut self,
        id: usize,
        scheduler: &mut Scheduler,
        shared: &Shared,
        buf: &mut [u8],
        mut others: Option<&mut Peers>,
    ) -> Result<()> {
        if let Some(e) = self.socket.take_error()? {
            return Err(e);
        }
        self.connected = true;
        // Keep borrowed frame payloads local, so decoding doesn't allocate a
        // separate message or hold the cache lock while receiving from TCP.
        let mut input = std::mem::take(&mut self.input);
        let mut extra = EXTRA_PER_DRAIN;
        loop {
            let n = match self.socket.read(buf) {
                Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok(n) => n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            self.last_rx = Instant::now();
            input.extend_from_slice(&buf[..n]);
            let mut used = 0;
            if !self.handshaken {
                if input.len() < 68 {
                    continue;
                }
                let upgrade = shared.v2_topic().filter(|hash| input[28..48] == **hash);
                if self.mode == Handshake::V2 && upgrade.is_none() {
                    return Err(invalid("wrong v2 identity"));
                }
                self.extended =
                    wire::parse_handshake(&input, upgrade.unwrap_or(&shared.hash), &shared.id)?;
                if upgrade.is_some() {
                    self.proofs = Some(leaves::Requests::default());
                }
                self.handshaken = true;
                let handshake = self.last_rx.duration_since(self.created);
                // Keep the initial queue bounded until a reply provides
                // a reliable payload RTT, even across canceled requests.
                self.speed.fastest = handshake.as_secs_f64().clamp(0.010, 1.0);
                if handshake > Duration::from_millis(30) {
                    self.speed.initial_slots = 8;
                }
                used = 68;
                if self.extended {
                    let meta = scheduler.meta();
                    wire::extension(
                        &mut self.output,
                        meta.map(|m| m.info.len()),
                        meta.is_some_and(|m| m.private),
                        shared
                            .lock()
                            .upload
                            .as_ref()
                            .map(|_| crate::upload::MAX_PENDING),
                    );
                }
            }
            used += self.frames(
                id,
                &input[used..],
                scheduler,
                shared,
                &mut extra,
                others.as_deref_mut(),
            )?;
            input.drain(..used);
            if input.len() > wire::MAX_FRAME {
                return Err(invalid("oversized peer frame"));
            }
        }
        self.input = input;
        Ok(())
    }

    fn frames(
        &mut self,
        id: usize,
        bytes: &[u8],
        scheduler: &mut Scheduler,
        shared: &Shared,
        extra: &mut usize,
        mut others: Option<&mut Peers>,
    ) -> Result<usize> {
        let mut used = 0;
        while let Some((message, n)) = wire::decode(&bytes[used..])? {
            let matched = self.message(id, message, scheduler, shared, others.as_deref_mut())?;
            if !matched {
                *extra = extra
                    .checked_sub(n)
                    .ok_or_else(|| invalid("unsolicited peer flood"))?;
            }
            if self.output.len() > 256 << 10 {
                return Err(invalid("peer write backlog"));
            }
            used += n;
        }
        Ok(used)
    }

    // True only for a block that satisfied a live request.
    fn message(
        &mut self,
        id: usize,
        msg: Message<'_>,
        scheduler: &mut Scheduler,
        shared: &Shared,
        others: Option<&mut Peers>,
    ) -> Result<bool> {
        match msg {
            Message::Interested(interested) => self.upload.interested(interested, &mut self.output),
            Message::Cancel(index, begin, length) => {
                self.upload.cancel(index, begin, length, &mut self.output)
            }
            Message::Request(index, begin, length) => {
                // No v2 uploads. A choked v2 request still needs a reply.
                if self.proofs.is_some() {
                    wire::reject(&mut self.output, index, begin, length);
                } else {
                    self.upload.request(index, begin, length, &mut self.output);
                }
            }
            Message::Reject(index, begin, length) => {
                if self.proofs.is_none() {
                    return Err(invalid("unnegotiated block reject"));
                }
                let meta = scheduler
                    .meta()
                    .ok_or_else(|| invalid("reject before metadata"))?;
                if index as usize >= meta.pieces.len()
                    || begin as usize >= meta.piece_length
                    || begin as usize % BLOCK != 0
                {
                    return Err(invalid("invalid reject coordinates"));
                }
                let offset = index as u64 * meta.piece_length as u64 + begin as u64;
                // Canceled blocks and pre-choke requests may be rejected
                // late. Only a matching live request frees a queue slot.
                if self
                    .pending
                    .get(&offset)
                    .is_some_and(|s| s.length == length as usize)
                {
                    self.pending.remove(&offset);
                    self.speed.canceled(self.last_rx, offset);
                    // Another peer can take the work immediately. Avoid a
                    // request/reject loop when this is the only seed.
                    self.retry_at = Some(self.last_rx + Duration::from_millis(150));
                }
            }
            Message::Hash(kind, body) => {
                if let Some(proofs) = &mut self.proofs {
                    match proofs.message(&mut self.output, kind, body)? {
                        Some(leaves::Response::Page(piece, hashes)) => {
                            if !scheduler.receive_page(shared, piece, hashes) {
                                proofs.disable();
                            } else {
                                self.last_useful = Some(self.last_rx);
                            }
                        }
                        Some(leaves::Response::Layer(piece, query, hashes)) => {
                            scheduler.receive_layer(shared, piece, query, &hashes)?;
                            self.last_useful = Some(self.last_rx);
                        }
                        None => {}
                    }
                }
            }
            Message::Choke => {
                self.choked = true;
                for &offset in self.pending.keys() {
                    self.speed.canceled(self.last_rx, offset);
                }
                self.pending.clear(); // BEP 6 was not negotiated
            }
            Message::Unchoke => {
                self.first_unchoke.get_or_insert(self.last_rx);
                self.choked = false;
            }
            Message::Have(index) => {
                let i = index as usize;
                if scheduler.meta().is_some_and(|m| i >= m.pieces.len()) {
                    return Err(invalid("bad HAVE"));
                }
                if self.bits.len() <= i / 8 {
                    self.bits.resize(i / 8 + 1, 0);
                }
                if !self.has(i) {
                    self.available += 1;
                    self.bits[i / 8] |= 0x80 >> (i % 8);
                }
                self.highest = Some(self.highest.map_or(i, |h| h.max(i)));
            }
            Message::Bitfield(bits) => {
                if self.bitfield || self.highest.is_some() {
                    return Err(invalid("late bitfield"));
                }
                self.bitfield = true;
                self.bits = bits.to_vec();
                self.available = bits.iter().map(|b| b.count_ones() as usize).sum();
                if let Some(meta) = scheduler.meta() {
                    self.check_bits(meta.pieces.len())?;
                }
            }
            Message::Piece { index, begin, data } => {
                let meta = scheduler
                    .meta()
                    .ok_or_else(|| invalid("piece before metadata"))?;
                if index as usize >= meta.pieces.len()
                    || begin as usize >= meta.piece_length
                    || begin as usize % BLOCK != 0
                {
                    return Err(invalid("invalid block coordinates"));
                }
                let offset = index as u64 * meta.piece_length as u64 + begin as u64;
                scheduler.stats.received_bytes += data.len() as u64;
                if let Some(sent) = self.pending.remove(&offset) {
                    if sent.length != data.len() {
                        return Err(invalid("wrong block length"));
                    }
                    let issued = sent.at;
                    self.speed
                        .sample(sent, self.last_rx, self.pending.is_empty());
                    let accepted = scheduler.stats.accepted_bytes;
                    scheduler.receive(shared, id, offset, data)?;
                    if scheduler.stats.accepted_bytes != accepted {
                        self.payload_progress(issued);
                    }
                    return Ok(true);
                } else {
                    // BEP 3 allows data already on the wire to race cancellation.
                    scheduler.stats.discarded_bytes += data.len() as u64;
                }
            }
            Message::Extension {
                metadata_id,
                metadata_size,
                reqq,
            } => {
                if !self.extended {
                    return Err(invalid("extension not negotiated"));
                }
                if let Some(id) = metadata_id {
                    if id == 0 {
                        self.retire_metadata(false);
                    }
                    self.metadata_id = id;
                }
                if let Some(n) = metadata_size {
                    if self.fetch.as_ref().is_some_and(|f| f.bytes.len() != n)
                        || self.retired.as_ref().is_some_and(|r| r.size != n)
                    {
                        return Err(invalid("changed metadata size"));
                    }
                    self.metadata_size = Some(n);
                }
                if let Some(n) = reqq {
                    self.reqq = n.clamp(1, MAX_REQUESTS);
                }
            }
            Message::Metadata { index, total, data } => {
                if scheduler.meta().is_some() {
                    return Ok(false);
                }
                if let Some(r) = &mut self.retired {
                    let Some(i) = r.pending.iter().position(|&x| x == index) else {
                        return Err(invalid("unsolicited late metadata"));
                    };
                    if total != r.size {
                        return Err(invalid("inconsistent metadata"));
                    }
                    if r.can_resume && total <= BLOCK {
                        // A complete dictionary can be verified directly
                        // from the frame without disturbing either slot.
                        let meta = Metadata::from_info(data, shared.hash)?;
                        self.check_bits(meta.pieces.len())?;
                        scheduler.publish(shared, meta)?;
                        self.last_useful = Some(self.last_rx);
                        self.retired = None;
                        return Ok(false);
                    }
                    if !r.can_resume
                        || !others.is_some_and(|peers| reclaim_slot(peers, self.last_rx))
                    {
                        // Both other dictionaries are progressing. Mark
                        // this source eligible if either stalls later.
                        r.pending.swap_remove(i);
                        r.answered = true;
                        return Ok(false);
                    }
                    self.start_metadata();
                }
                let f = self
                    .fetch
                    .as_mut()
                    .ok_or_else(|| invalid("unsolicited metadata"))?;
                if total != f.bytes.len() || f.blocks.get(index) != Some(&Block::Requested) {
                    return Err(invalid("inconsistent metadata"));
                }
                f.bytes[index * BLOCK..index * BLOCK + data.len()].copy_from_slice(data);
                f.blocks[index] = Block::Received;
                f.pending -= 1;
                f.updated = self.last_rx;
                self.last_useful = Some(self.last_rx);
                f.count += 1;
                if f.count == f.blocks.len() {
                    let meta = Metadata::from_info(&f.bytes, shared.hash)?;
                    self.check_bits(meta.pieces.len())?;
                    scheduler.publish(shared, meta)?;
                    self.fetch = None;
                } else {
                    f.fill(&mut self.output, self.metadata_id);
                }
            }
            Message::MetadataReject(index) => {
                let requested = self
                    .fetch
                    .as_ref()
                    .is_some_and(|f| f.blocks.get(index) == Some(&Block::Requested))
                    || self
                        .retired
                        .as_ref()
                        .is_some_and(|r| r.pending.contains(&index));
                if requested {
                    self.retire_metadata(false);
                    self.metadata_size = None;
                }
            }
            Message::MetadataRequest(index) => {
                // A hash-only connection may predate the private flag.
                // Recheck it on every reply, including after host resolution.
                let info = scheduler.meta().filter(|m| !m.private).map(|m| &m.info[..]);
                if self.metadata_served >= 2 * info.map_or(1, |b| b.len().div_ceil(BLOCK)) {
                    return Err(invalid("excessive metadata requests"));
                }
                self.metadata_served += 1;
                wire::metadata_reply(&mut self.output, self.metadata_id, index, info);
            }
            Message::Ignore => {}
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_drain_accepts_full_and_canceled_windows_but_bounds_duplicates() {
        use crate::{Policy, Swarm};
        use std::net::{Ipv4Addr, TcpListener};

        let size = MAX_REQUESTS * BLOCK;
        let torrent = format!(
            "d4:infod6:lengthi{size}e4:name1:x12:piece lengthi{size}e6:pieces20:01234567890123456789ee"
        );
        let pool = Swarm::open(torrent.as_bytes(), None, size, Policy::AttachedOnly).unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let source = Connect::Direct(listener.local_addr().unwrap());
        let mut peer = Peer::new(source, &pool.shared, Handshake::Compatible).unwrap();
        let _remote = listener.accept().unwrap();
        let mut scheduler = Scheduler::default();
        scheduler.observe_metadata(&pool.shared.lock());
        let mut frame = vec![0; BLOCK + 13];
        frame[..4].copy_from_slice(&((BLOCK + 9) as u32).to_be_bytes());
        frame[4] = 7;
        let mut extra = EXTRA_PER_DRAIN;
        for i in 0..MAX_REQUESTS {
            peer.pending.insert(
                (i * BLOCK) as u64,
                peer.speed.request(peer.last_rx, (i * BLOCK) as u64, BLOCK),
            );
        }
        for pass in 0..2 {
            for i in 0..MAX_REQUESTS {
                frame[9..13].copy_from_slice(&((i * BLOCK) as u32).to_be_bytes());
                let n = peer
                    .frames(1, &frame, &mut scheduler, &pool.shared, &mut extra, None)
                    .unwrap();
                assert_eq!(n, frame.len());
            }
            assert_eq!(extra, EXTRA_PER_DRAIN - pass * MAX_REQUESTS * frame.len());
        }
        assert!(peer.pending.is_empty());
        let excess = frame.repeat(extra / frame.len() + 1);
        let err = peer
            .frames(1, &excess, &mut scheduler, &pool.shared, &mut extra, None)
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
    }

    #[test]
    fn host_resolution_at_fetch_timeout_keeps_the_peer() {
        use crate::{scheduler::Peers, Policy, Swarm};
        use sha1::{Digest, Sha1};
        use std::net::{Ipv4Addr, TcpListener};

        let info = b"d6:lengthi1e4:name1:x12:piece lengthi1e6:pieces20:01234567890123456789e";
        let hash = Sha1::digest(info).into();
        for resolve in [false, true] {
            let pool = Swarm::open(&[], Some(hash), BLOCK, Policy::AttachedOnly).unwrap();
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            let source = Connect::Direct(listener.local_addr().unwrap());
            let mut peer = Peer::new(source, &pool.shared, Handshake::Compatible).unwrap();
            let _remote = listener.accept().unwrap();
            peer.handshaken = true;
            peer.metadata_id = 1;
            peer.metadata_size = Some(info.len());
            assert!(peer.start_metadata());
            let expiry = peer.fetch.as_ref().unwrap().updated + Duration::from_secs(4);
            let mut peers = Peers::from([(1, peer)]);
            let mut scheduler = Scheduler::default();
            scheduler.observe_metadata(&pool.shared.lock());
            if resolve {
                pool.provide_metadata(info).unwrap();
            }
            scheduler.schedule(&pool.shared, &mut peers, expiry);
            assert_eq!(peers.contains_key(&1), resolve);
            if resolve {
                assert!(!peers[&1].fetching());
            }
        }
    }

    #[test]
    fn request_timeout_tracks_the_front_batch_only() {
        use crate::{Policy, Swarm};
        use std::net::{Ipv4Addr, TcpListener};

        let pool = Swarm::open(&[], Some([7; 20]), BLOCK, Policy::AttachedOnly).unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let source = Connect::Direct(listener.local_addr().unwrap());
        let mut peer = Peer::new(source, &pool.shared, Handshake::Compatible).unwrap();
        let _remote = listener.accept().unwrap();
        peer.handshaken = true;
        let start = Instant::now();
        peer.send_request(0, BLOCK, BLOCK as u64, start);
        peer.last_rx = start + Duration::from_secs(19);
        peer.payload_progress(start);
        let expiry = peer.last_rx + REQUEST_TIMEOUT;
        assert_eq!(peer.request_deadline(&peer.pending[&0]), expiry);
        assert!(peer.maintain(start + REQUEST_TIMEOUT, None).is_ok());
        // A younger request succeeded while the first batch was skipped.
        peer.last_rx = expiry - Duration::from_millis(1);
        peer.payload_progress(start + Duration::from_secs(1));
        assert_eq!(peer.request_deadline(&peer.pending[&0]), expiry);
        assert_eq!(
            peer.maintain(expiry, None).unwrap_err().kind(),
            ErrorKind::TimedOut
        );
    }

    #[test]
    fn slow_delivery_keeps_one_round_trip_busy_without_counting_the_initial_wait() {
        let t = Instant::now();
        let mut speed = Speed::new();
        speed.initial_slots = 8;
        speed.fastest = 0.5;
        for i in 1..=8 {
            speed.sample(
                speed.request(t, 0, BLOCK),
                t + Duration::from_millis(500 + 83 * i),
                false,
            );
            assert!((8..=11).contains(&speed.capacity(DEFAULT_REQQ)));
        }
        assert!((speed.rate / 1024.0 - 193.0).abs() < 1.0);
    }

    #[test]
    fn only_spaced_deliveries_can_accelerate_the_cold_queue() {
        let t = Instant::now();
        for gap in [0, 8, 50] {
            let mut speed = Speed::new();
            speed.initial_slots = 8;
            for i in 0..8 {
                let at = t + Duration::from_millis(500 + (i / 4) * gap);
                speed.sample(speed.request(t, 0, BLOCK), at, i == 7);
                assert!(speed.capacity(DEFAULT_REQQ) <= 16);
            }
        }
        let mut speed = Speed::new();
        speed.initial_slots = 8;
        for i in 1..=8 {
            let at = t + Duration::from_millis(320 + 2 * i);
            speed.sample(speed.request(t, 0, BLOCK), at, false);
            for limit in [1, 4, 8, 16, DEFAULT_REQQ] {
                assert!(speed.capacity(limit) <= limit);
            }
        }
        assert!((48..=DEFAULT_REQQ).contains(&speed.capacity(MAX_REQUESTS)));
    }

    #[test]
    fn a_canceled_first_window_does_not_permanently_disable_cold_start() {
        let t = Instant::now();
        let mut speed = Speed::new();
        speed.fastest = 0.010;
        speed.canceled(t, 0);
        speed.queued(t);
        speed.canceled(t, 2 * BLOCK as u64);
        for i in 0..3 {
            assert!(!speed.request(t, i * BLOCK as u64, BLOCK).measure_rtt);
        }
        assert!(speed.request(t, 3 * BLOCK as u64, BLOCK).measure_rtt);
        let new = t + Duration::from_millis(300);
        speed.queued(new);
        speed.sample(
            speed.request(new, 0, BLOCK),
            new + Duration::from_millis(320),
            false,
        );
        assert_eq!(speed.fastest, 0.32);
        assert!(speed.pace.is_some());
    }

    #[test]
    fn a_disjoint_seek_can_measure_the_payload_path_immediately() {
        let t = Instant::now();
        let mut speed = Speed::new();
        speed.fastest = 0.01;
        speed.canceled(t, 1 << 20);
        speed.sample(speed.request(t, 1 << 20, BLOCK), t, false);
        assert!(!speed.measured);
        assert_eq!(speed.fastest, 0.01);
        speed.sample(
            speed.request(t, 0, BLOCK),
            t + Duration::from_millis(320),
            false,
        );
        assert!(speed.measured);
        assert_eq!(speed.fastest, 0.32);
        assert!(speed.capacity(DEFAULT_REQQ) > 4);
    }

    #[test]
    fn unqueued_replies_grow_the_pipeline_until_latency_rises_or_a_seek_cancels_it() {
        let t = Instant::now();
        let mut speed = Speed::new();
        for _ in 0..8 {
            speed.sample(
                speed.request(t, 0, BLOCK),
                t + Duration::from_millis(80),
                false,
            );
        }
        assert!(speed.slow_start > 8);
        speed.sample(
            speed.request(t, 0, BLOCK),
            t + Duration::from_millis(150),
            true,
        );
        assert_eq!(speed.slow_start, 0);
        let next = t + Duration::from_millis(160);
        speed.sample(
            speed.request(next, 0, BLOCK),
            next + Duration::from_millis(80),
            true,
        );
        assert!(speed.slow_start > 0);
        let seek = next + Duration::from_millis(81);
        speed.canceled(seek, 0);
        speed.sample(speed.request(seek, 0, BLOCK), seek, true);
        assert_eq!(speed.slow_start, 0);
    }

    #[test]
    fn a_coalesced_burst_counts_every_block_in_the_rate_estimate() {
        let start = Instant::now();
        let mut speed = Speed::new();
        let pending = std::array::from_fn::<_, 4, _>(|_| speed.request(start, 0, BLOCK));
        speed.canceled(start + Duration::from_millis(50), 0);
        for (n, sent) in pending.into_iter().enumerate() {
            speed.sample(sent, start + Duration::from_millis(80), n == 3);
        }
        assert!((speed.rate - 4.0 * BLOCK as f64 / 0.080).abs() < 1.0);
        // A tiny immediate response must not imply unlimited bandwidth.
        let now = start + Duration::from_millis(81);
        speed.canceled(now, 0);
        speed.sample(speed.request(now, 0, BLOCK), now, true);
        assert_eq!(speed.fastest, 0.08);
        assert!(speed.rate < 1e6);
        let later = now + Duration::from_secs(1);
        speed.sample(
            speed.request(later, 0, BLOCK),
            later + Duration::from_millis(60),
            true,
        );
        assert_eq!(speed.fastest, 0.06);
    }
}
