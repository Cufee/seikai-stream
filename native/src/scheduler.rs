//! The playhead owns the queue. Rebuild a short ordered set of verification
//! units on reader movement, keep work still shared by another reader, and
//! take the earliest available block to the peer with the lowest queue time.
use crate::{invalid, peer::Peer, Layout, Metadata, Priority, Shared, State, Stats, BLOCK};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    io::Result,
    sync::Arc,
    time::{Duration, Instant},
};

pub(crate) type Peers = BTreeMap<usize, Peer>;
// With an authenticated block index each verification unit is only 16 KiB.
const MAX_GOALS: usize = 256;
const ROTATE_AFTER: Duration = Duration::from_millis(350);

#[derive(Clone, Copy)]
enum Flight {
    Wait(Instant),
    Hedge(Instant),
    Stale(Instant, usize),
    Rotate {
        victim: usize,
        newer: Option<Instant>,
    },
    Covered,
}

impl Flight {
    // When only one copy has stalled, reserve its slot for a proven
    // source or one that first unchoked after the last try.
    fn pair(self, other: Self) -> Self {
        use Flight::*;
        match (self, other) {
            (Stale(a, i), Stale(b, j)) => Rotate {
                victim: if a <= b { i } else { j },
                newer: None,
            },
            (Stale(_, victim), Wait(t) | Hedge(t)) | (Wait(t) | Hedge(t), Stale(_, victim)) => {
                Rotate {
                    victim,
                    newer: Some(t),
                }
            }
            _ => Covered,
        }
    }
}

// A cold magnet cannot make progress without a piece root. Allow one
// alternate source for a late playhead proof, never for read-ahead.
fn need_proof(
    peers: &Peers,
    now: Instant,
    critical: bool,
    sent: impl Fn(&crate::leaves::Requests) -> Option<Instant>,
) -> bool {
    let mut waiting = false;
    for p in peers.values() {
        if let Some(at) = p.proofs.as_ref().and_then(&sent) {
            if !critical || waiting || now.duration_since(at) < p.proof_delay() {
                return false;
            }
            waiting = true;
        }
    }
    true
}

struct Partial {
    bytes: Vec<u8>,
    received: Vec<bool>,
    remaining: usize,
    contributors: HashSet<usize>,
    last_data: Option<Instant>,
    filled: usize,
}

struct Retry {
    owner: Option<usize>,
    avoid: Option<usize>,
    progress: Instant,
}

impl Partial {
    fn new(length: usize) -> Self {
        let n = length.div_ceil(BLOCK);
        Self {
            bytes: vec![0; length],
            received: vec![false; n],
            remaining: n,
            contributors: HashSet::new(),
            last_data: None,
            filled: 0,
        }
    }
}

#[derive(Default)]
pub(crate) struct Scheduler {
    layout: Option<Arc<Layout>>,
    // Like the verified cache, installed hashes survive a network change.
    // Only peer-supplied pages can be reacquired without a host callback.
    installed: HashMap<usize, Box<[u8]>>,
    peer_pages: VecDeque<usize>,
    reported_missing_layer: bool,
    parts: HashMap<u64, Partial>,
    // A mixed corrupt piece is ambiguous. Retry from a single peer so a
    // second failure can be attributed without blacklisting good sources.
    isolate: HashMap<u64, Retry>,
    pub stats: Stats,
}

// Interleave readers only within the same urgency class. A new seek gets
// the first slot. Walk the lookahead only inside the exact caller range.
fn goals(s: &State, layout: &Layout, budget: usize, ahead: u64, peers: &Peers) -> Vec<u64> {
    let mut ordered = Vec::new();
    let mut seen = HashSet::new();
    // A classic v1 peer cannot retract a HAVE. Keep the offered piece in
    // this same cache budget, and never count it twice against a reader.
    let mut left = budget - s.offer.map_or(0, |key| layout.length(key));
    for priority in [Priority::Play, Priority::Warm, Priority::Idle] {
        let mut windows: Vec<_> = s
            .readers
            .values()
            .rev()
            .filter(|d| d.needs(priority))
            .map(|d| {
                let head = layout.start(d.pos);
                // Players often open a range to EOF and abandon it after
                // parsing a few KiB. Don't queue a whole bandwidth window
                // until the consumer has actually read past the probe.
                let end = match d.priority {
                    Priority::Play if d.pos < d.probe_end => d.probe_end,
                    // A loopback proxy can consume the probe into a TCP
                    // buffer before the player issues its actual seek.
                    // Grow the window only after another sustained read.
                    Priority::Play if d.pos - d.probe_end < 128 << 10 => {
                        d.end.min(d.pos + (64 << 10))
                    }
                    // A sustained reader cannot advance until the current
                    // piece verifies. Leave the next piece eligible so
                    // free slots can overlap its requests with the last
                    // blocks of this one, even when a piece fills the window.
                    Priority::Play if head >= d.probe_end => {
                        let next = head + layout.length(head) as u64;
                        d.end.min((d.pos + ahead).max(next + 1))
                    }
                    _ => d.end.min(d.pos + ahead),
                };
                (head, end, d.waiting)
            })
            .collect();
        if windows.is_empty() {
            continue;
        }
        // When all heads cannot fit, let the oldest blocked consumer make
        // progress before a paused one. An unavailable piece must not hold
        // the last slot while another reader has a source.
        if windows.len() > 1 && windows.iter().map(|w| layout.length(w.0)).sum::<usize>() > left {
            windows.sort_by_cached_key(|&(key, _, waiting)| {
                let piece = (key / layout.meta.piece_length as u64) as usize;
                let available =
                    s.cache.contains(key) || peers.values().any(|p| p.accepting() && p.has(piece));
                (!available, waiting.is_none(), waiting)
            });
        }
        for _ in 0..MAX_GOALS {
            let mut any = false;
            for (cursor, end, _) in &mut windows {
                let start = *cursor;
                if start >= *end {
                    continue;
                }
                any = true;
                let size = layout.length(start);
                *cursor += size as u64;
                if !seen.insert(start) {
                    continue;
                }
                if s.offer != Some(start) {
                    if size > left {
                        continue;
                    }
                    left -= size;
                }
                ordered.push(start);
                if left == 0 || ordered.len() == MAX_GOALS {
                    return ordered;
                }
            }
            if !any {
                break;
            }
        }
    }
    ordered
}

impl Scheduler {
    pub fn meta(&self) -> Option<&Metadata> {
        self.layout.as_ref().map(|l| l.meta.as_ref())
    }

    pub fn observe_metadata(&mut self, state: &State) {
        if self.layout.is_none() {
            self.layout.clone_from(&state.layout);
        }
    }

    pub fn publish(&mut self, shared: &Shared, meta: Metadata) -> Result<()> {
        self.layout = Some(shared.publish(meta, None)?);
        Ok(())
    }

    pub fn clear(&mut self) {
        self.parts.clear();
        self.isolate.clear();
        self.stats.pending_bytes = 0;
        self.stats.peers = 0;
        self.stats.ready_peers = 0;
        self.stats.complete_peers = 0;
    }

    pub fn receive(&mut self, shared: &Shared, id: usize, offset: u64, data: &[u8]) -> Result<()> {
        let layout = self.layout.as_ref().unwrap();
        let start = layout.start(offset);
        let i = (offset - start) as usize;
        let Some(p) = self.parts.get_mut(&start) else {
            self.stats.discarded_bytes += data.len() as u64;
            return Ok(());
        };
        if p.received[i / BLOCK] {
            self.stats.discarded_bytes += data.len() as u64;
            return Ok(());
        }
        p.bytes[i..i + data.len()].copy_from_slice(data);
        p.last_data = Some(Instant::now());
        p.filled += data.len();
        self.stats.accepted_bytes += data.len() as u64;
        p.contributors.insert(id);
        if let Some(retry) = self.isolate.get_mut(&start) {
            retry.progress = Instant::now();
        }
        p.received[i / BLOCK] = true;
        p.remaining -= 1;
        if p.remaining != 0 {
            return Ok(());
        }

        let p = self.parts.remove(&start).unwrap();
        // Hash before taking the reader lock. An untrusted partial block
        // can never enter the visible cache, even during a cancellation.
        if !layout.verify(start, &p.bytes, &self.installed) {
            shared
                .lock()
                .record(crate::EventKind::BadHash, Duration::ZERO);
            self.stats.bad_hashes += 1;
            self.stats.discarded_bytes += p.bytes.len() as u64;
            self.isolate.insert(
                start,
                Retry {
                    owner: None,
                    avoid: None,
                    progress: Instant::now(),
                },
            );
            if p.contributors.len() == 1 {
                return Err(invalid("bad media hash"));
            }
            return Ok(());
        }
        self.isolate.remove(&start);
        self.stats.verified_bytes += p.bytes.len() as u64;
        let mut s = shared.lock();
        if !s.closed {
            s.cache.insert(start, p.bytes);
            s.stats = self.stats;
            shared.changed.notify_all();
        }
        Ok(())
    }

    pub fn receive_layer(
        &mut self,
        shared: &Shared,
        piece: usize,
        query: crate::hybrid::Layer,
        hashes: &[u8],
    ) -> Result<()> {
        if self
            .layout
            .as_ref()
            .and_then(|l| l.tree())
            .is_some_and(|tree| tree.install_layer(piece, query, hashes))
        {
            return Ok(());
        }
        self.stats.bad_hashes += 1;
        shared
            .lock()
            .record(crate::EventKind::BadHash, Duration::ZERO);
        Err(invalid("bad hybrid piece layer proof"))
    }

    // Once the piece root is authenticated, complete media requests
    // continue even when an optional leaf proof is rejected or never arrives.
    pub fn receive_page(&mut self, shared: &Shared, piece: usize, hashes: Box<[u8]>) -> bool {
        let Some(layout) = &self.layout else {
            return false;
        };
        let Some(tree) = layout.tree() else {
            return false;
        };
        if !tree.valid_page(piece, &hashes) {
            self.stats.bad_hashes += 1;
            shared
                .lock()
                .record(crate::EventKind::BadHash, Duration::ZERO);
            return false;
        }
        let mut s = shared.lock();
        if !s.closed
            && !layout.has_page(piece)
            && !s.pending_pages.contains_key(&piece)
            && s.page_bytes + hashes.len() <= crate::PAGE_BUDGET
        {
            // Hybrid swarms take pages exclusively from authenticated
            // peer responses. One milestone tells a host the fast path
            // is working without sending an event for every piece.
            if s.page_bytes == 0 {
                s.record(crate::EventKind::HybridProof, shared.opened.elapsed());
            }
            s.page_bytes += hashes.len();
            s.pending_pages.insert(piece, hashes);
        }
        true
    }

    fn promote_pages(&mut self, layout: &Layout, s: &mut State) {
        while let Some((piece, page)) = s.pending_pages.pop_first() {
            let start = piece as u64 * layout.meta.piece_length as u64;
            assert!(self.installed.insert(piece, page).is_none());
            if layout.tree().is_some() {
                self.peer_pages.push_back(piece);
            }
            layout.set_active(piece, true);
            s.cache.split(start);
            self.isolate.remove(&start);
            if let Some(part) = self.parts.remove(&start) {
                // Recheck blocks received before the proof, including those
                // of a suspect mixed piece. No unverified bytes are exposed.
                for (slot, data) in part.bytes.chunks(BLOCK).enumerate() {
                    if !part.received[slot] {
                        continue;
                    }
                    let offset = start + (slot * BLOCK) as u64;
                    if layout.verify(offset, data, &self.installed) {
                        self.stats.verified_bytes += data.len() as u64;
                        s.cache.insert(offset, data.to_vec());
                    } else {
                        s.record(crate::EventKind::BadHash, Duration::ZERO);
                        self.stats.bad_hashes += 1;
                        self.stats.discarded_bytes += data.len() as u64;
                    }
                }
            }
        }
        s.stats = self.stats;
    }

    // Keep the proof budget useful on long streams. A sparse cache hit or
    // outstanding block still depends on its piece having a 16 KiB stride.
    // Never change it underneath those blocks or an active reader's head.
    fn recycle_pages(&mut self, s: &mut State, layout: &Layout, budget: usize, target: usize) {
        let pl = layout.meta.piece_length as u64;
        let busy: HashSet<usize> = self
            .parts
            .keys()
            .chain(self.isolate.keys())
            .map(|&start| (start / pl) as usize)
            .collect();
        // Bound work per wake even if every candidate is in use.
        for _ in 0..self.peer_pages.len().min(MAX_GOALS) {
            if s.page_bytes <= target {
                break;
            }
            let piece = self.peer_pages.pop_front().unwrap();
            let start = piece as u64 * pl;
            let end = start + pl;
            if busy.contains(&piece)
                || s.cache.has_blocks(start, end)
                || s.readers.values().any(|d| {
                    // A small cache may fit only indexed units. Preserve
                    // that guarantee for the entire outstanding range.
                    d.pos < d.end
                        && d.pos < end
                        && d.end > start
                        && (d.pos >= start || budget < layout.meta.piece_length)
                })
            {
                self.peer_pages.push_back(piece);
                continue;
            }
            s.page_bytes -= self.installed.remove(&piece).unwrap().len();
            layout.set_active(piece, false);
        }
    }

    pub fn schedule(
        &mut self,
        shared: &Shared,
        peers: &mut Peers,
        now: Instant,
    ) -> Option<Instant> {
        // A provider may have resolved the hash during socket processing.
        // Retire stale metadata fetches before testing their timeouts. Keep
        // socket closes outside the reader lock, even on the expiry path.
        if self.layout.is_none() {
            self.observe_metadata(&shared.lock());
        }
        peers.retain(|_, p| p.maintain(now, self.meta()).is_ok());
        self.layout.as_ref()?;
        let mut next = None;
        let mut wake = |at: Instant| {
            if at > now {
                next = Some(next.map_or(at, |old: Instant| old.min(at)));
            }
        };
        // A host result or another peer may authenticate a root before
        // the original peer answers. Reuse its already received leaves.
        if shared.hybrid_pin.is_some() {
            let layout = self.layout.clone().unwrap();
            let tree = layout.tree().unwrap();
            for r in peers.values_mut().filter_map(|p| p.proofs.as_mut()) {
                while let Some((piece, page)) = r.take_complete(tree) {
                    if !self.receive_page(shared, piece, page) {
                        r.disable();
                    }
                }
            }
        }
        let rate: f64 = peers.values().filter(|p| !p.choked).map(Peer::rate).sum();
        let ahead = ((rate * 0.4) as u64).clamp(128 << 10, (MAX_GOALS * BLOCK) as u64);
        let (layout, mut targets, heads, probe, opening, mut spare, proof_space) = {
            let mut s = shared.lock();
            self.layout.clone_from(&s.layout);
            let layout = self.layout.clone()?;
            if !s.pending_pages.is_empty() {
                self.promote_pages(&layout, &mut s);
                shared.changed.notify_all();
            }
            if !self.peer_pages.is_empty() && s.page_bytes > crate::PAGE_BUDGET - crate::MAX_PAGE {
                self.recycle_pages(
                    &mut s,
                    &layout,
                    shared.budget,
                    crate::PAGE_BUDGET - 2 * crate::MAX_PAGE,
                );
            }
            // A grant on any swarm sharing this budget may have spent
            // the last byte. Release the pin before reserving new reads.
            if s.offer.is_some()
                && (s.upload.as_ref().is_none_or(|b| b.spent())
                    || !peers.values().any(|p| p.upload.holds_offer()))
            {
                s.offer = None;
            }
            let ordered = goals(&s, &layout, shared.budget, ahead, peers);
            let (cached, targets): (Vec<_>, Vec<_>) =
                ordered.into_iter().partition(|&k| s.cache.contains(k));
            let reserve: usize = targets.iter().map(|&k| layout.length(k)).sum();
            let pinned = cached.into_iter().chain(s.offer).collect();
            s.cache.reserve(shared.budget - reserve, &pinned);
            // Fetch a warm resume block first if its proof is racing the
            // download. The newest live playhead always wins ties.
            let mut heads = HashMap::new();
            for priority in [Priority::Warm, Priority::Play] {
                if priority == Priority::Warm && !layout.has_index() {
                    continue;
                }
                for d in s.readers.values().filter(|d| d.needs(priority)) {
                    let key = layout.start(d.pos);
                    heads.insert(key, (priority, (d.pos - key) as usize / BLOCK));
                }
            }
            // A decoder can leave the old HTTP connection open until it
            // receives the first bytes of the replacement. Promote the
            // entire short probe, even across a verification boundary.
            let probe = s
                .readers
                .values()
                .rev()
                .find(|d| d.needs(Priority::Play))
                .filter(|d| d.pos < d.probe_end);
            let opening = probe
                .and_then(|d| d.first_read)
                .map(|at| at + Duration::from_millis(250))
                .filter(|&at| at > now);
            let probe = probe.map_or(0..0, |d| layout.start(d.pos)..d.probe_end);
            let spare = (shared.budget - reserve - s.cache.bytes).min(8 << 20);
            (
                layout,
                targets,
                heads,
                probe,
                opening,
                spare,
                crate::PAGE_BUDGET - s.page_bytes,
            )
        };
        let tier = |start: &u64| {
            if probe.contains(start) {
                0
            } else if matches!(heads.get(start), Some((Priority::Play, _))) {
                1
            } else {
                2
            }
        };
        if !probe.is_empty() && heads.len() > 1 {
            targets.sort_by_key(tier);
        }
        let wanted: HashSet<u64> = targets.iter().copied().collect();
        // MP4 commonly closes the head, reads the tail and immediately
        // reopens the head. Cancel unwanted wire requests at once, but let
        // recent partials survive that gap in otherwise unused cache space.
        self.parts.retain(|key, part| {
            if wanted.contains(key) {
                return true;
            }
            if part.bytes.len() <= spare && !self.isolate.contains_key(key) {
                if let Some(until) = part
                    .last_data
                    .map(|at| at + Duration::from_secs(2))
                    .filter(|&at| at > now)
                {
                    wake(until);
                    spare -= part.bytes.len();
                    return true;
                }
            }
            self.stats.discarded_bytes += part.filled as u64;
            false
        });
        self.isolate.retain(|k, _| wanted.contains(k));
        let pl = layout.meta.piece_length as u64;
        for (&start, retry) in &mut self.isolate {
            let Some(id) = retry.owner else { continue };
            let gone = peers.get(&id).is_none_or(|p| !p.accepting());
            let deadline = retry.progress + Duration::from_secs(2);
            wake(deadline);
            let stalled = now >= deadline
                && peers.iter().any(|(&other, p)| {
                    other != id && p.accepting() && p.has((start / pl) as usize)
                });
            if gone || stalled {
                // Discard the whole attempt before switching its owner.
                // Never attribute a mixed piece to its final contributor.
                self.parts.remove(&start);
                retry.owner = None;
                retry.avoid = Some(id);
            }
        }
        let competing = peers.values().filter(|p| p.accepting()).nth(1).is_some();
        let mut inflight = HashMap::<u64, Flight>::new();
        for (&id, p) in peers.iter_mut() {
            if p.pending.is_empty() {
                continue;
            }
            let delay = p.hedge_delay();
            let rotate = delay.max(ROTATE_AFTER).max(p.first_response_grace());
            let silent_at = p.last_payload.map_or(now, |t| t + rotate);
            let quiet_at = p.last_rx + Duration::from_millis(45);
            let stall = p.stall_delay();
            let mut overdue = false;
            self.stats.cancels += p.retain_requests(now, pl, |offset, sent| {
                let start = layout.start(offset);
                let slot = (offset - start) as usize / BLOCK;
                // An already outstanding wire request stays valid when a
                // proof promotes its piece to independent block verification.
                if wanted.contains(&start) && layout.has_page((offset / pl) as usize) {
                    self.parts
                        .entry(start)
                        .or_insert_with(|| Partial::new(layout.length(start)));
                }
                let part = self.parts.get(&start).filter(|_| wanted.contains(&start));
                // A canceled request can leave an empty queue looking
                // faster than an active seed. Remember missed deadlines
                // while the data is still wanted, never on a seek alone.
                let overdue_at = (sent.at + rotate).max(silent_at);
                overdue |= part.is_some() && now >= overdue_at;
                if part.is_none_or(|v| v.received[slot]) {
                    return false;
                }
                // Traffic on other blocks can defer a rotation for up to
                // two seconds. Keepalives never count as payload progress.
                let probe_at = sent.at + Duration::from_secs(2);
                let rotate_at = overdue_at.min(probe_at);
                let mut hedge_at = sent.at + delay;
                if tier(&start) < 2 {
                    hedge_at = hedge_at.min((sent.at + stall).max(quiet_at));
                }
                if competing {
                    wake(hedge_at);
                    wake(overdue_at);
                    wake(probe_at);
                }
                let flight = if now >= rotate_at {
                    Flight::Stale(sent.at, id)
                } else if now >= hedge_at {
                    Flight::Hedge(sent.at)
                } else {
                    Flight::Wait(sent.at)
                };
                inflight
                    .entry(offset)
                    .and_modify(|first| *first = first.pair(flight))
                    .or_insert(flight);
                true
            });
            if overdue {
                p.missed_deadline(now);
            }
        }

        let mut free = 0;
        let mut any_slow = false;
        let mut preempted = false;
        for p in peers.values_mut() {
            p.retired_blocks
                .retain(|offset| inflight.contains_key(offset));
            any_slow |= p.probe_after.is_some();
            free += p.free_slots();
        }
        for (rank, &start) in targets.iter().enumerate() {
            let priority = tier(&start);
            let critical = priority < 2;
            if let Some(until) = opening.filter(|_| !critical) {
                // Leave overlapping requests alone. Avoid refilling the
                // previous stream until the replacement has had a turn.
                wake(until);
                continue;
            }
            let piece = (start / pl) as usize;
            let length = layout.length(start);
            let mut pipeline = None;
            if let Some(query) = layout.tree().and_then(|tree| tree.layer(piece)) {
                // A hybrid magnet has no piece layers. Ask only for the
                // group that covers this demand. A provider can also fill
                // it while the request is in flight, even on a v1 socket.
                let busy = |p: &Peer| !p.accepting() || p.pending.len() >= p.capacity();
                if need_proof(peers, now, critical, |r| r.pending_layer(query)) {
                    let source = peers
                        .values_mut()
                        .filter(|p| {
                            p.has(piece)
                                && p.proofs
                                    .as_ref()
                                    .is_some_and(|r| r.can_ask_layer(query, now))
                        })
                        .min_by(|a, b| {
                            busy(a)
                                .cmp(&busy(b))
                                .then_with(|| a.eta().total_cmp(&b.eta()))
                        });
                    if let Some(p) = source {
                        p.proofs
                            .as_mut()
                            .unwrap()
                            .ask_layer(&mut p.output, piece, query, now);
                    } else if !self.reported_missing_layer
                        && heads.contains_key(&start)
                        && peers.values().any(|p| p.has(piece) && p.accepting())
                        && !peers.values().any(|p| p.has(piece) && p.proofs.is_some())
                    {
                        // A v1-only connection can transfer the bytes but
                        // cannot prove the piece root. Tell the host once.
                        self.reported_missing_layer = true;
                        shared
                            .lock()
                            .record(crate::EventKind::NeedPieceLayers, Duration::ZERO);
                    }
                }
                // Hash requests are allowed while choked. Once unchoked,
                // overlap one playhead block with the outstanding proof on
                // that same connection, even if it started in an earlier poll.
                // The partial unit cannot finish before authentication.
                if length <= BLOCK || !heads.contains_key(&start) || self.parts.contains_key(&start)
                {
                    continue;
                }
                let Some((&id, _)) = peers.iter().find(|(_, p)| {
                    !busy(p)
                        && p.has(piece)
                        && p.proofs
                            .as_ref()
                            .is_some_and(|r| r.requested_layer_for(piece))
                }) else {
                    continue;
                };
                pipeline = Some(id);
            }
            if free == 0 && !critical {
                break;
            }
            // Ask once for a play or warm head, next to its data request.
            // V1 peers never receive BEP 52 messages, even in hybrid mode.
            let mut proof = layout.tree().and_then(|tree| {
                if length <= BLOCK
                    || !heads.contains_key(&start)
                    || !need_proof(peers, now, critical, |r| r.pending(piece))
                {
                    return None;
                }
                tree.leaves(piece).filter(|l| l.count * 32 <= proof_space)
            });
            let mut isolation = self.isolate.get_mut(&start);
            let mut part = self.parts.get_mut(&start);
            // Leave a saturated but productive queue time to drain. If it
            // stalls, goes away, or lacks this piece, use every alternative.
            let prefer_active = any_slow
                && pipeline.is_none()
                && isolation.is_none()
                && peers
                    .values()
                    .any(|p| p.accepting() && p.has(piece) && p.probe_after.is_none());
            // Ask for the block containing the playhead first. If a proof
            // arrives mid-flight this is immediately useful, while ordinary
            // torrents still have to verify the entire piece.
            let first = heads.get(&start).map_or(0, |&(_, slot)| slot);
            let slots = length.div_ceil(BLOCK);
            let limit = if pipeline.is_some() { 1 } else { slots };
            for slot in (first..slots).chain(0..first).take(limit) {
                if part.as_ref().is_some_and(|p| p.received[slot]) {
                    continue;
                }
                let offset = start + (slot * BLOCK) as u64;
                let n = (length - slot * BLOCK).min(BLOCK);
                let may_hedge = rank < 2 && isolation.is_none();
                let (hedge, replace, newer) = match inflight.get(&offset) {
                    None => (false, None, None),
                    Some(Flight::Hedge(_) | Flight::Stale(..)) if may_hedge => (true, None, None),
                    Some(&Flight::Rotate { victim, newer })
                        if may_hedge && critical && pipeline.is_none() =>
                    {
                        (true, Some(victim), newer)
                    }
                    _ => continue,
                };
                let pinned = isolation.as_ref().and_then(|r| r.owner);
                let avoid = isolation.as_ref().and_then(|r| r.avoid);
                let best = peers
                    .iter()
                    .filter(|(&id, p)| {
                        p.accepting()
                            && p.has(piece)
                            && (!prefer_active || !p.defer_probe(now))
                            && pipeline.is_none_or(|source| source == id)
                            && pinned.is_none_or(|owner| owner == id)
                            && (!hedge
                                || (!p.pending.contains_key(&offset)
                                    && newer.is_none_or(|at| {
                                        p.first_unchoke.is_some_and(|t| t > at)
                                            || p.recent_payload(now)
                                    })
                                    && p.can_hedge(now, |old| {
                                        critical && tier(&layout.start(old)) == 2
                                    })
                                    && !p.retired_blocks.contains(&offset)))
                    })
                    .filter_map(|(&id, p)| {
                        let preempt = if p.pending.len() < p.capacity() {
                            None
                        } else if critical {
                            // Only preempt strictly lower tiers. Otherwise
                            // the old reader can immediately cancel work
                            // just issued to satisfy its replacement.
                            Some(
                                *p.pending
                                    .keys()
                                    .filter(|&&k| tier(&layout.start(k)) > priority)
                                    .max_by_key(|&&k| (tier(&layout.start(k)), k))?,
                            )
                        } else {
                            return None;
                        };
                        Some((id, p, preempt))
                    })
                    .min_by(|(i, a, x), (j, b, y)| {
                        // A fresh connection's placeholder rate should not
                        // outrank a seed that just delivered another block.
                        let untested = |p: &Peer| hedge && !p.recent_payload(now);
                        (Some(*i) == avoid, x.is_some(), untested(a))
                            .cmp(&(Some(*j) == avoid, y.is_some(), untested(b)))
                            .then_with(|| a.eta().total_cmp(&b.eta()))
                            // Give an equally fast new arrival a turn.
                            .then_with(|| if hedge { j.cmp(i) } else { i.cmp(j) })
                    })
                    .map(|(id, _, preempt)| (id, preempt));
                let Some((id, preempt)) = best else {
                    if hedge {
                        continue;
                    }
                    break;
                };
                if let Some(retry) = isolation.as_mut() {
                    if retry.owner.is_none() {
                        retry.owner = Some(id);
                        retry.progress = now;
                    }
                }
                // Commit only with an eligible replacement and a real slot.
                // Keep the other copy live, even if CANCEL races its reply.
                if let Some(victim) = replace {
                    let p = peers.get_mut(&victim).unwrap();
                    free -= p.free_slots();
                    p.cancel_request(offset, pl, now);
                    free += p.free_slots();
                    p.retired_blocks.insert(offset);
                    self.stats.cancels += 1;
                }
                let p = peers.get_mut(&id).unwrap();
                if let Some(old) = preempt {
                    p.cancel_request(old, pl, now);
                    // A later playhead can still see this offset. Its
                    // previous pair is invalid until the next poll.
                    inflight.insert(old, Flight::Covered);
                    preempted = true;
                    self.stats.cancels += 1;
                } else {
                    free -= 1;
                }
                p.send_request(offset, n, pl, now);
                if competing {
                    let delay = p.hedge_delay();
                    wake(
                        now + if critical {
                            delay.min(p.stall_delay())
                        } else {
                            delay
                        },
                    );
                }
                if let (Some(leaves), Some(r)) = (proof, p.proofs.as_mut()) {
                    if r.ask(&mut p.output, piece, leaves, now) {
                        proof = None;
                    }
                }
                self.stats.requests += 1;
                if hedge {
                    self.stats.hedges += 1;
                }
                if part.is_none() {
                    part = Some(
                        self.parts
                            .entry(start)
                            .or_insert_with(|| Partial::new(length)),
                    );
                }
                if free == 0 && !critical {
                    break;
                }
            }
            // The fastest data source may be v1 only. Hash requests are
            // independent of choking and can use another peer's v2 tree.
            if let Some(leaves) = proof.filter(|_| pipeline.is_none()) {
                for p in peers.values_mut().filter(|p| p.has(piece)) {
                    if let Some(r) = &mut p.proofs {
                        if r.ask(&mut p.output, piece, leaves, now) {
                            break;
                        }
                    }
                }
            }
        }
        self.stats.pending_bytes = 0;
        for p in peers.values() {
            for sent in p.pending.values() {
                self.stats.pending_bytes += sent.length as u64;
                wake(p.request_deadline(sent));
            }
        }
        // A preempted block can be reassigned once the old flight map
        // has been rebuilt, even if every connected source stays quiet.
        if preempted {
            Some(now)
        } else {
            next
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{hybrid::Hybrid, Demand};
    use sha2::{Digest, Sha256};

    #[test]
    fn recycle_and_reacquire_hybrid_pages_without_invalidating_sparse_reads() {
        // Four independently addressable 32 KiB pieces with identical data.
        let block = vec![9; BLOCK];
        let page = Sha256::digest(&block).repeat(2);
        let piece = Sha256::digest(&page);
        let root = Sha256::digest(Sha256::digest(piece.repeat(2)).repeat(2));
        let torrent = [
            b"d4:infod9:file treed1:xd0:d6:lengthi131072e11:pieces root32:".as_slice(),
            &root,
            b"eee6:lengthi131072e12:meta versioni2e4:name1:x12:piece lengthi32768e6:pieces80:",
            &[0; 80],
            b"e12:piece layersd32:",
            &root,
            b"128:",
            &piece.repeat(4),
            b"ee",
        ]
        .concat();
        let meta = Metadata::from_torrent(&torrent).unwrap();
        let tree = Hybrid::new(&meta, &torrent, &Sha256::digest(&meta.info).into()).unwrap();
        let layout = Layout::hybrid(meta, tree);
        let mut s = State::default();
        let mut scheduler = Scheduler::default();
        let install = |s: &mut State, piece| {
            assert!(layout.tree().unwrap().valid_page(piece, &page));
            s.pending_pages
                .insert(piece, page.clone().into_boxed_slice());
            s.page_bytes += page.len();
        };
        for piece in 0..4 {
            install(&mut s, piece);
        }
        scheduler.promote_pages(&layout, &mut s);
        let pl = layout.meta.piece_length as u64;
        s.cache.insert(pl / 2, block.clone());
        scheduler.parts.insert(pl, Partial::new(BLOCK));
        s.readers.insert(
            1,
            Demand {
                pos: 2 * pl,
                end: 4 * pl,
                probe_end: 3 * pl,
                priority: Priority::Play,
                cache_only: false,
                waiting: None,
                first_read: None,
            },
        );
        // Without room for fallback the caller relies on all remaining
        // pieces staying indexed. The tail in piece 0 is also pinned.
        scheduler.recycle_pages(&mut s, &layout, BLOCK, 0);
        assert_eq!(s.page_bytes, 4 * page.len());
        scheduler.recycle_pages(&mut s, &layout, 4 * BLOCK, 0);
        assert_eq!(s.page_bytes, 3 * page.len());
        assert!(!layout.has_page(3));
        assert_eq!(layout.length(3 * pl), 2 * BLOCK);
        assert_eq!(s.cache.buffered(&layout, pl / 2, pl), pl / 2);
        assert!(layout.verify(3 * pl, &block.repeat(2), &scheduler.installed));
        assert!(!layout.verify(3 * pl, &block, &scheduler.installed));
        s.cache.reserve(0, &HashSet::new());
        scheduler.recycle_pages(&mut s, &layout, 4 * BLOCK, 0);
        assert!(!layout.has_page(0));
        assert!(layout.has_page(1) && layout.has_page(2));
        install(&mut s, 0);
        scheduler.promote_pages(&layout, &mut s);
        assert_eq!(layout.length(0), BLOCK);
        assert!(layout.verify(0, &block, &scheduler.installed));
        assert_eq!(scheduler.installed.len(), 3);
        assert_eq!(s.page_bytes, 3 * page.len());
    }
}
