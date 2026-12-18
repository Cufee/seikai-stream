//! Opt-in, cache-only v1 uploads on the swarm's existing connections.
//! Never read disk, start a download, or advertise a partial piece.
use crate::{invalid, scheduler::Peers, Shared, BLOCK, MAX_PEERS};
use std::{
    collections::VecDeque,
    io::Result,
    sync::{atomic::Ordering, Arc, Mutex, MutexGuard, Weak},
    time::{Duration, Instant},
};

const SCALE: u128 = 1_000_000_000;
const BURST: u128 = BLOCK as u128 * SCALE;
// BEP 10 has a common default of 250. Store only request coordinates.
pub(crate) const MAX_PENDING: usize = 256;

/// A lifetime media payload ceiling shared by any number of swarms.
/// Reservations are conservative. A canceled or failed frame may use
/// allowance without putting all its payload on the wire.
#[derive(Clone)]
pub struct UploadBudget(Arc<Mutex<Allowance>>);

struct Allowance {
    limit: u64,
    used: u64,
    rate: u64,
    credit: u128,
    at: Instant,
    workers: Vec<Weak<Shared>>,
}

#[derive(Debug, PartialEq)]
enum Grant {
    Send,
    Wait(Duration),
    Denied,
}

impl UploadBudget {
    /// A zero rate disables rate shaping. A nonzero rate starts with
    /// one block of credit, shared across all attached swarms.
    pub fn new(max_bytes: u64, bytes_per_second: u64) -> Result<Self> {
        if max_bytes == 0 {
            return Err(invalid("empty upload allowance"));
        }
        Ok(Self(Arc::new(Mutex::new(Allowance {
            limit: max_bytes,
            used: 0,
            rate: bytes_per_second,
            credit: BURST,
            at: Instant::now(),
            workers: Vec::new(),
        }))))
    }

    fn lock(&self) -> MutexGuard<'_, Allowance> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn used(&self) -> u64 {
        self.lock().used
    }

    pub(crate) fn spent(&self) -> bool {
        let q = self.lock();
        q.used == q.limit
    }

    pub(crate) fn watch(&self, swarm: &Arc<Shared>, enabled: bool) {
        let worker = Arc::downgrade(swarm);
        let mut q = self.lock();
        q.workers
            .retain(|w| w.strong_count() != 0 && !w.ptr_eq(&worker));
        if enabled && q.used < q.limit {
            q.workers.push(worker);
        }
    }

    fn grant(&self, length: u32, now: Instant) -> Grant {
        let mut q = self.lock();
        if u64::from(length) > q.limit - q.used {
            return Grant::Denied;
        }
        if q.rate != 0 {
            // Different workers can arrive in a different order from
            // their clock samples. Never credit the same interval twice.
            let rate = u128::from(q.rate);
            let elapsed = now.saturating_duration_since(q.at).as_nanos();
            q.at = q.at.max(now);
            q.credit = q
                .credit
                .saturating_add(elapsed.saturating_mul(rate))
                .min(BURST);
            let cost = u128::from(length) * SCALE;
            if q.credit < cost {
                return Grant::Wait(Duration::from_nanos((cost - q.credit).div_ceil(rate) as u64));
            }
            q.credit -= cost;
        }
        q.used += u64::from(length);
        if q.used == q.limit {
            // Another swarm may be waiting for the cache space pinned
            // by its advertised piece. Never wake it under the budget lock.
            let workers = std::mem::take(&mut q.workers);
            drop(q);
            for worker in workers.into_iter().filter_map(|w| w.upgrade()) {
                worker.notify_worker();
            }
        }
        Grant::Send
    }
}

#[derive(Clone, Copy, PartialEq)]
struct Request {
    index: u32,
    begin: u32,
    length: u32,
}

// Incoming requests stay as small coordinates until control traffic has
// drained. At most one media frame per peer can be committed at a time.
#[derive(Default)]
pub(crate) struct Uplink {
    advertised: Option<(u32, usize)>,
    interested: bool,
    unchoked: bool,
    blocked: bool,
    pending: VecDeque<Request>,
    frame: Option<(Request, usize)>,
}

impl Uplink {
    pub fn holds_offer(&self) -> bool {
        self.advertised.is_some() && !self.blocked
    }

    // For a complete single-piece torrent a late HAVE makes some clients
    // disconnect as redundant before sending INTERESTED. Advertise the
    // verified seed in the first post-handshake message instead.
    pub fn initial_seed(shared: &Shared, out: &mut Vec<u8>) -> Option<Self> {
        let mut s = shared.lock();
        if !s.online || s.closed || s.upload.as_ref()?.spent() {
            return None;
        }
        let layout = s.layout.as_ref()?;
        if layout.meta.pieces.len() != 1 {
            return None;
        }
        let size = layout.length(0);
        if s.cache.verified(0)?.len() != size {
            return None;
        }
        s.offer = Some(0);
        out.extend_from_slice(&[0, 0, 0, 2, 5, 0x80]);
        Some(Self {
            advertised: Some((0, size)),
            ..Self::default()
        })
    }

    fn choke(&mut self, out: &mut Vec<u8>) {
        if self.unchoked {
            out.extend_from_slice(&[0, 0, 0, 1, 0]);
            self.unchoked = false;
        }
        self.pending.clear();
    }

    pub fn interested(&mut self, interested: bool, out: &mut Vec<u8>) {
        self.interested = interested;
        if !interested {
            self.choke(out);
        }
    }

    pub fn request(&mut self, index: u32, begin: u32, length: u32, out: &mut Vec<u8>) {
        if !self.unchoked {
            return;
        }
        let req = Request {
            index,
            begin,
            length,
        };
        if self.pending.contains(&req) {
            return;
        }
        if !self
            .advertised
            .is_some_and(|(i, size)| i == index && begin as u64 + length as u64 <= size as u64)
        {
            self.blocked = true;
            self.choke(out);
        } else if self.pending.len() == MAX_PENDING {
            // A BEP 3 choke clears the outstanding queue. Allow retry
            // without keeping a permanent ban for a legitimate burst.
            self.choke(out);
        } else {
            self.pending.push_back(req);
        }
    }

    pub fn cancel(&mut self, index: u32, begin: u32, length: u32, out: &mut Vec<u8>) {
        let req = Request {
            index,
            begin,
            length,
        };
        self.pending.retain(|r| *r != req);
        if let Some((active, remaining)) = self.frame {
            // Never truncate a partially transmitted frame.
            if active == req && remaining == length as usize + 13 {
                out.drain(..remaining);
                self.frame = None;
            }
        }
    }

    pub fn written(&mut self, n: usize, shared: &Shared) {
        let Some((req, remaining)) = self.frame else {
            return;
        };
        let payload = req.length as usize;
        let left = remaining.saturating_sub(n);
        let sent = remaining.min(payload) - left.min(payload);
        shared.uploaded.fetch_add(sent as u64, Ordering::Relaxed);
        self.frame = (left != 0).then_some((req, left));
    }

    fn send(&mut self, out: &mut Vec<u8>, request: Request, payload: &[u8]) {
        debug_assert!(out.is_empty() && self.frame.is_none());
        self.pending.pop_front();
        self.frame = Some((request, 13 + payload.len()));
        out.extend_from_slice(&(request.length + 9).to_be_bytes());
        out.push(7);
        out.extend_from_slice(&request.index.to_be_bytes());
        out.extend_from_slice(&request.begin.to_be_bytes());
        out.extend_from_slice(payload);
    }
}

// Classic peers have no general way to retract a HAVE. Offer one verified
// piece to the current connections, keeping it in the ordinary cache.
// Leave space for at least one complete playback piece on multi-piece files.
fn select(shared: &Shared, peers: &Peers, spent: bool) -> Option<(u64, u32, usize)> {
    let mut s = shared.lock();
    if spent || !s.online || s.closed || peers.is_empty() {
        s.offer = None;
        return None;
    }
    let layout = s.layout.as_ref()?;
    let pl = layout.meta.piece_length as u64;
    let previous = s
        .offer
        .filter(|_| peers.values().any(|p| p.upload.holds_offer()));
    let key = previous.or_else(|| {
        s.cache.recent().take(64).find(|&key| {
            let index = (key / pl) as usize;
            let size = layout.length(key);
            (layout.meta.pieces.len() == 1 || size + pl as usize <= shared.budget)
                && s.cache
                    .verified(key)
                    .is_some_and(|bytes| bytes.len() == size)
                && peers
                    .values()
                    .any(|p| p.handshaken && !p.upload.blocked && !p.has(index))
        })
    });
    let Some(key) = key else {
        s.offer = None;
        return None;
    };
    let size = layout.length(key);
    s.offer = Some(key);
    Some((key, (key / pl) as u32, size))
}

// Run once after all download control traffic has had a chance to flush.
// Sleep on the worker poll, never on the player or a separate network path.
pub(crate) fn serve(
    shared: &Shared,
    peers: &mut Peers,
    budget: &UploadBudget,
    last_grant: &mut usize,
    now: Instant,
) -> Option<Duration> {
    let offer = select(shared, peers, budget.spent());
    let mut next = None;
    // Start after the last recipient so a rate-limited first connection
    // cannot consume every refill. Skip sockets with unsent control data.
    let mut ready = [0; MAX_PEERS];
    let mut count = 0;
    for (&id, p) in peers.iter() {
        if p.handshaken && p.output.is_empty() {
            ready[count] = id;
            count += 1;
        }
    }
    let ready = &ready[..count];
    let pivot = ready.partition_point(|id| id <= last_grant);
    for id in ready[pivot..].iter().chain(&ready[..pivot]) {
        let p = peers.get_mut(id).unwrap();
        let lacks_piece = offer.is_some_and(|(_, index, _)| !p.has(index as usize));
        let u = &mut p.upload;
        if let Some((key, index, size)) = offer {
            if u.advertised.is_none() && !u.blocked && lacks_piece {
                p.output.extend_from_slice(&[0, 0, 0, 5, 4]);
                p.output.extend_from_slice(&index.to_be_bytes());
                u.advertised = Some((index, size));
            }
            if u.advertised.is_some() && u.interested && !u.blocked && !u.unchoked {
                p.output.extend_from_slice(&[0, 0, 0, 1, 1]);
                u.unchoked = true;
            }
            if let Some(req) = u.pending.front().copied() {
                match budget.grant(req.length, now) {
                    Grant::Denied => {
                        u.blocked = true;
                        u.choke(&mut p.output);
                        next = Some(Duration::ZERO);
                    }
                    Grant::Wait(delay) => {
                        next = Some(next.map_or(delay, |d: Duration| d.min(delay)))
                    }
                    Grant::Send => {
                        let s = shared.lock();
                        let Some(bytes) = s.cache.verified(key) else {
                            peers.remove(id);
                            continue;
                        };
                        *last_grant = *id;
                        let start = req.begin as usize;
                        u.send(
                            &mut p.output,
                            req,
                            &bytes[start..start + req.length as usize],
                        );
                        if !u.pending.is_empty() {
                            next = Some(Duration::ZERO);
                        }
                    }
                }
            }
        }
        if offer.is_none() || (u.unchoked && budget.spent()) {
            u.choke(&mut p.output);
        }
        if p.flush(shared).is_err() {
            peers.remove(id);
        }
    }
    next
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_request_window_deduplicates_and_recovers_after_overflow() {
        let mut u = Uplink {
            advertised: Some((0, (MAX_PENDING + 1) * BLOCK)),
            interested: true,
            unchoked: true,
            ..Uplink::default()
        };
        let mut out = vec![];
        for i in 0..MAX_PENDING {
            u.request(0, (i * BLOCK) as u32, BLOCK as u32, &mut out);
        }
        u.request(0, 0, BLOCK as u32, &mut out);
        assert_eq!(u.pending.len(), MAX_PENDING);
        assert!(out.is_empty());
        u.request(0, (MAX_PENDING * BLOCK) as u32, BLOCK as u32, &mut out);
        assert_eq!(out, [0, 0, 0, 1, 0]);
        assert!(u.pending.is_empty());
        assert!(!u.blocked && !u.unchoked && u.interested);
    }
}
