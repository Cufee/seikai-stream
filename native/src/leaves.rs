//! BEP 52 hash requests for v2 peers. BEP 9 omits the piece layer, so
//! fetch the relevant piece roots and their path to the file root.
//! A pipelined leaf response must wait for that layer to authenticate.
use crate::{
    hybrid::{Hybrid, Layer, Leaves},
    invalid, BLOCK, MAX_PIECE,
};
use std::{
    io::Result,
    time::{Duration, Instant},
};

const CHUNK: usize = 512;
const _: () = assert!(MAX_PIECE <= BLOCK * CHUNK * u8::BITS as usize);
const TIMEOUT: Duration = Duration::from_secs(3);
const RETRY: Duration = Duration::from_secs(2);

fn header(leaves: Leaves, chunk: usize) -> [u8; 48] {
    let mut h = [0; 48];
    h[..32].copy_from_slice(&leaves.root);
    // base layer and proof layers are both zero.
    let index = leaves.index + (chunk * CHUNK) as u32;
    h[36..40].copy_from_slice(&index.to_be_bytes());
    h[40..44].copy_from_slice(&(leaves.count.min(CHUNK) as u32).to_be_bytes());
    h
}

fn layer_header(query: Layer) -> [u8; 48] {
    let mut h = [0; 48];
    h[..32].copy_from_slice(&query.root);
    h[32..36].copy_from_slice(&query.base.to_be_bytes());
    h[36..40].copy_from_slice(&query.index.to_be_bytes());
    h[40..44].copy_from_slice(&(query.count as u32).to_be_bytes());
    h[44..].copy_from_slice(&query.proof_layers.to_be_bytes());
    h
}

fn send(out: &mut Vec<u8>, id: u8, header: &[u8]) {
    out.extend_from_slice(&49u32.to_be_bytes());
    out.push(id);
    out.extend_from_slice(header);
}

struct Transfer {
    piece: usize,
    leaves: Leaves,
    sent: Instant,
    remaining: u8,
    hashes: Box<[u8]>,
}

pub(crate) enum Response {
    Page(usize, Box<[u8]>),
    Layer(usize, Layer, Box<[u8]>),
}

/// Two pages and two small layer requests at most per v2 connection.
/// Optional leaf pages never consume the ordinary data request slots.
#[derive(Default)]
pub(crate) struct Requests {
    jobs: Vec<Transfer>,
    disabled: bool,
    layers: Vec<(usize, Layer, Instant)>,
    retry_layers: Vec<(Layer, Instant)>,
    retry_pages: Vec<(Leaves, Instant)>,
}

// One rejection must not delay a seek to a different group. After two
// failures let the peer rest, even if the reader keeps jumping around.
// At most two live queries can add entries before the next expiry pass.
fn can_retry<T: PartialEq>(retry: &[(T, Instant)], query: T, now: Instant) -> bool {
    let mut failures = 0;
    for (key, until) in retry {
        if now < *until {
            if key == &query {
                return false;
            }
            failures += 1;
        }
    }
    failures < 2
}

impl Requests {
    pub fn deadline(&self, now: Instant, hedge: Duration) -> Option<Instant> {
        self.layers
            .iter()
            .map(|&(_, _, sent)| sent)
            .chain(self.jobs.iter().map(|j| j.sent))
            .map(|sent| {
                if sent + hedge > now {
                    sent + hedge
                } else {
                    sent + TIMEOUT
                }
            })
            .chain(self.retry_layers.iter().map(|&(_, until)| until))
            .chain(self.retry_pages.iter().map(|&(_, until)| until))
            .min()
    }

    pub fn pending_layer(&self, query: Layer) -> Option<Instant> {
        self.layers
            .iter()
            .find(|(_, q, _)| *q == query)
            .map(|(_, _, sent)| *sent)
    }

    pub fn requested_layer_for(&self, piece: usize) -> bool {
        self.layers.iter().any(|&(p, _, _)| p == piece)
    }

    pub fn can_ask_layer(&self, query: Layer, now: Instant) -> bool {
        self.layers.len() < 2
            && self.pending_layer(query).is_none()
            && can_retry(&self.retry_layers, query, now)
    }

    pub fn ask_layer(
        &mut self,
        out: &mut Vec<u8>,
        piece: usize,
        query: Layer,
        now: Instant,
    ) -> bool {
        if !self.can_ask_layer(query, now) {
            return false;
        }
        send(out, 21, &layer_header(query));
        self.layers.push((piece, query, now));
        true
    }

    pub fn pending(&self, piece: usize) -> Option<Instant> {
        self.jobs.iter().find(|t| t.piece == piece).map(|t| t.sent)
    }

    pub fn take_complete(&mut self, tree: &Hybrid) -> Option<(usize, Box<[u8]>)> {
        let i = self
            .jobs
            .iter()
            .position(|j| j.remaining == 0 && tree.layer(j.piece).is_none())?;
        let job = self.jobs.swap_remove(i);
        Some((job.piece, job.hashes))
    }

    pub fn ask(&mut self, out: &mut Vec<u8>, piece: usize, leaves: Leaves, now: Instant) -> bool {
        if self.disabled
            || self.jobs.len() >= 2
            || self.jobs.iter().any(|j| j.leaves == leaves)
            || !can_retry(&self.retry_pages, leaves, now)
        {
            return false;
        }
        let chunks = leaves.count.div_ceil(CHUNK);
        for chunk in 0..chunks {
            send(out, 21, &header(leaves, chunk));
        }
        self.jobs.push(Transfer {
            piece,
            leaves,
            sent: now,
            remaining: ((1u16 << chunks) - 1) as u8,
            hashes: vec![0; leaves.count * 32].into_boxed_slice(),
        });
        true
    }

    pub fn expire(&mut self, now: Instant) {
        self.retry_layers.retain(|&(_, until)| now < until);
        self.retry_pages.retain(|&(_, until)| now < until);
        self.layers.retain(|&(piece, query, sent)| {
            if now.duration_since(sent) < TIMEOUT {
                return true;
            }
            self.retry_layers.push((query, now + RETRY));
            self.jobs.retain(|j| j.piece != piece);
            false
        });
        self.jobs.retain(|job| {
            if now.duration_since(job.sent) < TIMEOUT {
                return true;
            }
            self.retry_pages.push((job.leaves, now + RETRY));
            false
        });
    }

    pub fn disable(&mut self) {
        self.jobs.clear();
        self.disabled = true;
    }

    pub fn message(
        &mut self,
        out: &mut Vec<u8>,
        kind: u8,
        body: &[u8],
    ) -> Result<Option<Response>> {
        if body.len() < 48 || (kind != 22 && body.len() != 48) {
            return Err(invalid("bad hash message length"));
        }
        let (h, data) = body.split_at(48);
        if kind == 21 {
            // Hybrid swarms never advertise pieces for upload.
            send(out, 23, h);
            return Ok(None);
        }
        if let Some(i) = self
            .layers
            .iter()
            .position(|&(_, q, _)| h == layer_header(q))
        {
            let (piece, query, _) = self.layers.swap_remove(i);
            if kind == 23 {
                self.jobs.retain(|j| j.piece != piece);
                self.retry_layers.push((query, Instant::now() + RETRY));
                return Ok(None);
            }
            if data.len() != query.hash_count() * 32 {
                return Err(invalid("incorrect piece layer hash count"));
            }
            return Ok(Some(Response::Layer(piece, query, data.into())));
        }
        for (i, job) in self.jobs.iter_mut().enumerate() {
            for chunk in 0..job.leaves.count.div_ceil(CHUNK) {
                let bit = 1 << chunk;
                if job.remaining & bit == 0 || h != header(job.leaves, chunk) {
                    continue;
                }
                if kind == 23 {
                    self.retry_pages.push((job.leaves, Instant::now() + RETRY));
                    self.jobs.swap_remove(i);
                    return Ok(None);
                }
                if data.len() != job.leaves.count.min(CHUNK) * 32 {
                    return Err(invalid("incorrect leaf count"));
                }
                let start = chunk * CHUNK * 32;
                job.hashes[start..start + data.len()].copy_from_slice(data);
                job.remaining &= !bit;
                if job.remaining == 0 {
                    // TCP orders frames, but a peer can generate its leaf
                    // response before it has constructed the upper proof.
                    if self.layers.iter().any(|&(p, _, _)| p == job.piece) {
                        return Ok(None);
                    }
                    let complete = self.jobs.swap_remove(i);
                    return Ok(Some(Response::Page(complete.piece, complete.hashes)));
                }
                return Ok(None);
            }
        }
        // Late replies after a timeout and duplicates cannot install pages.
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_layer_does_not_delay_a_seek_to_another_group() {
        let mut pending = Requests::default();
        let mut out = Vec::new();
        let first = Layer {
            root: [7; 32],
            base: 1,
            index: 0,
            count: 64,
            proof_layers: 6,
        };
        let next = Layer { index: 64, ..first };
        let sent = Instant::now();
        assert!(pending.ask_layer(&mut out, 0, first, sent));
        let expired = sent + Duration::from_secs(3);
        pending.expire(expired);
        assert!(pending.pending_layer(first).is_none());

        // Piece 1 needs the same proof as piece 0. Piece 64 can proceed
        // independently, even though both groups share the file root.
        assert!(!pending.ask_layer(&mut out, 1, first, expired));
        assert!(pending.ask_layer(&mut out, 64, next, expired));
        assert_eq!(pending.pending_layer(next), Some(expired));
        assert!(pending.ask_layer(&mut out, 1, first, expired + Duration::from_secs(2)));
    }

    #[test]
    fn late_or_rejected_leaf_requests_preserve_the_newer_seek() {
        let sent = Instant::now();
        let old = Leaves {
            root: [3; 32],
            index: 0,
            count: 2,
        };
        let new = Leaves { index: 2, ..old };
        for reject in [true, false] {
            let mut pending = Requests::default();
            let mut out = Vec::new();
            assert!(pending.ask(&mut out, 0, old, sent));
            assert!(pending.ask(&mut out, 1, new, sent + Duration::from_secs(1)));
            let at = if reject {
                pending.message(&mut out, 23, &header(old, 0)).unwrap();
                sent
            } else {
                pending.expire(sent + TIMEOUT);
                sent + TIMEOUT
            };
            assert!(pending.pending(0).is_none());
            assert!(!pending.ask(&mut out, 0, old, at));
            let mut response = header(new, 0).to_vec();
            response.extend([4; 64]);
            assert!(matches!(
                pending.message(&mut out, 22, &response).unwrap(),
                Some(Response::Page(1, _))
            ));
            assert!(pending.ask(&mut out, 0, old, at + RETRY + Duration::from_secs(1)));
        }
    }

    #[test]
    fn layer_rejections_back_off_the_group_and_limit_repeated_probes() {
        let mut pending = Requests::default();
        let mut out = Vec::new();
        let query = |index| Layer {
            root: [3; 32],
            base: 1,
            index,
            count: 64,
            proof_layers: 6,
        };
        let now = Instant::now();
        for index in [0, 64] {
            let group = query(index);
            assert!(pending.ask_layer(&mut out, index as usize, group, now));
            pending.message(&mut out, 23, &layer_header(group)).unwrap();
            assert!(!pending.can_ask_layer(group, now));
        }
        assert!(!pending.can_ask_layer(query(128), now));
        let later = now + RETRY + Duration::from_secs(1);
        pending.expire(later);
        assert!(pending.can_ask_layer(query(0), later));
    }

    #[test]
    fn maximum_page_reassembles_only_matching_chunks_in_wire_order() {
        let leaves = Leaves {
            root: [7; 32],
            index: 4096,
            count: MAX_PIECE / BLOCK,
        };
        let mut pending = Requests::default();
        let mut out = Vec::new();
        let now = Instant::now();
        assert!(pending.ask(&mut out, 2, leaves, now));
        assert!(!pending.ask(&mut out, 2, leaves, now));
        assert_eq!(out.len(), 4 * 53);
        let mut reply = Vec::new();
        let mut result = None;
        for i in [2, 3, 2, 0, 1] {
            let h = &out[i * 53 + 5..(i + 1) * 53];
            assert_eq!(h[36..40], (4096u32 + i as u32 * 512).to_be_bytes());
            assert_eq!(h[40..44], 512u32.to_be_bytes());
            assert!(pending.pending(2).is_some());
            let mut body = h.to_vec();
            body.resize(48 + 32 * CHUNK, i as u8);
            // An unrelated file or a duplicate cannot satisfy a missing chunk.
            body[0] ^= 1;
            assert!(pending.message(&mut reply, 22, &body).unwrap().is_none());
            body[0] ^= 1;
            result = pending.message(&mut reply, 22, &body).unwrap();
        }
        let Some(Response::Page(piece, page)) = result else {
            panic!("expected a complete page")
        };
        assert_eq!(piece, 2);
        assert!(pending.pending(2).is_none());
        for (i, chunk) in page.chunks_exact(32 * CHUNK).enumerate() {
            assert!(chunk.iter().all(|&b| b == i as u8));
        }
        assert!(reply.is_empty());
    }

    #[test]
    fn bounded_queue_and_expiry_ignore_late_proofs() {
        let mut pending = Requests::default();
        let mut out = Vec::new();
        let now = Instant::now();
        let leaves = |index| Leaves {
            root: [2; 32],
            index,
            count: 2,
        };
        assert!(pending.ask(&mut out, 0, leaves(0), now));
        assert!(pending.ask(&mut out, 1, leaves(2), now));
        assert!(!pending.ask(&mut out, 2, leaves(4), now));
        let mut body = out[5..53].to_vec();
        assert!(pending.message(&mut out, 22, &body).is_err());
        pending.expire(now + Duration::from_secs(3));
        assert!(pending.pending(0).is_none() && pending.pending(1).is_none());
        body.resize(48 + 64, 0);
        assert!(pending.message(&mut out, 22, &body).unwrap().is_none());
        assert!(!pending.ask(&mut out, 2, leaves(4), now));
    }
}
