//! Leave headroom for host-approved replacements when a full swarm stalls.
//! The worker owns all socket removals. Admission never dials a peer.
use crate::{scheduler::Peers, Priority, Shared, State};
use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

const STALL: Duration = Duration::from_millis(800);
const USEFUL_GRACE: Duration = Duration::from_secs(4);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Need {
    Metadata,
    Media { piece: usize, start: u64, end: u64 },
}

fn unmet(s: &State, count: usize) -> Option<Need> {
    if s.peer_limit != Some(count) || !s.online || s.closed {
        return None;
    }
    let Some(layout) = &s.layout else {
        return Some(Need::Metadata);
    };
    for priority in [Priority::Play, Priority::Warm] {
        for d in s.readers.values().rev().filter(|d| d.needs(priority)) {
            let start = layout.start(d.pos);
            if !s.cache.contains(start) {
                return Some(Need::Media {
                    piece: (start / layout.meta.piece_length as u64) as usize,
                    start,
                    end: start + layout.length(start) as u64,
                });
            }
        }
    }
    None
}

#[derive(Default)]
pub(crate) struct Admission {
    waiting: Option<(Need, Instant)>,
}

impl Admission {
    pub fn maintain(
        &mut self,
        shared: &Shared,
        peers: &mut Peers,
        now: Instant,
    ) -> Option<Duration> {
        let Some(need) = unmet(&shared.lock(), peers.len()) else {
            self.waiting = None;
            return None;
        };
        // Control traffic, unsolicited blocks and uploads do not count as
        // progress. Let a productive swarm finish a large verification unit.
        let since = self
            .waiting
            .filter(|(previous, _)| *previous == need)
            .map_or(now, |(_, at)| at);
        let since = peers
            .values()
            .filter(|p| match need {
                Need::Metadata => p.fetching(),
                Need::Media { piece, .. } => p.has(piece),
            })
            .filter_map(|p| p.last_useful)
            .fold(since, Instant::max);
        self.waiting = Some((need, since));
        let elapsed = now.saturating_duration_since(since);
        if elapsed < STALL {
            return Some(STALL - elapsed);
        }

        // Two unanswered copies block a third request to a late seeder.
        // Prefer removing one of their holders, even over an idle peer.
        let mut candidates = Vec::new();
        for (&id, p) in peers.iter() {
            if now.saturating_duration_since(p.created) < STALL
                || p.last_useful
                    .is_some_and(|at| now.saturating_duration_since(at) < USEFUL_GRACE)
            {
                continue;
            }
            // Keep active fetches ahead of peers offering no metadata.
            // With a cap of one or two, stalled fetches can occupy every
            // slot. A third source could otherwise never reach the hedge.
            let source = match need {
                Need::Metadata => p.fetching(),
                Need::Media { piece, .. } => p.handshaken && p.accepting() && p.has(piece),
            };
            candidates.push((source, p.last_useful, p.created, id));
        }
        candidates.sort_unstable();
        if let Need::Media { start, end, .. } = need {
            let mut seen = HashSet::new();
            let mut duplicates = HashSet::new();
            for &offset in peers.values().flat_map(|p| p.pending.keys()) {
                if (start..end).contains(&offset) && !seen.insert(offset) {
                    duplicates.insert(offset);
                }
            }
            if let Some(i) = candidates.iter().position(|&(_, _, _, id)| {
                peers[&id]
                    .pending
                    .keys()
                    .any(|offset| duplicates.contains(offset))
            }) {
                candidates[..=i].rotate_right(1);
            }
        }
        let batch = (peers.len() / 5).max(1);
        let before = peers.len();
        // Close outside the reader lock. The normal worker publication
        // accounts for removals and releases the admission slots.
        for (_, _, _, id) in candidates.into_iter().take(batch) {
            peers.remove(&id);
        }
        if peers.len() < before && matches!(need, Need::Media { .. }) {
            // Keep a freed duplicate request available to the host's
            // replacement. Another idle incumbent could otherwise take
            // it immediately, leaving a new seed unable to help.
            for p in peers.values_mut().filter(|p| p.last_useful.is_none()) {
                p.defer_hedges = Some(now + Duration::from_secs(5));
            }
        }
        self.waiting = Some((need, now));
        Some(STALL)
    }
}
