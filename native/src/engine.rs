//! One readiness loop per swarm. Never wait for disk, a player, DNS or a
//! blocking connect on this thread. Expire peers even without fresh traffic.
use crate::{
    peer::Peer,
    scheduler::{Peers, Scheduler},
    Shared, WAKE,
};
use mio::{Events, Interest, Poll, Token};
use std::{
    io::{ErrorKind, Result},
    time::Instant,
};

pub(crate) fn run(shared: &Shared, mut poll: Poll) -> Result<()> {
    let mut scheduler = Scheduler::default();
    let mut admission = crate::admission::Admission::default();
    let mut next_switch = None;
    let mut last_grant = 0;
    let mut peers = Peers::new();
    let mut events = Events::with_capacity(128);
    let mut buf = vec![0u8; 64 << 10];
    let mut next = 1usize;
    let mut epoch = 0;
    loop {
        let (incoming, limited, upload) = {
            let mut s = shared.lock();
            if s.closed {
                break;
            }
            // A host result and a late BEP 9 packet can wake the same poll.
            scheduler.observe_metadata(&s);
            if s.generation != epoch {
                peers.clear();
                scheduler.clear();
                admission = crate::admission::Admission::default();
                next_switch = None;
                s.offer = None;
                epoch = s.generation;
                s.applied = epoch;
                s.admitted = s.incoming.len();
                s.stats = scheduler.stats;
                shared.changed.notify_all();
            }
            (
                std::mem::take(&mut s.incoming),
                s.peer_limit.is_some(),
                s.upload.clone(),
            )
        };
        let attempted = peers.len() + incoming.len();
        for (source, mode) in incoming {
            debug_assert!(peers.len() < crate::MAX_PEERS);
            let Ok(mut p) = Peer::new(source, shared, mode) else {
                continue;
            };
            let token = Token(next);
            next += 1;
            if poll
                .registry()
                .register(
                    &mut p.socket,
                    token,
                    Interest::READABLE | Interest::WRITABLE,
                )
                .is_ok()
            {
                peers.insert(token.0, p);
            }
        }

        for e in &events {
            if e.token() == WAKE {
                continue;
            }
            let id = e.token().0;
            if Peer::ready(&mut peers, id, &mut scheduler, shared, &mut buf).is_err() {
                peers.remove(&id);
            }
        }
        let now = Instant::now();
        let admission_timeout = if limited {
            admission.maintain(shared, &mut peers, now)
        } else {
            None
        };
        let media_deadline = scheduler.schedule(shared, &mut peers, now);
        let metadata_deadline = if scheduler.meta().is_none() {
            crate::peer::schedule_metadata(&mut peers, now, &mut next_switch)
        } else {
            None
        };
        let scheduled = peers.len();
        peers.retain(|_, p| p.flush(shared).is_ok());
        let upload_timeout = upload.as_ref().and_then(|budget| {
            crate::upload::serve(shared, &mut peers, budget, &mut last_grant, now)
        });
        scheduler.stats.peers = peers.len() as u64;
        scheduler.stats.ready_peers = peers.values().filter(|p| !p.choked).count() as u64;
        scheduler.stats.complete_peers = scheduler.meta().map_or(0, |m| {
            peers.values().filter(|p| p.complete(m)).count() as u64
        });
        scheduler.stats.peer_drops += (attempted - peers.len()) as u64;
        {
            let mut s = shared.lock();
            s.admitted = peers.len() + s.incoming.len();
            s.stats = scheduler.stats;
        }
        #[cfg(feature = "tokio")]
        shared.wake_readers();

        if peers.len() < scheduled {
            // A failed flush just freed requests. Reassign them before
            // waiting on an otherwise quiet socket.
            events.clear();
            continue;
        }

        // Wake on traffic, a host command or the next actual deadline.
        // Time spent scheduling and flushing is part of the interval.
        let timeout = peers
            .values()
            .map(|p| p.deadline(now))
            .chain(media_deadline)
            .chain(metadata_deadline)
            .chain(admission_timeout.map(|d| now + d))
            .chain(upload_timeout.map(|d| now + d))
            .min()
            .map(|at| at.saturating_duration_since(Instant::now()));
        match poll.poll(&mut events, timeout) {
            Err(e) if e.kind() == ErrorKind::Interrupted => events.clear(),
            result => result?,
        }
    }
    Ok(())
}
