//! Executor-independent readiness for Tokio's AsyncRead contract. No
//! blocking pool or second data queue, even when a remote peer stalls.
use crate::{Range, Shared};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, ReadBuf};

impl AsyncRead for Range {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if dst.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let mut s = self.shared.lock();
        s.open()?;
        let n = self.consume_ready(&mut s, dst.remaining(), true, |_, bytes| {
            dst.put_slice(bytes)
        })?;
        if n.is_some() {
            s.waiters.remove(&self.id);
            return Poll::Ready(Ok(()));
        }
        s.connected()?;
        // Checking the cache and registering the wakeup share one lock.
        // A completion cannot be lost between the two.
        s.waiters.insert(self.id, cx.waker().clone());
        Poll::Pending
    }
}

impl Shared {
    pub(crate) fn wake_readers(&self) {
        let mut s = self.lock();
        if s.waiters.is_empty() {
            return;
        }
        let mut ready = Vec::new();
        let state = &mut *s;
        state.waiters.retain(|id, w| {
            let blocked = !state.closed
                && state.online
                && state.readers.get(id).is_some_and(|d| {
                    state.layout.as_ref().is_some_and(|layout| {
                        d.pos != d.end && !state.cache.contains(layout.start(d.pos))
                    })
                });
            if !blocked {
                ready.push(w.clone());
            }
            blocked
        });
        drop(s);
        for w in ready {
            w.wake();
        }
    }
}
