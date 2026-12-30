// SPDX-License-Identifier: Apache-2.0
//! Vortex's `VortexReadAt` over a [`PushReadAt`]: a read of bytes nobody
//! pushed yet stays pending and reaches the scan operator as
//! `Step::NeedData`, so every read goes through our scheduler (D6).
//!
//! `PushReadAt` keeps no waker: `AsyncDecoder` polls its stream again after a
//! push. Vortex holds its reads in a `FuturesUnordered`, which polls a child
//! only once the child's own waker fired, so the adapter keeps the waker of
//! every pending read and the decoder fires them all before it polls.

use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use krishiv_io::{FormatResult, PushReadAt, ReadAt};
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{VortexResult, vortex_err};
use vortex_io::VortexReadAt;

/// Reads Vortex may have outstanding at once. They are not parallel requests:
/// one step hands all of them to the scheduler, which merges and limits them.
const MAX_WANTED_READS: usize = 64;

/// The reads that wait for a push.
#[derive(Debug, Default)]
pub(crate) struct Waits {
    /// Reads that returned pending and since neither finished nor were dropped.
    wanted: AtomicUsize,
    wakers: Mutex<Vec<Waker>>,
}

impl Waits {
    /// The number of reads waiting for a push.
    pub(crate) fn wanted(&self) -> usize {
        self.wanted.load(Ordering::Relaxed)
    }

    /// Wakes every waiting read; those still without bytes wait again.
    pub(crate) fn wake_all(&self) {
        // Taken out first: a waker may run code that comes back here.
        let wakers = std::mem::take(&mut *self.lock());
        for waker in wakers {
            waker.wake();
        }
    }

    fn keep(&self, waker: &Waker) {
        let mut wakers = self.lock();
        if !wakers.iter().any(|w| w.will_wake(waker)) {
            wakers.push(waker.clone());
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Waker>> {
        // No code that can panic runs under the lock.
        self.wakers.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The file Vortex reads: cheap to clone, as `open_read` asks.
#[derive(Clone, Debug)]
pub(crate) struct ScanReadAt {
    push: Arc<PushReadAt>,
    waits: Arc<Waits>,
}

impl ScanReadAt {
    pub(crate) fn new(push: Arc<PushReadAt>) -> Self {
        Self {
            push,
            waits: Arc::default(),
        }
    }

    pub(crate) fn waits(&self) -> Arc<Waits> {
        Arc::clone(&self.waits)
    }

    /// The bytes of `range`, pending until they are pushed.
    pub(crate) fn read(&self, range: Range<u64>) -> PushedRead {
        let push = Arc::clone(&self.push);
        PushedRead {
            read: async move { push.read_at(range).await }.boxed(),
            waits: Arc::clone(&self.waits),
            waiting: false,
        }
    }
}

/// One read; counted in [`Waits`] while it is pending.
pub(crate) struct PushedRead {
    read: BoxFuture<'static, FormatResult<Bytes>>,
    waits: Arc<Waits>,
    waiting: bool,
}

impl PushedRead {
    fn stop_waiting(&mut self) {
        if std::mem::take(&mut self.waiting) {
            self.waits.wanted.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl Future for PushedRead {
    type Output = FormatResult<Bytes>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let polled = self.read.poll_unpin(cx);
        if polled.is_ready() {
            self.stop_waiting();
        } else {
            self.waits.keep(cx.waker());
            if !self.waiting {
                self.waiting = true;
                self.waits.wanted.fetch_add(1, Ordering::Relaxed);
            }
        }
        polled
    }
}

impl Drop for PushedRead {
    fn drop(&mut self) {
        self.stop_waiting();
    }
}

impl VortexReadAt for ScanReadAt {
    // `coalesce_config` keeps its default of none: merging near ranges is
    // the scheduler's work.

    fn concurrency(&self) -> usize {
        MAX_WANTED_READS
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        std::future::ready(Ok(self.push.size())).boxed()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        _alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        // The slice goes out as it was pushed: Vortex copies a buffer that is
        // not aligned for its type.
        let end = u64::try_from(length)
            .ok()
            .and_then(|length| offset.checked_add(length));
        let Some(end) = end else {
            let e = vortex_err!("a read of {length} bytes at {offset} overflows");
            return std::future::ready(Err(e)).boxed();
        };
        let read = self.read(offset..end);
        async move {
            let bytes = read.await.map_err(|e| vortex_err!("{e}"))?;
            Ok(BufferHandle::new_host(ByteBuffer::from(bytes)))
        }
        .boxed()
    }
}
