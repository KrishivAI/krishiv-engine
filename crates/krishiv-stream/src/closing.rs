// SPDX-License-Identifier: Apache-2.0
//! The end of the state that a run's operators open themselves: what their handles held when they closed, so that
//! the run's end record can say that the next start may go on in the same instances
//! ([`GenerationEnd::closed_at`](crate::generation::GenerationEnd::closed_at)).
//!
//! Operators drop their handles, and a drop does not say how the close went. [`ClosingBackend`] stands between them
//! and the query's backend: it closes each dropped handle on the run's executor and keeps the answer.

use std::collections::BTreeSet;
use std::fmt;
use std::ops::Range;
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use futures::channel::oneshot;
use futures::future::{BoxFuture, Either, join_all, select};
use futures::stream::{self, BoxStream, StreamExt as _};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::{Executor, WorkloadClass};
use krishiv_memory::Clock;
use krishiv_state::{
    InPlace, KeyRef, Restore, StateBackend, StateHandle, StateNamespace, StateOperatorId,
    StateSlots, StateSnapshot, SweepReport, VerifyDepth, VerifyError,
};
use krishiv_types::stream::EpochId;

use crate::manifest::Manifest;
use crate::recovery::{Started, StateAssignment, same_snapshots};

/// How long the end of a run waits for its state to close. With the store down a close may never end; it then goes on
/// in the background and the next start copies the state.
const CLOSE_LIMIT: Duration = Duration::from_secs(30);

type Result<T, E = KrishivError> = std::result::Result<T, E>;
type Closed = oneshot::Receiver<Option<StateSnapshot>>;

/// The query's backend for one run. It lets the first open of each state go on in its instance when the start allows
/// it ([`Started::reopen`]), and closes the handles.
pub(crate) struct ClosingBackend {
    inner: Arc<dyn StateBackend>,
    in_place: Option<InPlace>,
    /// The states opened in this run. A later open of one gets a copy: a commit may have changed the instance.
    opened: Mutex<BTreeSet<(StateOperatorId, u32, u32)>>,
    closer: Arc<Closer>,
}

/// Closes handles and keeps what each close will say.
struct Closer {
    executor: Arc<dyn Executor>,
    class: WorkloadClass,
    closed: Mutex<Vec<Closed>>,
}

impl ClosingBackend {
    /// Puts itself before the backend of `assignment`, whose operators must not have opened their state yet. `None`
    /// for a run without state.
    pub(crate) fn stand_before(
        assignment: &mut StateAssignment,
        started: &Started,
        executor: &Arc<dyn Executor>,
        class: WorkloadClass,
    ) -> Option<Arc<Self>> {
        if assignment.operators.is_empty() {
            return None;
        }
        let closing = Arc::new(Self {
            inner: assignment.backend.take()?,
            in_place: started.in_place(),
            opened: Mutex::default(),
            closer: Arc::new(Closer {
                executor: Arc::clone(executor),
                class,
                closed: Mutex::default(),
            }),
        });
        assignment.backend = Some(Arc::<Self>::clone(&closing));
        Some(closing)
    }

    /// Waits until the closed handles have ended, at most [`CLOSE_LIMIT`]. The epoch of `last`, the newest manifest in
    /// the log, when they hold exactly its state. A handle that is still open is not waited for, and then there is no
    /// epoch.
    pub(crate) async fn closed_at(
        &self,
        last: Option<&Manifest>,
        clock: &dyn Clock,
    ) -> Option<u64> {
        let closed = std::mem::take(&mut *lock(&self.closer.closed));
        let limit = clock.sleep_until(clock.now() + CLOSE_LIMIT).ok()?;
        let Either::Left((closed, _)) = select(pin!(join_all(closed)), limit).await else {
            return None;
        };
        // A close whose task was dropped sent nothing.
        let held: Vec<StateSnapshot> = (closed.into_iter())
            .map(|c| c.ok().flatten())
            .collect::<Option<_>>()?;
        last.filter(|m| same_snapshots(held.iter().collect(), m.state.values().flatten().collect()))
            .map(|m| m.epoch.0)
    }
}

impl Closer {
    fn close(&self, handle: Box<dyn StateHandle>) {
        let (send, closed) = oneshot::channel();
        lock(&self.closed).push(closed);
        let close = async move {
            // Nobody listens any more after the limit.
            let _ = send.send(handle.close().await);
        };
        // Dropping the task's handle leaves it running.
        drop(self.executor.spawn(self.class, Box::pin(close)));
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl fmt::Debug for ClosingBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

impl StateBackend for ClosingBackend {
    fn open<'a>(
        &'a self,
        ns: &'a StateNamespace,
        generation: u32,
        groups: Range<u32>,
        slots: &'a StateSlots,
        from: Option<Restore<'a>>,
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>> {
        let first = lock(&self.opened).insert((ns.operator, groups.start, groups.end));
        let from = from.map(|restore| Restore {
            in_place: self.in_place.filter(|_| first),
            ..restore
        });
        Box::pin(async move {
            let inner = self.inner.open(ns, generation, groups, slots, from).await?;
            Ok(Box::new(ClosingHandle {
                inner,
                closer: Arc::clone(&self.closer),
            }) as Box<dyn StateHandle>)
        })
    }

    fn verify<'a>(
        &'a self,
        snapshot: &'a StateSnapshot,
        depth: VerifyDepth,
    ) -> BoxFuture<'a, Result<(), VerifyError>> {
        self.inner.verify(snapshot, depth)
    }

    fn seal(
        &self,
        epoch: EpochId,
        snapshots: Vec<StateSnapshot>,
    ) -> BoxFuture<'_, Result<Vec<StateSnapshot>>> {
        self.inner.seal(epoch, snapshots)
    }

    fn sweep<'a>(
        &'a self,
        generation: u32,
        retained: &'a [StateSnapshot],
    ) -> BoxFuture<'a, Result<SweepReport>> {
        self.inner.sweep(generation, retained)
    }
}

/// A handle whose drop closes it through the [`Closer`].
struct ClosingHandle {
    inner: Box<dyn StateHandle>,
    closer: Arc<Closer>,
}

impl Drop for ClosingHandle {
    fn drop(&mut self) {
        let inner = std::mem::replace(&mut self.inner, Box::new(Gone));
        self.closer.close(inner);
    }
}

// `close` stays the default, a drop: nobody but the end of the run asks what the instance holds.
impl StateHandle for ClosingHandle {
    fn multi_get<'a>(
        &'a self,
        keys: &'a [KeyRef<'a>],
        at: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>> {
        self.inner.multi_get(keys, at)
    }

    fn scan_range<'a>(
        &'a self,
        from: KeyRef<'a>,
        to: KeyRef<'a>,
        at: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>> {
        self.inner.scan_range(from, to, at)
    }

    fn put(&mut self, key: Bytes, value: Bytes) {
        self.inner.put(key, value);
    }

    fn delete(&mut self, key: Bytes) {
        self.inner.delete(key);
    }

    fn delete_range(&mut self, from: KeyRef<'_>, to: KeyRef<'_>) {
        self.inner.delete_range(from, to);
    }

    fn buffered_bytes(&self) -> usize {
        self.inner.buffered_bytes()
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        self.inner.flush()
    }

    fn commit_epoch(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<StateSnapshot>> {
        self.inner.commit_epoch(epoch)
    }

    fn release(&mut self, through: EpochId) -> BoxFuture<'_, ()> {
        self.inner.release(through)
    }
}

/// What a dropped [`ClosingHandle`] leaves in its place. Nothing calls it.
struct Gone;

fn gone<T>() -> Result<T> {
    Err(InternalError {
        message: "a closed state was used".to_owned(),
    }
    .into())
}

impl StateHandle for Gone {
    fn multi_get<'a>(
        &'a self,
        _: &'a [KeyRef<'a>],
        _: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>> {
        Box::pin(async { gone() })
    }

    fn scan_range<'a>(
        &'a self,
        _: KeyRef<'a>,
        _: KeyRef<'a>,
        _: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>> {
        stream::once(async { gone() }).boxed()
    }

    fn put(&mut self, _: Bytes, _: Bytes) {}

    fn delete(&mut self, _: Bytes) {}

    fn delete_range(&mut self, _: KeyRef<'_>, _: KeyRef<'_>) {}

    fn buffered_bytes(&self) -> usize {
        0
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { gone() })
    }

    fn commit_epoch(&mut self, _: EpochId) -> BoxFuture<'_, Result<StateSnapshot>> {
        Box::pin(async { gone() })
    }

    fn release(&mut self, _: EpochId) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[cfg(test)]
mod tests;
