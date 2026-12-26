// SPDX-License-Identifier: Apache-2.0
//! The lock of a table's writers.
//!
//! The library takes every unfinished write it finds for one that crashed, and rolls it back. So one writer
//! at a time commits to a table, and holds this lock from before the library lists the timeline until the
//! commit is complete.
//!
//! The lock is a row of files `.hoodie/.krishiv_lock/<number>`. Creating the file after the newest one takes
//! it, which works once per number on every store that can create a file only if there is none. A holder
//! rewrites its file every [`BEAT`], and at the end marks it released. Who waits may take the next number
//! when the newest file is released, or has not changed for [`LEASE`] by the waiter's own clock. Clocks of
//! two machines are never compared.
//!
//! As with every lease, a holder that sleeps longer than the lease and wakes up in its commit is not
//! stopped. [`TableLock::held`] renews the lease right before the commit and fails for a holder that was
//! taken over, which leaves a commit that stalls for longer than the lease.
//! Other engines do not know this lock.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use krishiv_common::error::{KrishivConcurrentCommit, KrishivError};
use krishiv_io::{IoContext, PutIfAbsent, StoreId};
use object_store::path::Path;
use tokio::runtime::Handle;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};

use crate::error::unsupported;

/// How often a holder shows that it is alive.
const BEAT: Duration = Duration::from_secs(10);
/// How long a holder may be silent before the lock is taken from it.
const LEASE: Duration = Duration::from_secs(60);
/// How often a waiter looks.
const POLL: Duration = Duration::from_millis(500);
/// How long a write waits for the writers before it.
const PATIENCE: Duration = Duration::from_secs(600);

const RELEASED: &str = "released";

/// The times of a lock.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Times {
    pub(crate) beat: Duration,
    pub(crate) lease: Duration,
    pub(crate) poll: Duration,
    pub(crate) patience: Duration,
}

impl Default for Times {
    fn default() -> Self {
        Self {
            beat: BEAT,
            lease: LEASE,
            poll: POLL,
            patience: PATIENCE,
        }
    }
}

/// The files of a table's lock.
#[derive(Clone)]
struct Files {
    ctx: IoContext,
    store: StoreId,
    folder: Path,
}

impl Files {
    fn path(&self, number: u64) -> Path {
        // Twenty digits, so that names sort as numbers.
        self.folder.clone().join(format!("{number:020}"))
    }

    /// The numbers there are, in order.
    async fn numbers(&self) -> Result<Vec<u64>, KrishivError> {
        let listed = self.ctx.list(&self.store, &self.folder).await?;
        let mut numbers: Vec<u64> = listed
            .iter()
            .filter_map(|f| f.location.filename()?.parse().ok())
            .collect();
        numbers.sort_unstable();
        Ok(numbers)
    }

    async fn read(&self, number: u64) -> Result<Option<Bytes>, KrishivError> {
        self.ctx.get_object(&self.store, &self.path(number)).await
    }

    async fn write(&self, number: u64, text: String) -> Result<(), KrishivError> {
        self.ctx
            .put_object(&self.store, &self.path(number), text.into())
            .await
    }
}

/// A held lock. Dropping it releases the lock in the background.
pub(crate) struct TableLock {
    files: Files,
    number: u64,
    writer: String,
    /// Set when the lock was found taken by another writer.
    lost: Arc<AtomicBool>,
    beats: JoinHandle<()>,
    handle: Handle,
    released: bool,
}

impl TableLock {
    /// Waits for the lock of the table at `root`. `writer` names this write and no other.
    ///
    /// # Errors
    /// `KRISHIV_CONCURRENT_COMMIT` when other writers hold it for too long, `KRISHIV_UNSUPPORTED_FEATURE`
    /// for a store that cannot create a file only if there is none, and errors of the store.
    pub(crate) async fn acquire(
        ctx: &IoContext,
        store: &StoreId,
        root: &Path,
        writer: &str,
        handle: Handle,
        times: Times,
    ) -> Result<Self, KrishivError> {
        let files = Files {
            ctx: ctx.clone(),
            store: store.clone(),
            folder: root.clone().join(".hoodie").join(".krishiv_lock"),
        };
        let started = Instant::now();
        // The newest file, its content, and since when it has had that content.
        let mut seen: Option<(u64, Option<Bytes>, Instant)> = None;
        loop {
            let newest = files.numbers().await?.last().copied();
            let next = match newest {
                None => Some(1),
                Some(number) => {
                    let content = files.read(number).await?;
                    let released = content
                        .as_ref()
                        .is_some_and(|c| c.as_ref() == RELEASED.as_bytes());
                    let since = match &seen {
                        Some((n, c, since)) if *n == number && *c == content => *since,
                        _ => Instant::now(),
                    };
                    seen = Some((number, content, since));
                    (released || since.elapsed() >= times.lease).then(|| number.saturating_add(1))
                }
            };
            if let Some(number) = next
                && let Some(lock) =
                    Self::take(&files, number, writer, handle.clone(), times).await?
            {
                return Ok(lock);
            }
            if started.elapsed() >= times.patience {
                return Err(KrishivConcurrentCommit {
                    root: format!("{store}/{root}"),
                    version: "a write that has not finished".to_owned(),
                }
                .into());
            }
            sleep(times.poll).await;
        }
    }

    /// Takes `number`, unless another writer has it or a later one.
    async fn take(
        files: &Files,
        number: u64,
        writer: &str,
        handle: Handle,
        times: Times,
    ) -> Result<Option<Self>, KrishivError> {
        let first = format!("{writer} 0");
        let created = files
            .ctx
            .put_if_absent(&files.store, &files.path(number), first.into())
            .await?;
        match created {
            PutIfAbsent::Created => {}
            PutIfAbsent::Exists => return Ok(None),
            PutIfAbsent::Unsupported => {
                return Err(unsupported(
                    "writing a Hudi table on a store that cannot create a file only if there is none",
                ));
            }
        }
        // Old numbers are deleted, so a writer that listed long ago can create one again.
        let numbers = files.numbers().await?;
        if numbers.last() != Some(&number) {
            files.write(number, RELEASED.to_owned()).await?;
            return Ok(None);
        }
        // What stays behind is only litter.
        for old in numbers.into_iter().filter(|n| *n < number) {
            let _ = files.ctx.delete(&files.store, &files.path(old)).await;
        }
        let lost = Arc::new(AtomicBool::new(false));
        let beats = handle.spawn(beat(
            files.clone(),
            number,
            writer.to_owned(),
            Arc::clone(&lost),
            times,
        ));
        Ok(Some(Self {
            files: files.clone(),
            number,
            writer: writer.to_owned(),
            lost,
            beats,
            handle,
            released: false,
        }))
    }

    /// Renews the lease, so that what follows starts with all of it, and fails when another writer took
    /// the lock over.
    pub(crate) async fn held(&self) -> Result<(), KrishivError> {
        if !self.lost.load(Ordering::Acquire) {
            // A waiter counts the lease from the last change it saw. The list comes after the write, to
            // see a waiter that did not wait for it.
            self.files
                .write(self.number, format!("{} held", self.writer))
                .await?;
            if self.files.numbers().await?.last() == Some(&self.number) {
                return Ok(());
            }
        }
        Err(KrishivConcurrentCommit {
            root: format!("{}/{}", self.files.store, self.files.folder),
            version: "a writer that took over the lock of this one".to_owned(),
        }
        .into())
    }

    /// Lets the next writer in.
    ///
    /// # Errors
    /// Errors of the store. The lock then ends with its lease.
    pub(crate) async fn release(mut self) -> Result<(), KrishivError> {
        self.released = true;
        self.beats.abort();
        // Its last write must not land after ours.
        let _ = (&mut self.beats).await;
        self.files.write(self.number, RELEASED.to_owned()).await
    }
}

impl Drop for TableLock {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.beats.abort();
        let (files, number) = (self.files.clone(), self.number);
        self.handle.spawn(async move {
            let _ = files.write(number, RELEASED.to_owned()).await;
        });
    }
}

/// Rewrites the lock's file until it is stopped or finds a later number.
async fn beat(files: Files, number: u64, writer: String, lost: Arc<AtomicBool>, times: Times) {
    let mut written = Instant::now();
    for count in 1_u64.. {
        sleep(times.beat).await;
        let newest = files.numbers().await;
        if newest.is_ok_and(|n| n.last() != Some(&number)) {
            lost.store(true, Ordering::Release);
            return;
        }
        // A store that does not answer is asked again at the next beat, as long as the lease runs.
        if files
            .write(number, format!("{writer} {count}"))
            .await
            .is_ok()
        {
            written = Instant::now();
        } else if written.elapsed() >= times.lease {
            lost.store(true, Ordering::Release);
            return;
        }
    }
}
