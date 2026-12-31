// SPDX-License-Identifier: Apache-2.0
//! Merges of data files in the background (`docs/own-store.md`, section 8). A seal starts them from the version it has
//! just stored, and the next seal that stores anything puts what is finished in the place of the inputs. So a merge
//! writes no manifest, and what it wrote counts for nothing until a seal takes it.
//!
//! The inputs of a merge stay in the version until its result is in or given up, also those that a cut hides
//! whole meanwhile. That keeps the cut too, and it then hides the same rows in the output.

use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::task::AbortHandle;

use super::files::StoreError;
use super::merge::still_allowed;
use super::shared::{Doomed, Inner, Shared, lock, write_err};
use super::types::{DataFiles, FileEntry, MergeJob, NextName, Version};
use super::version::sort_files;
use crate::backend::Result;

/// Merges at a time, of all queries in the process.
const SLOTS: usize = 2;
static RUNNING: Semaphore = Semaphore::const_new(SLOTS);
/// Only one of them may read more than this.
const LARGE_BYTES: u64 = 1 << 30;
static LARGE: Semaphore = Semaphore::const_new(1);
/// With more runs than this in level 0, a store uses all slots.
const HURRY: usize = 32;
/// The waits after failed tries. After the last try the merge is given up.
const RETRY: [Duration; 2] = [Duration::from_millis(200), Duration::from_secs(1)];

/// The files that a merge has created. Those that no manifest took are given up with it.
#[derive(Debug)]
struct Made {
    names: Mutex<BTreeSet<Arc<str>>>,
    doomed: Doomed,
}

impl Made {
    fn new(doomed: &Doomed) -> Arc<Self> {
        Arc::new(Self {
            names: Mutex::default(),
            doomed: Arc::clone(doomed),
        })
    }

    /// `next`, with a note of each name.
    fn note(self: &Arc<Self>, next: NextName) -> NextName {
        let made = Arc::clone(self);
        Arc::new(move || {
            let name = next();
            lock(&made.names).insert(Arc::clone(&name));
            name
        })
    }
}

impl Drop for Made {
    fn drop(&mut self) {
        lock(&self.doomed).append(&mut lock(&self.names));
    }
}

/// What a finished merge gives the next seal.
#[derive(Debug)]
struct Output {
    files: Vec<FileEntry>,
    made: Arc<Made>,
}

/// A merge whose result no seal has taken.
#[derive(Debug)]
struct Merge {
    id: u64,
    job: Arc<MergeJob>,
    /// Keeps the files that the job reads.
    _from: Arc<Version>,
    /// `None` while it runs.
    output: Option<Output>,
    task: Option<AbortHandle>,
}

impl Drop for Merge {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

/// The merges of one store.
#[derive(Debug, Default)]
pub(crate) struct Merges {
    list: Vec<Merge>,
    next_id: u64,
    /// The inputs of a merge that was given up; the next seal lets them be tried again.
    skip: HashSet<Arc<str>>,
    /// Why the last merge of files with rows was given up.
    failed: Option<StoreError>,
}

impl Merges {
    /// The files that must stay in the version.
    pub(crate) fn inputs(&self) -> HashSet<Arc<str>> {
        let inputs = self.list.iter().flat_map(|m| &m.job.inputs);
        inputs.map(|f| Arc::clone(&f.name)).collect()
    }

    /// Ends all of them; what they wrote is given up.
    pub(crate) fn stop(&mut self) {
        self.list.clear();
    }

    fn running(&self) -> usize {
        self.list.iter().filter(|m| m.output.is_none()).count()
    }

    /// The runs that `version` has in level 0 once the finished merges are in.
    fn new_runs(&self, version: &Version) -> usize {
        let finished = self.list.iter().filter(|m| m.output.is_some());
        let merged: HashSet<&Arc<str>> = (finished.flat_map(|m| &m.job.inputs))
            .map(|f| &f.name)
            .collect();
        let new = (version.files.iter())
            .filter(|f| f.level == 0 && f.rows > 0 && !merged.contains(&f.name));
        new.map(|f| f.at).collect::<BTreeSet<_>>().len()
    }

    /// Whether a seal over `version` has to wait. The finished merges count as done, because that seal takes them.
    fn behind(&self, data: &dyn DataFiles, version: &Version) -> bool {
        let mut next = Version::clone(version);
        for merge in &self.list {
            if let Some(output) = &merge.output {
                place(&mut next, &merge.job, output.files.clone());
            }
        }
        data.behind(&next)
    }

    /// Takes the finished merges and puts each into `version` that still fits. The answer goes to [`Taken::keep`].
    pub(crate) fn take(&mut self, version: &mut Version) -> Taken {
        let mut made = Vec::new();
        for mut merge in self.list.extract_if(.., |m| m.output.is_some()) {
            let Some(output) = merge.output.take() else {
                continue;
            };
            place(version, &merge.job, output.files);
            made.push(output.made);
        }
        Taken(made)
    }
}

/// Puts `files` in the place of the inputs of `job`, if that still fits.
fn place(version: &mut Version, job: &MergeJob, files: Vec<FileEntry>) {
    if unchanged(version, job) && still_allowed(version, job) {
        let inputs: HashSet<&Arc<str>> = job.inputs.iter().map(|f| &f.name).collect();
        version.files.retain(|f| !inputs.contains(&f.name));
        version.files.extend(files.into_iter().map(Arc::new));
        sort_files(&mut version.files);
    }
}

/// Whether the same rows of each input still count. More do once another handle has taken over a part of the file.
fn unchanged(version: &Version, job: &MergeJob) -> bool {
    job.inputs.iter().all(|input| {
        (version.files.iter())
            .any(|f| f.name == input.name && f.valid == input.valid && f.at == input.at)
    })
}

/// The files of the merges that a seal took.
pub(crate) struct Taken(Vec<Arc<Made>>);

impl Taken {
    /// `names` are the files of the next manifest. The others are given up.
    pub(crate) fn keep(self, names: &HashSet<&Arc<str>>) {
        for made in self.0 {
            lock(&made.names).retain(|n| !names.contains(n));
        }
    }
}

/// Starts the merges that the state of the last seal needs. Only for the holder of `sealing`: a seal that has taken a
/// finished merge has not stored it yet, and its inputs would be picked again.
pub(crate) fn start(shared: &Arc<Shared>, inner: &mut Inner) {
    if shared.check().is_err() {
        return;
    }
    let version = Arc::clone(&inner.base);
    let merges = &mut inner.merges;
    let limit = if merges.new_runs(&version) > HURRY {
        SLOTS
    } else {
        1
    };
    while merges.running() < limit {
        let mut busy = merges.inputs();
        busy.extend(merges.skip.iter().cloned());
        let Some(job) = shared.data.pick(&version, &busy) else {
            return;
        };
        let job = Arc::new(job);
        let id = merges.next_id;
        merges.next_id += 1;
        let run = run(
            Arc::downgrade(shared),
            Arc::clone(&shared.data),
            shared.names(),
            Arc::clone(&shared.doomed),
            Arc::clone(&job),
            id,
        );
        // The task cannot report before the caller lets go of `inner`.
        let task = tokio::spawn(run).abort_handle();
        merges.list.push(Merge {
            id,
            job,
            _from: Arc::clone(&version),
            output: None,
            task: Some(task),
        });
    }
}

/// Lets the inputs of a merge that was given up be picked again.
pub(crate) fn retry(inner: &mut Inner) {
    inner.merges.skip.clear();
}

/// Waits while level 0 is too full for another seal.
///
/// # Errors
/// A merge that would have made room was given up.
pub(crate) async fn wait_for_room(shared: &Arc<Shared>) -> Result<()> {
    let mut changed = shared.subscribe();
    lock(&shared.inner).merges.failed = None;
    loop {
        changed.borrow_and_update();
        shared.check()?;
        {
            let mut inner = lock(&shared.inner);
            if !inner.merges.behind(&*shared.data, &inner.base) {
                return Ok(());
            }
            if let Some(e) = &inner.merges.failed {
                return Err(write_err("merge", e));
            }
            start(shared, &mut inner);
            if inner.merges.running() == 0 {
                return Ok(());
            }
        }
        if changed.changed().await.is_err() {
            return Ok(());
        }
    }
}

/// One merge, with its tries, until its result is with the store. Holds the store only by a weak reference, so that a
/// long merge does not keep the store of an ended query.
async fn run(
    shared: Weak<Shared>,
    data: Arc<dyn DataFiles>,
    names: NextName,
    doomed: Doomed,
    job: Arc<MergeJob>,
    id: u64,
) {
    let result = {
        let large = job.inputs.iter().map(|f| f.size).sum::<u64>() > LARGE_BYTES;
        // Neither semaphore is ever closed.
        let _large = if large {
            LARGE.acquire().await.ok()
        } else {
            None
        };
        let _slot = RUNNING.acquire().await.ok();
        let mut waits = RETRY.iter();
        loop {
            let made = Made::new(&doomed);
            let names = made.note(Arc::clone(&names));
            match data.merge(MergeJob::clone(&job), names).await {
                Ok(files) => break Ok(Output { files, made }),
                Err(e) => match waits.next() {
                    Some(wait) => tokio::time::sleep(*wait).await,
                    None => break Err(e),
                },
            }
        }
    };
    let Some(shared) = shared.upgrade() else {
        return;
    };
    {
        let mut inner = lock(&shared.inner);
        let merges = &mut inner.merges;
        let Some(at) = merges.list.iter().position(|m| m.id == id) else {
            return;
        };
        match result {
            Ok(output) => {
                if let Some(merge) = merges.list.get_mut(at) {
                    merge.output = Some(output);
                    merge.task = None;
                }
            }
            Err(e) => {
                let mut merge = merges.list.swap_remove(at);
                // This task itself.
                merge.task = None;
                let inputs = job.inputs.iter().map(|f| Arc::clone(&f.name));
                merges.skip.extend(inputs);
                if job.inputs.iter().any(|f| f.rows > 0) {
                    merges.failed = Some(e);
                }
            }
        }
    }
    shared.announce();
}

#[cfg(test)]
mod tests;
