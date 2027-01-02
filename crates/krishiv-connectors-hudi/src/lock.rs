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
//! A lease alone cannot stop a holder that sleeps through it and wakes up in its commit. So a commit is
//! decided by the lock's numbers and not by the clock ([`Lease::commit`]): the holder stores what the commit
//! writes in a file `commit-<name>` beside the lock, and takes the next number with that name in it. If
//! another writer has taken the number, the commit did not happen and cannot happen any more. If the holder
//! has it, the commit has happened: who takes the lock next reads the name and writes what the holder did not
//! get to write, before it looks at the table. All files of a commit are created only if there are none, so
//! that writing them twice changes nothing.
//!
//! Other writes and deletes of a holder check the lease ([`Lease::confirm`]). One such request that is under
//! way for longer than the lease can still arrive; it is a file that no commit names.
//! Other engines do not know this lock.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use krishiv_common::error::{KrishivConcurrentCommit, KrishivError};
use krishiv_io::{IoContext, PutIfAbsent, StoreId};
use object_store::path::Path;
use serde_json::{Value, json};
use tokio::runtime::Handle;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};

use crate::error::{internal, unsupported};

/// How often a holder shows that it is alive.
const BEAT: Duration = Duration::from_secs(10);
/// How long a holder may be silent before the lock is taken from it.
const LEASE: Duration = Duration::from_secs(60);
/// How often a waiter looks.
const POLL: Duration = Duration::from_millis(500);
/// How long a write waits for the writers before it.
const PATIENCE: Duration = Duration::from_secs(600);

const RELEASED: &str = "released";
/// How the files of decided commits are named. No number starts like this.
const COMMIT: &str = "commit-";
/// The version of a commit's file.
const COMMIT_VERSION: u64 = 1;

/// The error of a query that was cancelled, `None` while it runs.
pub(crate) type Cancelled = Arc<dyn Fn() -> Option<KrishivError> + Send + Sync>;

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
    /// The table's folder.
    root: Path,
    folder: Path,
}

/// What the lock's folder holds.
struct Listed {
    /// In order.
    numbers: Vec<u64>,
    /// The names of the commits' files.
    commits: Vec<String>,
}

impl Listed {
    fn newest(&self) -> Option<u64> {
        self.numbers.last().copied()
    }
}

impl Files {
    fn path(&self, number: u64) -> Path {
        // Twenty digits, so that names sort as numbers.
        self.folder.clone().join(format!("{number:020}"))
    }

    async fn list(&self) -> Result<Listed, KrishivError> {
        let listed = self.ctx.list(&self.store, &self.folder).await?;
        let mut out = Listed {
            numbers: Vec::new(),
            commits: Vec::new(),
        };
        for name in listed.iter().filter_map(|f| f.location.filename()) {
            if name.starts_with(COMMIT) {
                out.commits.push(name.to_owned());
            } else if let Ok(number) = name.parse() {
                out.numbers.push(number);
            }
        }
        out.numbers.sort_unstable();
        Ok(out)
    }

    async fn read(&self, number: u64) -> Result<Option<Bytes>, KrishivError> {
        self.ctx.get_object(&self.store, &self.path(number)).await
    }

    async fn write(&self, number: u64, text: String) -> Result<(), KrishivError> {
        self.ctx
            .put_object(&self.store, &self.path(number), text.into())
            .await
    }

    async fn delete_commit(&self, name: &str) -> Result<(), KrishivError> {
        let path = self.folder.clone().join(name);
        self.ctx.delete(&self.store, &path).await
    }

    /// Stores the files of a commit as `name`: a line of JSON, and the contents one after the other.
    async fn write_commit(&self, name: &str, files: &[(Path, Bytes)]) -> Result<(), KrishivError> {
        let mut entries = Vec::with_capacity(files.len());
        for (path, bytes) in files {
            let within = path.as_ref().strip_prefix(self.root.as_ref());
            let within = within
                .map(|p| p.trim_start_matches('/'))
                .ok_or_else(|| internal(format!("a Hudi commit file {path} outside the table")))?;
            entries.push(json!({"path": within, "length": bytes.len()}));
        }
        let head = json!({"version": COMMIT_VERSION, "files": entries});
        let mut content = format!("{head}\n").into_bytes();
        for (_, bytes) in files {
            content.extend_from_slice(bytes);
        }
        let path = self.folder.clone().join(name);
        self.ctx
            .put_object(&self.store, &path, content.into())
            .await
    }

    /// The files of the commit `name`; `None` when it is over and its file is gone.
    async fn read_commit(&self, name: &str) -> Result<Option<Vec<(Path, Bytes)>>, KrishivError> {
        let path = self.folder.clone().join(name);
        let Some(content) = self.ctx.get_object(&self.store, &path).await? else {
            return Ok(None);
        };
        let files = parse_commit(&self.root, &content);
        files.map(Some).ok_or_else(|| {
            internal(format!(
                "{path}, an unfinished Hudi commit, is damaged or from a newer version"
            ))
        })
    }

    /// Whether `path` holds `bytes`; `None` when there is no such file.
    async fn holds(&self, path: &Path, bytes: &Bytes) -> Result<Option<bool>, KrishivError> {
        let stored = self.ctx.get_object(&self.store, path).await?;
        Ok(stored.map(|stored| stored == *bytes))
    }

    /// Creates `path` with `bytes`, if it is not there yet; `false` when it is there with other content.
    async fn land(&self, path: &Path, bytes: &Bytes) -> Result<bool, KrishivError> {
        let put = self.ctx.put_if_absent(&self.store, path, bytes.clone());
        let failed = match put.await {
            Ok(PutIfAbsent::Created) => return Ok(true),
            Ok(PutIfAbsent::Exists) => None,
            Ok(PutIfAbsent::Unsupported) => return Err(no_create()),
            Err(e) => Some(e),
        };
        match (self.holds(path, bytes).await, failed) {
            (Ok(Some(same)), _) => Ok(same),
            (Ok(None) | Err(_), Some(e)) | (Err(e), None) => Err(e),
            (Ok(None), None) => Err(internal(format!("{path} exists and cannot be read"))),
        }
    }
}

fn no_create() -> KrishivError {
    unsupported("writing a Hudi table on a store that cannot create a file only if there is none")
}

/// The files in `content`, which [`Files::write_commit`] wrote.
fn parse_commit(root: &Path, content: &Bytes) -> Option<Vec<(Path, Bytes)>> {
    let line = content.iter().position(|b| *b == b'\n')?;
    let head: Value = serde_json::from_slice(content.get(..line)?).ok()?;
    if head.get("version")?.as_u64()? != COMMIT_VERSION {
        return None;
    }
    let mut at = line.checked_add(1)?;
    let mut files = Vec::new();
    for file in head.get("files")?.as_array()? {
        let within = file.get("path")?.as_str()?;
        if !within.starts_with(".hoodie/") {
            return None;
        }
        let end = at.checked_add(usize::try_from(file.get("length")?.as_u64()?).ok()?)?;
        if end > content.len() {
            return None;
        }
        // Not `from`, which would encode the encoded name again.
        let path = Path::parse(format!("{root}/{within}")).ok()?;
        files.push((path, content.slice(at..end)));
        at = end;
    }
    (at == content.len()).then_some(files)
}

/// What a lock's file says: whether the lock is released, and the commit that its holder decided and may not
/// have finished.
fn parse_lock(content: &[u8]) -> (bool, Option<String>) {
    let text = String::from_utf8_lossy(content);
    let mut lines = text.lines();
    let released = lines.next() == Some(RELEASED);
    let pending = lines
        .next()
        .filter(|name| name.starts_with(COMMIT) && !name.contains('/'));
    (released, pending.map(str::to_owned))
}

/// What the holder knows about its lock.
struct State {
    number: u64,
    /// The commit that is decided and whose file is not known to be deleted.
    pending: Option<String>,
    /// Makes every content of the lock's files another one.
    count: u64,
    /// The lease runs at least from here.
    renewed: Instant,
    /// Another writer took the lock over, or nobody knows who has it.
    lost: bool,
}

/// How an attempt to take the next number ended.
enum Claim {
    Taken,
    /// Another writer has it, and it is the newest one: the number never was the holder's.
    Lost,
    /// A later number exists. Whoever took that may have read the holder's number, with what is in it, and
    /// deleted it. A writer that waited for long can have made the number again.
    Passed,
    /// A request failed, so it is not known which.
    Unknown(KrishivError),
}

/// What became of a commit whose holder lost the lock.
enum Fate {
    /// The newest number names it: it has happened, and its files may not all be there yet.
    Decided,
    /// Its last file is there.
    Done,
    /// It did not happen and cannot happen any more.
    Dropped,
}

/// The lease of a held lock, which the table's store checks before it writes.
pub(crate) struct Lease {
    files: Files,
    writer: String,
    times: Times,
    /// Held during the requests, so that the lock's files change one after the other.
    state: Mutex<State>,
}

impl Lease {
    fn taken_over(&self) -> KrishivError {
        KrishivConcurrentCommit {
            root: format!("{}/{}", self.files.store, self.files.root),
            version: "a writer that took over the lock of this one".to_owned(),
        }
        .into()
    }

    /// Writes the lock's file with `first` as its first line.
    async fn write(&self, state: &State, first: &str) -> Result<(), KrishivError> {
        let text = lock_text(first, state.pending.as_deref());
        self.files.write(state.number, text).await
    }

    /// Starts the lease again.
    async fn renew(&self, state: &mut State) -> Result<(), KrishivError> {
        let now = Instant::now();
        state.count = state.count.saturating_add(1);
        self.write(state, &format!("{} {}", self.writer, state.count))
            .await?;
        // A waiter counts the lease from the last change it saw. The list comes after the write, to see a
        // waiter that did not wait for it.
        if self.files.list().await?.newest() != Some(state.number) {
            state.lost = true;
            return Err(self.taken_over());
        }
        state.renewed = now;
        Ok(())
    }

    fn half_over(&self, state: &State) -> bool {
        state.renewed.elapsed() >= self.times.lease / 2
    }

    /// Fails when another writer took the lock over; otherwise at least half of the lease is left.
    pub(crate) async fn confirm(&self) -> Result<(), KrishivError> {
        let mut state = self.state.lock().await;
        if state.lost {
            return Err(self.taken_over());
        }
        if self.half_over(&state) {
            self.renew(&mut state).await?;
        }
        Ok(())
    }

    /// Takes the number after the holder's, with `pending` in it.
    async fn claim(&self, state: &mut State, pending: Option<String>) -> Claim {
        let old = state.number;
        let now = Instant::now();
        state.number = old.saturating_add(1);
        state.count = state.count.saturating_add(1);
        let path = self.files.path(state.number);
        let first = format!("{} {}", self.writer, state.count);
        let text = lock_text(&first, pending.as_deref());
        let (ctx, store) = (&self.files.ctx, &self.files.store);
        let text = Bytes::from(text);
        match ctx.put_if_absent(store, &path, text.clone()).await {
            Ok(PutIfAbsent::Created) => {}
            // The store asks again after a lost answer, and then finds the file of its first attempt.
            Ok(PutIfAbsent::Exists) => match self.files.read(state.number).await {
                Ok(Some(there)) if there == text => {}
                // Only numbers before the newest one are deleted, so the newest one never was the holder's.
                Ok(Some(_)) => {
                    return match self.files.list().await {
                        Ok(listed) if listed.newest() == Some(state.number) => Claim::Lost,
                        Ok(_) => Claim::Passed,
                        Err(e) => Claim::Unknown(e),
                    };
                }
                Ok(None) => return Claim::Passed,
                Err(e) => return Claim::Unknown(e),
            },
            Ok(PutIfAbsent::Unsupported) => return Claim::Lost,
            Err(e) => return Claim::Unknown(e),
        }
        // Old numbers are deleted, so a holder that slept can create one again.
        match self.files.list().await {
            Ok(listed) if listed.newest() == Some(state.number) => {}
            Ok(_) => {
                let _ = ctx.delete(store, &path).await;
                return Claim::Passed;
            }
            Err(e) => return Claim::Unknown(e),
        }
        state.pending = pending;
        state.renewed = now;
        let _ = ctx.delete(store, &self.files.path(old)).await;
        Claim::Taken
    }

    /// What became of the commit `name` of `files`, when writers after this one may have read its number.
    ///
    /// # Errors
    /// Errors of the store, and when nothing says what they did with it.
    async fn passed_on(&self, name: &str, files: &[(Path, Bytes)]) -> Result<Fate, KrishivError> {
        // A file that is gone after the list has a later one.
        let mut newest = None;
        for _ in 0..8 {
            let Some(number) = self.files.list().await?.newest() else {
                break;
            };
            newest = self.files.read(number).await?;
            if newest.is_some() {
                break;
            }
        }
        let Some(newest) = newest else {
            return Err(internal("the lock of the table has no readable file"));
        };
        // In this order: a writer that finishes a commit first creates its files, then deletes the
        // commit's own file, and only then takes the name out of its number.
        if parse_lock(&newest).1.as_deref() == Some(name) {
            return Ok(Fate::Decided);
        }
        if let Some((path, bytes)) = files.last()
            && self.files.holds(path, bytes).await? == Some(true)
        {
            return Ok(Fate::Done);
        }
        let path = self.files.folder.clone().join(name);
        if self
            .files
            .ctx
            .head(&self.files.store, &path)
            .await?
            .is_some()
        {
            return Ok(Fate::Dropped);
        }
        Err(internal("other writers have been at the table since"))
    }

    /// The error of a write that may be committed.
    fn unknown(&self, error: &KrishivError) -> KrishivError {
        internal(format!(
            "it is not known whether a write to the Hudi table {} was committed, look at the table before \
             writing again: {error}",
            self.files.root
        ))
    }

    /// The end of the commit `name` when the holder has lost the lock and writers after it may have read
    /// its number: `error` when it did not happen. A commit that was decided is in the table afterwards: who
    /// has the lock now may have stopped before it wrote the files.
    async fn lost_with(
        &self,
        state: &mut State,
        name: &str,
        files: &[(Path, Bytes)],
        error: KrishivError,
    ) -> Result<(), KrishivError> {
        state.lost = true;
        // The commit's file stays when it is not known: a later writer may need it.
        for (path, bytes) in files {
            // Asked for each file: once the commit is over, its files belong to the writers after it.
            match self.passed_on(name, files).await {
                Ok(Fate::Done) => return Ok(()),
                Ok(Fate::Dropped) => {
                    let _ = self.files.delete_commit(name).await;
                    return Err(error);
                }
                Ok(Fate::Decided) => {}
                Err(e) => return Err(self.unknown(&e)),
            }
            match self.files.land(path, bytes).await {
                Ok(true) => {}
                Ok(false) => return Err(self.unknown(&self.taken_over())),
                Err(e) => return Err(self.unknown(&e)),
            }
        }
        Ok(())
    }

    /// Creates `files` in order, all or none of them, and the last one makes the commit. `cancelled` is
    /// asked a last time before the commit is decided.
    ///
    /// # Errors
    /// `KRISHIV_CONCURRENT_COMMIT` when another writer took the lock over, and errors of the store. Nothing
    /// is committed then, unless the error says that it is not known.
    pub(crate) async fn commit(
        &self,
        files: &[(Path, Bytes)],
        cancelled: Option<&Cancelled>,
    ) -> Result<(), KrishivError> {
        let mut state = self.state.lock().await;
        if state.lost {
            return Err(self.taken_over());
        }
        let writer = self.writer.replace(' ', "-");
        let name = format!("{COMMIT}{writer}-{}", state.count);
        if let Err(e) = self.files.write_commit(&name, files).await {
            let _ = self.files.delete_commit(&name).await;
            return Err(e);
        }
        if let Some(e) = cancelled.and_then(|cancelled| cancelled()) {
            let _ = self.files.delete_commit(&name).await;
            return Err(e);
        }
        match self.claim(&mut state, Some(name.clone())).await {
            Claim::Taken => {}
            Claim::Lost => {
                state.lost = true;
                let _ = self.files.delete_commit(&name).await;
                return Err(self.taken_over());
            }
            Claim::Passed => {
                let e = self.taken_over();
                return self.lost_with(&mut state, &name, files, e).await;
            }
            Claim::Unknown(e) => return self.undo(&mut state, &name, files, e).await,
        }
        for (path, bytes) in files {
            if self.half_over(&state) {
                match self.files.list().await {
                    Ok(listed) if listed.newest() == Some(state.number) => {}
                    // The writer that took over finishes the commit, and may be far ahead by now.
                    Ok(_) => {
                        let e = self.taken_over();
                        return self.lost_with(&mut state, &name, files, e).await;
                    }
                    Err(e) => return self.undo(&mut state, &name, files, e).await,
                }
            }
            match self.files.land(path, bytes).await {
                Ok(true) => {}
                Ok(false) => {
                    let e = self.taken_over();
                    // Nobody can finish it: the file of another commit stands in its place.
                    let _ = self.undo(&mut state, &name, files, e).await;
                    return Err(self.taken_over());
                }
                Err(e) => return self.undo(&mut state, &name, files, e).await,
            }
        }
        // If the file stays, the next writer finds that everything in it is done.
        if self.files.delete_commit(&name).await.is_ok() {
            state.pending = None;
        }
        Ok(())
    }

    /// Takes back the commit `name`, which failed with `error`, before another writer finishes it.
    async fn undo(
        &self,
        state: &mut State,
        name: &str,
        files: &[(Path, Bytes)],
        error: KrishivError,
    ) -> Result<(), KrishivError> {
        let claim = self.claim(state, None).await;
        if matches!(claim, Claim::Lost | Claim::Passed) {
            return self.lost_with(state, name, files, error).await;
        }
        let taken = matches!(claim, Claim::Taken);
        // The number may be another writer's, so nothing is written to it or released in it from here on.
        state.lost = !taken;
        let landed = match files.last() {
            Some((path, bytes)) => self.files.holds(path, bytes).await,
            None => Ok(None),
        };
        if matches!(landed, Ok(Some(true))) {
            return Ok(());
        }
        if taken {
            let _ = self.files.delete_commit(name).await;
            if landed.is_ok() {
                return Err(error);
            }
        }
        // Without the number the commit's file stays: who has the lock may have to finish the commit from it.
        // The files of the write must stay, for the case that it is committed.
        state.lost = true;
        Err(self.unknown(&error))
    }

    /// Writes what the holder before this one decided and did not finish.
    async fn finish(&self) -> Result<(), KrishivError> {
        let mut state = self.state.lock().await;
        let Some(name) = state.pending.clone() else {
            return Ok(());
        };
        if let Some(files) = self.files.read_commit(&name).await? {
            for (path, bytes) in &files {
                if !self.files.land(path, bytes).await? {
                    break;
                }
            }
            self.files.delete_commit(&name).await?;
        }
        state.pending = None;
        Ok(())
    }

    /// Lets the next writer in.
    async fn end(&self) -> Result<(), KrishivError> {
        let state = self.state.lock().await;
        if state.lost {
            return Ok(());
        }
        self.write(&state, RELEASED).await
    }
}

fn lock_text(first: &str, pending: Option<&str>) -> String {
    pending.map_or_else(|| first.to_owned(), |name| format!("{first}\n{name}"))
}

/// A held lock. Dropping it releases the lock in the background.
pub(crate) struct TableLock {
    lease: Arc<Lease>,
    beats: JoinHandle<()>,
    handle: Handle,
    released: bool,
}

impl TableLock {
    /// Waits for the lock of the table at `root`, and finishes the commit of a holder before this one that
    /// did not. `writer` names this write and no other.
    ///
    /// # Errors
    /// `KRISHIV_CONCURRENT_COMMIT` when other writers hold it for too long, `KRISHIV_UNSUPPORTED_FEATURE`
    /// for a store that cannot create a file only if there is none, the error of a cancelled query, and
    /// errors of the store.
    pub(crate) async fn acquire(
        ctx: &IoContext,
        store: &StoreId,
        root: &Path,
        writer: &str,
        handle: &Handle,
        times: Times,
        cancelled: &Cancelled,
    ) -> Result<Self, KrishivError> {
        let files = Files {
            ctx: ctx.clone(),
            store: store.clone(),
            root: root.clone(),
            folder: root.clone().join(".hoodie").join(".krishiv_lock"),
        };
        let started = Instant::now();
        // The newest file, its content, and since when it has had that content.
        let mut seen: Option<(u64, Option<Bytes>, Instant)> = None;
        loop {
            if let Some(e) = cancelled() {
                return Err(e);
            }
            let next = match files.list().await?.newest() {
                None => Some((1, None)),
                Some(number) => {
                    let content = files.read(number).await?;
                    let (released, pending) =
                        content.as_deref().map(parse_lock).unwrap_or_default();
                    let since = match &seen {
                        Some((n, c, since)) if *n == number && *c == content => *since,
                        _ => Instant::now(),
                    };
                    seen = Some((number, content, since));
                    (released || since.elapsed() >= times.lease)
                        .then(|| (number.saturating_add(1), pending))
                }
            };
            if let Some((number, pending)) = next
                && let Some(lock) =
                    Self::take(&files, number, pending, writer, handle, times).await?
            {
                if let Err(e) = lock.lease.finish().await {
                    // The commit stays in the lock's file, for the next writer.
                    let _ = lock.release().await;
                    return Err(e);
                }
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

    /// Takes `number`, unless another writer has it or a later one. `pending` is the commit named in the
    /// file before it.
    async fn take(
        files: &Files,
        number: u64,
        pending: Option<String>,
        writer: &str,
        handle: &Handle,
        times: Times,
    ) -> Result<Option<Self>, KrishivError> {
        let now = Instant::now();
        let first = lock_text(&format!("{writer} 0"), pending.as_deref());
        let (ctx, store) = (&files.ctx, &files.store);
        let path = files.path(number);
        match ctx.put_if_absent(store, &path, first.into()).await? {
            PutIfAbsent::Created => {}
            PutIfAbsent::Exists => return Ok(None),
            PutIfAbsent::Unsupported => return Err(no_create()),
        }
        // Old numbers are deleted, so a writer that listed long ago can create one again.
        let listed = files.list().await?;
        if listed.newest() != Some(number) {
            let _ = ctx.delete(store, &path).await;
            return Ok(None);
        }
        // What stays behind is only litter. A commit that no newest file named was not decided.
        for old in listed.numbers.into_iter().filter(|n| *n < number) {
            let _ = ctx.delete(store, &files.path(old)).await;
        }
        for name in listed.commits {
            if pending.as_ref() != Some(&name) {
                let _ = files.delete_commit(&name).await;
            }
        }
        let lease = Arc::new(Lease {
            files: files.clone(),
            writer: writer.to_owned(),
            times,
            state: Mutex::new(State {
                number,
                pending,
                count: 0,
                renewed: now,
                lost: false,
            }),
        });
        Ok(Some(Self {
            beats: handle.spawn(beat(Arc::clone(&lease))),
            lease,
            handle: handle.clone(),
            released: false,
        }))
    }

    pub(crate) fn lease(&self) -> Arc<Lease> {
        Arc::clone(&self.lease)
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
        self.lease.end().await
    }
}

impl Drop for TableLock {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.beats.abort();
        let lease = Arc::clone(&self.lease);
        self.handle.spawn(async move {
            let _ = lease.end().await;
        });
    }
}

/// Renews the lease until it is stopped or another writer has the lock.
async fn beat(lease: Arc<Lease>) {
    loop {
        sleep(lease.times.beat).await;
        let mut state = lease.state.lock().await;
        // A store that does not answer is asked again at the next beat, as long as the lease runs.
        if !state.lost
            && lease.renew(&mut state).await.is_err()
            && state.renewed.elapsed() >= lease.times.lease
        {
            state.lost = true;
        }
        if state.lost {
            return;
        }
    }
}
