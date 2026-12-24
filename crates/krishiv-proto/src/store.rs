// SPDX-License-Identifier: Apache-2.0
//! The metadata store: a fenced log. A leader campaigns for a term and
//! appends batches at the next index; once a newer term exists every write of
//! the older one is refused. [`FileStore`] is the stand-in of PRE-5, one
//! process with a synced file: experiments never stop it, and nothing is
//! concluded about stores from it.

use std::fmt;
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use bytes::Bytes;
use prost::Message;
use sha2::{Digest, Sha256};

/// How long a lease lasts after a campaign or a renewal.
pub const LEASE: Duration = Duration::from_secs(3);
/// When a leader that could not renew stops giving orders, by its own clock
/// and counted from when it sent the last renewal that succeeded.
pub const STEP_DOWN: Duration = Duration::from_secs(2);

/// The length and the checksum before each frame of the file.
const HEAD: usize = 12;

/// A leader's number; a higher one replaces every lower one.
pub type Term = u64;
/// The place of a batch in the log; the first one is 1.
pub type Index = u64;

/// Why the store refused or failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreError {
    /// A newer leader exists: the caller must stop.
    Deposed,
    /// Another batch is at this index, or the index is past the end.
    Conflict,
    /// Another node's lease is still valid.
    Held,
    /// The outcome is unknown: the call may or may not have been carried out.
    Unknown(String),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Deposed => f.write_str("a newer leader exists"),
            Self::Conflict => f.write_str("another batch is at this index of the log"),
            Self::Held => f.write_str("another node holds the lease"),
            Self::Unknown(why) => write!(f, "the store did not confirm the call: {why}"),
        }
    }
}

impl std::error::Error for StoreError {}

/// The result of a store call.
pub type StoreResult<T> = std::result::Result<T, StoreError>;

/// What a won campaign gives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Leadership {
    /// The new term.
    pub term: Term,
    /// The index of the next append.
    pub next: Index,
}

/// Records that are saved together or not at all.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Batch {
    /// Unique per append, and kept when the append is sent again.
    #[prost(bytes = "bytes", tag = "1")]
    pub id: Bytes,
    /// The records.
    #[prost(bytes = "bytes", repeated, tag = "2")]
    pub records: Vec<Bytes>,
}

/// The state that replaces every entry up to and including `upto`.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Snapshot {
    /// The last index it covers.
    #[prost(uint64, tag = "1")]
    pub upto: Index,
    /// The state.
    #[prost(bytes = "bytes", tag = "2")]
    pub state: Bytes,
}

/// What a read returns: the snapshot when it covers the first index asked
/// for, and the entries after it.
pub type LogPart = (Option<Snapshot>, Vec<(Index, Batch)>);

/// A fenced log that a leader keeps its state in.
///
/// Rules for the caller:
/// - A node name belongs to one start of one process. Two processes with one
///   name would depose each other without ever seeing `Held`.
/// - At most one append is in flight, and an append that ended in `Unknown`
///   is settled (sent again until it is saved or refused) before the next
///   append or snapshot.
/// - A leader whose append ends in `Deposed`, or in `Conflict` while `read`
///   does not give its own batch at that index, stops being leader. Which of
///   the two a store gives for an index that a snapshot covers is open.
pub trait MetaStore: Send + Sync {
    /// Starts a new term for `node`; `Held` while another node's lease is
    /// valid.
    ///
    /// Once it returned a term, no append of an older term can be
    /// acknowledged, and `next` is past every entry of older terms. A store
    /// may write an entry of its own for this, so the indexes of the caller's
    /// batches can have gaps; `read` gives such an entry as a batch without
    /// records or leaves it out.
    ///
    /// `Unknown` may have raised the term: the caller campaigns again and
    /// never goes on with its old term.
    fn campaign(&self, node: &str) -> impl Future<Output = StoreResult<Leadership>> + Send;
    /// Extends the lease of `term`.
    fn renew(&self, term: Term) -> impl Future<Output = StoreResult<()>> + Send;
    /// The node and term whose lease is valid.
    fn leader(&self) -> impl Future<Output = StoreResult<Option<(String, Term)>>> + Send;
    /// Saves `batch` at `at`. Sending the same batch to the same index again
    /// succeeds without saving it twice.
    fn append(
        &self,
        term: Term,
        at: Index,
        batch: Batch,
    ) -> impl Future<Output = StoreResult<()>> + Send;
    /// Everything from `from` on, including every acknowledged append.
    fn read(&self, from: Index) -> impl Future<Output = StoreResult<LogPart>> + Send;
    /// Replaces the entries up to `upto` with `state`; `Conflict` unless
    /// `upto` is in the log and past the stored snapshot.
    fn snapshot(
        &self,
        term: Term,
        upto: Index,
        state: Bytes,
    ) -> impl Future<Output = StoreResult<()>> + Send;
}

/// One frame of the file.
#[derive(Clone, PartialEq, prost::Message)]
struct Frame {
    #[prost(oneof = "Change", tags = "1, 2, 3")]
    change: Option<Change>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
enum Change {
    #[prost(message, tag = "1")]
    Term(TermStart),
    #[prost(message, tag = "2")]
    Entry(Batch),
    #[prost(message, tag = "3")]
    Snapshot(Snapshot),
}

#[derive(Clone, PartialEq, prost::Message)]
struct TermStart {
    #[prost(uint64, tag = "1")]
    term: Term,
    #[prost(string, tag = "2")]
    node: String,
}

/// The log in memory, as the file's frames build it.
#[derive(Debug, Default)]
struct Log {
    term: Term,
    node: String,
    snapshot: Option<Snapshot>,
    /// The entries after the snapshot, in index order without gaps.
    entries: Vec<Batch>,
}

impl Log {
    /// The first index that is not covered by the snapshot.
    fn first(&self) -> Index {
        self.snapshot.as_ref().map_or(1, |s| s.upto + 1)
    }

    /// The index of the next append.
    fn next(&self) -> Index {
        self.first() + self.entries.len() as u64
    }

    fn entry(&self, at: Index) -> Option<&Batch> {
        let i = at.checked_sub(self.first())?;
        self.entries.get(usize::try_from(i).ok()?)
    }

    fn apply(&mut self, change: Change) {
        match change {
            Change::Term(start) => {
                self.term = start.term;
                self.node = start.node;
            }
            Change::Entry(batch) => self.entries.push(batch),
            Change::Snapshot(snapshot) => {
                let covered = (snapshot.upto + 1).saturating_sub(self.first());
                let covered = usize::try_from(covered).unwrap_or(usize::MAX);
                self.entries.drain(..covered.min(self.entries.len()));
                self.snapshot = Some(snapshot);
            }
        }
    }
}

/// The stand-in store: the log in one file, synced before each answer. It is
/// passed the time, so tests need not wait for a lease to run out.
#[derive(Debug)]
pub struct FileStore {
    path: PathBuf,
    file: File,
    log: Log,
    lease_until: Instant,
    /// Set when a write failed: what the file holds is then unknown, and only
    /// opening it again tells.
    broken: Option<String>,
}

impl FileStore {
    /// Opens the store at `path`, or makes an empty one.
    ///
    /// The lease is not saved, so the last leader is given a whole one: a
    /// restart must not shorten what it was promised.
    ///
    /// # Errors
    /// If the file cannot be read or written, or is damaged before its end.
    pub fn open(path: &Path, now: Instant) -> std::io::Result<Self> {
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        let mut data = Vec::new();
        file.read_to_end(&mut data)?;
        let (changes, whole) = decode(&data)?;
        if whole < data.len() {
            // The last write did not finish, so it was never acknowledged.
            file.set_len(whole as u64)?;
        }
        file.sync_all()?;
        sync_folder(path)?;
        let mut log = Log::default();
        for change in changes {
            log.apply(change);
        }
        let lease_until = if log.term == 0 { now } else { now + LEASE };
        Ok(Self {
            path: path.to_path_buf(),
            file,
            log,
            lease_until,
            broken: None,
        })
    }

    /// See [`MetaStore::campaign`].
    ///
    /// # Errors
    /// `Held` while another node's lease is valid.
    pub fn campaign(&mut self, node: &str, now: Instant) -> StoreResult<Leadership> {
        self.usable()?;
        if now < self.lease_until && self.log.node != node {
            return Err(StoreError::Held);
        }
        let term = self.log.term + 1;
        self.save(Change::Term(TermStart {
            term,
            node: node.to_owned(),
        }))?;
        self.lease_until = now + LEASE;
        Ok(Leadership {
            term,
            next: self.log.next(),
        })
    }

    /// See [`MetaStore::renew`]. A lease that ran out can still be renewed
    /// while no other node has taken over.
    ///
    /// # Errors
    /// `Deposed` when `term` is not the newest.
    pub fn renew(&mut self, term: Term, now: Instant) -> StoreResult<()> {
        self.fence(term)?;
        self.lease_until = now + LEASE;
        Ok(())
    }

    /// See [`MetaStore::leader`].
    ///
    /// # Errors
    /// `Unknown` after a failed write.
    pub fn leader(&self, now: Instant) -> StoreResult<Option<(String, Term)>> {
        self.usable()?;
        Ok((now < self.lease_until).then(|| (self.log.node.clone(), self.log.term)))
    }

    /// See [`MetaStore::append`].
    ///
    /// # Errors
    /// `Deposed` for an old term, `Conflict` when `at` is not the next index
    /// and does not hold this batch.
    pub fn append(&mut self, term: Term, at: Index, batch: Batch) -> StoreResult<()> {
        self.fence(term)?;
        if at == self.log.next() {
            return self.save(Change::Entry(batch));
        }
        match self.log.entry(at) {
            Some(held) if held.id == batch.id => Ok(()),
            _ => Err(StoreError::Conflict),
        }
    }

    /// See [`MetaStore::read`].
    ///
    /// # Errors
    /// `Unknown` after a failed write.
    pub fn read(&self, from: Index) -> StoreResult<LogPart> {
        self.usable()?;
        let first = self.log.first();
        let snapshot = self.log.snapshot.clone().filter(|_| from < first);
        let entries = (first..)
            .zip(&self.log.entries)
            .filter(|(at, _)| *at >= from)
            .map(|(at, batch)| (at, batch.clone()))
            .collect();
        Ok((snapshot, entries))
    }

    /// See [`MetaStore::snapshot`].
    ///
    /// # Errors
    /// `Deposed` for an old term, `Conflict` when `upto` is not in the log.
    pub fn snapshot(&mut self, term: Term, upto: Index, state: Bytes) -> StoreResult<()> {
        self.fence(term)?;
        if self.log.entry(upto).is_none() {
            return Err(StoreError::Conflict);
        }
        self.log.apply(Change::Snapshot(Snapshot { upto, state }));
        let done = self.rewrite();
        self.settle(done)
    }

    fn usable(&self) -> StoreResult<()> {
        match &self.broken {
            Some(why) => Err(StoreError::Unknown(why.clone())),
            None => Ok(()),
        }
    }

    fn fence(&self, term: Term) -> StoreResult<()> {
        self.usable()?;
        if term == self.log.term && term != 0 {
            Ok(())
        } else {
            Err(StoreError::Deposed)
        }
    }

    /// Writes and syncs `change`, then applies it.
    fn save(&mut self, change: Change) -> StoreResult<()> {
        let done = encode(&change)
            .and_then(|frame| self.file.write_all(&frame))
            .and_then(|()| self.file.sync_data());
        self.settle(done)?;
        self.log.apply(change);
        Ok(())
    }

    fn settle(&mut self, done: std::io::Result<()>) -> StoreResult<()> {
        done.map_err(|e| {
            let why = format!("writing {} failed: {e}", self.path.display());
            self.broken = Some(why.clone());
            StoreError::Unknown(why)
        })
    }

    /// Writes the whole log to a new file that takes the old one's place.
    fn rewrite(&mut self) -> std::io::Result<()> {
        let mut data = encode(&Change::Term(TermStart {
            term: self.log.term,
            node: self.log.node.clone(),
        }))?;
        if let Some(snapshot) = &self.log.snapshot {
            data.extend(encode(&Change::Snapshot(snapshot.clone()))?);
        }
        for batch in &self.log.entries {
            data.extend(encode(&Change::Entry(batch.clone()))?);
        }
        let new = self.path.with_extension("new");
        let mut file = File::create(&new)?;
        file.write_all(&data)?;
        file.sync_all()?;
        std::fs::rename(&new, &self.path)?;
        sync_folder(&self.path)?;
        self.file = OpenOptions::new().append(true).open(&self.path)?;
        Ok(())
    }
}

/// Makes a new or renamed file's name last.
fn sync_folder(path: &Path) -> std::io::Result<()> {
    match path.parent() {
        Some(folder) if !folder.as_os_str().is_empty() => File::open(folder)?.sync_all(),
        _ => File::open(".")?.sync_all(),
    }
}

fn damaged(text: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, text.to_owned())
}

/// A frame: the body's length (4 bytes), 8 bytes of its SHA-256, the body.
fn encode(change: &Change) -> std::io::Result<Vec<u8>> {
    let body = Frame {
        change: Some(change.clone()),
    }
    .encode_to_vec();
    let length = u32::try_from(body.len()).map_err(|_| damaged("a frame is over 4 GiB"))?;
    let mut out = Vec::with_capacity(HEAD + body.len());
    out.extend(length.to_le_bytes());
    out.extend(Sha256::digest(&body).iter().take(8));
    out.extend(body);
    Ok(out)
}

/// The changes in `data`, and how many bytes the whole frames take. Only the
/// last frame may be incomplete. The length itself has no checksum: a damaged
/// length in the middle of the file looks like a torn end, and the frames after
/// it are lost. Good enough for a stand-in; a real store must not do this.
fn decode(data: &[u8]) -> std::io::Result<(Vec<Change>, usize)> {
    let mut changes = Vec::new();
    let mut rest = data;
    while let Some((head, tail)) = rest.split_first_chunk::<HEAD>() {
        let [a, b, c, d, sum @ ..] = head;
        let length = u32::from_le_bytes([*a, *b, *c, *d]) as usize;
        let Some((body, after)) = tail.split_at_checked(length) else {
            break;
        };
        if !Sha256::digest(body).iter().take(8).eq(sum) {
            if after.is_empty() {
                break;
            }
            return Err(damaged("a frame of the log has a wrong checksum"));
        }
        let frame = Frame::decode(body).map_err(|e| damaged(&e.to_string()))?;
        changes.push(
            frame
                .change
                .ok_or_else(|| damaged("a frame of the log is of an unknown kind"))?,
        );
        rest = after;
    }
    Ok((changes, data.len() - rest.len()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(id: &str) -> Batch {
        Batch {
            id: Bytes::from(id.to_owned()),
            records: vec![Bytes::from(format!("record of {id}"))],
        }
    }

    fn ids(part: &LogPart) -> Vec<(Index, String)> {
        let id = |b: &Batch| String::from_utf8_lossy(&b.id).into_owned();
        part.1.iter().map(|(at, b)| (*at, id(b))).collect()
    }

    #[test]
    fn a_new_leader_fences_the_old_one() {
        let dir = tempfile::tempdir().unwrap();
        let now = Instant::now();
        let mut s = FileStore::open(&dir.path().join("log"), now).unwrap();
        assert_eq!(s.leader(now), Ok(None));
        assert_eq!(s.append(0, 1, batch("x")), Err(StoreError::Deposed));
        let a = s.campaign("a", now).unwrap();
        assert_eq!(a, Leadership { term: 1, next: 1 });
        s.append(1, 1, batch("one")).unwrap();
        assert_eq!(s.campaign("b", now), Err(StoreError::Held));
        // A renewal moves the end of the lease.
        s.renew(1, now + STEP_DOWN).unwrap();
        assert_eq!(s.campaign("b", now + LEASE), Err(StoreError::Held));
        let later = now + STEP_DOWN + LEASE;
        assert_eq!(s.leader(later), Ok(None));
        let b = s.campaign("b", later).unwrap();
        assert_eq!(b, Leadership { term: 2, next: 2 });
        assert_eq!(s.leader(later), Ok(Some(("b".to_owned(), 2))));
        assert_eq!(s.append(1, 2, batch("late")), Err(StoreError::Deposed));
        assert_eq!(s.renew(1, later), Err(StoreError::Deposed));
        assert_eq!(s.snapshot(1, 1, Bytes::new()), Err(StoreError::Deposed));
        assert_eq!(ids(&s.read(1).unwrap()), [(1, "one".to_owned())]);
    }

    #[test]
    fn an_append_sent_again_is_saved_once() {
        let dir = tempfile::tempdir().unwrap();
        let now = Instant::now();
        let mut s = FileStore::open(&dir.path().join("log"), now).unwrap();
        s.campaign("a", now).unwrap();
        s.append(1, 1, batch("one")).unwrap();
        s.append(1, 1, batch("one")).unwrap();
        assert_eq!(s.append(1, 1, batch("other")), Err(StoreError::Conflict));
        assert_eq!(s.append(1, 3, batch("three")), Err(StoreError::Conflict));
        s.append(1, 2, batch("two")).unwrap();
        let all = [(1, "one".to_owned()), (2, "two".to_owned())];
        assert_eq!(ids(&s.read(1).unwrap()), all);
        assert_eq!(ids(&s.read(2).unwrap()), all[1..]);
    }

    #[test]
    fn a_snapshot_only_moves_forward() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let now = Instant::now();
        let mut s = FileStore::open(&path, now).unwrap();
        s.campaign("a", now).unwrap();
        for (at, id) in [(1, "one"), (2, "two"), (3, "three")] {
            s.append(1, at, batch(id)).unwrap();
        }
        let state = Bytes::from_static(b"state");
        s.snapshot(1, 2, state.clone()).unwrap();
        assert_eq!(s.snapshot(1, 1, Bytes::new()), Err(StoreError::Conflict));
        assert_eq!(s.snapshot(1, 2, Bytes::new()), Err(StoreError::Conflict));
        assert_eq!(s.snapshot(1, 4, Bytes::new()), Err(StoreError::Conflict));
        // A late append to a covered index is not taken for a new one.
        assert_eq!(s.append(1, 1, batch("one")), Err(StoreError::Conflict));
        s.append(1, 4, batch("four")).unwrap();
        drop(s);
        let s = FileStore::open(&path, now).unwrap();
        let part = s.read(1).unwrap();
        assert_eq!(part.0, Some(Snapshot { upto: 2, state }));
        assert_eq!(
            ids(&part),
            [(3, "three".to_owned()), (4, "four".to_owned())]
        );
        assert_eq!(s.read(3).unwrap().0, None);
    }

    #[test]
    fn opening_again_keeps_the_log_and_the_term_and_gives_a_whole_lease() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let now = Instant::now();
        let mut s = FileStore::open(&path, now).unwrap();
        s.campaign("a", now).unwrap();
        s.append(1, 1, batch("one")).unwrap();
        drop(s);
        let later = now + LEASE * 10;
        let mut s = FileStore::open(&path, later).unwrap();
        assert_eq!(s.campaign("b", later), Err(StoreError::Held));
        s.append(1, 2, batch("two")).unwrap();
        let b = s.campaign("b", later + LEASE).unwrap();
        assert_eq!(b, Leadership { term: 2, next: 3 });
    }

    #[test]
    fn an_unfinished_last_write_is_dropped_and_other_damage_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let now = Instant::now();
        let mut s = FileStore::open(&path, now).unwrap();
        s.campaign("a", now).unwrap();
        s.append(1, 1, batch("one")).unwrap();
        let whole = std::fs::read(&path).unwrap();
        s.append(1, 2, batch("two")).unwrap();
        drop(s);
        let full = std::fs::read(&path).unwrap();
        for cut in whole.len()..full.len() {
            std::fs::write(&path, &full[..cut]).unwrap();
            let mut s = FileStore::open(&path, now).unwrap();
            assert_eq!(ids(&s.read(1).unwrap()), [(1, "one".to_owned())]);
            s.append(1, 2, batch("again")).unwrap();
            drop(s);
            let s = FileStore::open(&path, now).unwrap();
            assert_eq!(s.read(1).unwrap().1.len(), 2, "cut at {cut}");
        }
        let mut bad = full;
        bad[HEAD] ^= 1;
        std::fs::write(&path, &bad).unwrap();
        assert!(FileStore::open(&path, now).is_err());
    }
}
