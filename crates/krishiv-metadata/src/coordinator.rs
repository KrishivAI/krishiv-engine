// SPDX-License-Identifier: Apache-2.0
//! One start of the coordinator: takes the lock, reads and checks the log,
//! and writes the campaign and the first batch of a new term.
//!
//! The order of the writes is the format's promise after a crash: each step
//! is durable before the next one begins. `crash_tests` stops a start after
//! every step and starts again.

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, Read as _, Seek as _, Write as _};
use std::path::{Path, PathBuf};

use krishiv_plan_codec::task::{
    MAX_BINARY_VERSION, PROTOCOL, Record, SUPPORTED, TaskError, encode_record,
};
use uuid::Uuid;

use crate::entry::{Batch, Campaign, Entry, MemberId, Membership, Node, Payload, encode_frame};
use crate::log::fs::{Fs, RealFs};
use crate::log::{
    FileFormat, Files, LAST_SLOTS, LOCK, Last, Mark, Names, SEGMENT_ROLL, SegmentHeader, TEMPORARY,
    VolumeId, Vote,
};
use crate::start::{Checked, Decision, decide};
use crate::state::State;
use crate::{LogError, NODE_ID};

/// The random numbers of one start.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Ids {
    /// Used only when the volume has no id yet.
    pub volume_id: [u8; 16],
    /// Used only on a first start.
    pub cluster_id: [u8; 16],
    pub batch_id: [u8; 16],
    /// Never 0.
    pub process_start: u64,
}

impl Ids {
    fn random() -> Result<Self, getrandom::Error> {
        let mut bytes = [[0_u8; 16]; 3];
        for id in &mut bytes {
            getrandom::fill(id)?;
        }
        let mut process_start = 0;
        while process_start == 0 {
            process_start = getrandom::u64()?;
        }
        let uuid = |bytes| {
            uuid::Builder::from_random_bytes(bytes)
                .into_uuid()
                .into_bytes()
        };
        let [volume_id, cluster_id, batch_id] = bytes;
        Ok(Self {
            volume_id: uuid(volume_id),
            cluster_id: uuid(cluster_id),
            batch_id,
            process_start,
        })
    }
}

/// What a start has written: the coordinator leads in this term.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Started {
    pub first_start: bool,
    pub volume_id: [u8; 16],
    pub cluster_id: [u8; 16],
    pub incarnation: u64,
    pub protocol: u32,
    pub term: u64,
    pub next_at: u64,
    /// The index of the last entry. Its term is `term`.
    pub last_index: u64,
}

/// A coordinator that has started and holds its folder.
///
/// The lock on the folder ends when this value is dropped, or with the
/// process.
#[derive(Debug)]
pub struct Coordinator {
    dir: PathBuf,
    process_start: u64,
    started: Started,
    _lock: File,
}

impl Coordinator {
    /// Starts the coordinator on the folder `dir`: makes a new log there, or
    /// opens the one that is there in a new term.
    ///
    /// `binary_version` goes into the log. Characters beyond
    /// [`MAX_BINARY_VERSION`] bytes are left out.
    ///
    /// # Errors
    /// [`LogError`]. When the log was refused, nothing in it was changed.
    pub fn open(dir: &Path, binary_version: &str) -> Result<Self, LogError> {
        let ids = Ids::random()
            .map_err(|e| LogError::io("get random numbers for", dir)(io::Error::other(e)))?;
        make_dir(&RealFs, dir)?;
        // A refused folder gets no lock file. A server that runs there has
        // made one, so it is found by its lock and not by this check.
        let path = dir.join(LOCK);
        if !path.exists()
            && let Err(e) = read_with(&RealFs, dir)
            && !path.exists()
        {
            return Err(e);
        }
        let lock = lock(dir, ids.process_start)?;
        let started = start(
            &RealFs,
            &Names::new(dir),
            &ids,
            binary_version,
            SEGMENT_ROLL,
        )?;
        Ok(Self {
            dir: dir.to_path_buf(),
            process_start: ids.process_start,
            started,
            _lock: lock,
        })
    }

    /// The folder.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Whether this start made the log.
    #[must_use]
    pub const fn is_first_start(&self) -> bool {
        self.started.first_start
    }

    /// The cluster's id. It stays the same for as long as the log exists.
    #[must_use]
    pub const fn cluster_id(&self) -> Uuid {
        Uuid::from_bytes(self.started.cluster_id)
    }

    /// 1 for a cluster that was created new.
    #[must_use]
    pub const fn incarnation(&self) -> u64 {
        self.started.incarnation
    }

    /// The id of the volume.
    #[must_use]
    pub const fn volume_id(&self) -> Uuid {
        Uuid::from_bytes(self.started.volume_id)
    }

    /// The term in which this process leads: higher than that of every
    /// earlier start.
    #[must_use]
    pub const fn term(&self) -> u64 {
        self.started.term
    }

    /// The number of this process: random, never 0.
    #[must_use]
    pub const fn process_start(&self) -> u64 {
        self.process_start
    }

    /// The protocol version in which records are written.
    #[must_use]
    pub const fn protocol(&self) -> u32 {
        self.started.protocol
    }

    /// The number of the next batch.
    #[must_use]
    pub const fn next_at(&self) -> u64 {
        self.started.next_at
    }

    /// The index of the last entry; its term is [`Self::term`].
    #[must_use]
    pub const fn last_index(&self) -> u64 {
        self.started.last_index
    }
}

/// A log that was read and not changed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LogView {
    /// The highest term, from `vote`.
    pub vote_term: u64,
    /// The index and term of the last durable entry, from `last`.
    pub last: (u64, u64),
    /// All entries that check.
    pub entries: Vec<Entry>,
    /// What they say.
    pub state: State,
}

/// Reads and checks the log in `dir` without a change, for tests and tools.
/// `None` when the next start would be a first start.
///
/// This takes no lock: the caller makes sure that no server uses the folder.
///
/// # Errors
/// [`LogError`], as [`Coordinator::open`].
pub fn read(dir: &Path) -> Result<Option<LogView>, LogError> {
    read_with(&RealFs, dir)
}

pub(crate) fn read_with(fs: &dyn Fs, dir: &Path) -> Result<Option<LogView>, LogError> {
    let names = Names::new(dir);
    let files = Files::read(fs, &names)?;
    Ok(match decide(&files, &names, SUPPORTED)? {
        Decision::First { .. } => None,
        Decision::Later(log) => Some(LogView {
            vote_term: log.vote.term,
            last: (log.last.index, log.last.term),
            entries: log.entries,
            state: log.state,
        }),
    })
}

/// Makes the folder and those above it that are missing.
fn make_dir(fs: &dyn Fs, dir: &Path) -> Result<(), LogError> {
    let missing: Vec<&Path> = dir
        .ancestors()
        .take_while(|d| !d.as_os_str().is_empty() && !fs.is_dir(d))
        .collect();
    for dir in missing.into_iter().rev() {
        fs.create_dir(dir).map_err(LogError::io("create", dir))?;
        let above = above(dir);
        fs.sync_dir(above).map_err(LogError::io("sync", above))?;
    }
    Ok(())
}

fn above(dir: &Path) -> &Path {
    match dir.parent() {
        Some(above) if !above.as_os_str().is_empty() => above,
        _ => Path::new("."),
    }
}

/// Takes the lock and writes the process start number into it, for the
/// message of a second server.
fn lock(dir: &Path, process_start: u64) -> Result<File, LogError> {
    let path = dir.join(LOCK);
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .map_err(LogError::io("open", &path))?;
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => {
            let mut holder = String::new();
            let read = file.take(16).read_to_string(&mut holder);
            let is_number = holder.len() == 16 && holder.bytes().all(|b| b.is_ascii_hexdigit());
            return Err(LogError::Locked {
                dir: dir.to_path_buf(),
                holder: (read.is_ok() && is_number).then_some(holder),
            });
        }
        Err(TryLockError::Error(e)) => return Err(LogError::io("lock", &path)(e)),
    }
    // Nothing is written before every check is over.
    if let Decision::First { .. } = decide(
        &Files::read(&RealFs, &Names::new(dir))?,
        &Names::new(dir),
        SUPPORTED,
    )? {
        // Without a log, a file of this name can be somebody else's. What a
        // crash left of ours is at most the number, in digits or zeros.
        let mut content = Vec::new();
        (&file)
            .take(17)
            .read_to_end(&mut content)
            .map_err(LogError::io("read", &path))?;
        if content.len() > 16 || !content.iter().all(|b| b.is_ascii_hexdigit() || *b == 0) {
            return Err(LogError::NotEmpty {
                dir: dir.to_path_buf(),
                name: LOCK.to_owned(),
            });
        }
    }
    file.set_len(0)
        .and_then(|()| file.rewind())
        .and_then(|()| file.write_all(format!("{process_start:016x}").as_bytes()))
        .map_err(LogError::io("write", &path))?;
    Ok(file)
}

/// Starts on the folder. The caller holds the lock. A log whose last segment
/// has `roll` bytes or more goes on in a new one.
pub(crate) fn start(
    fs: &dyn Fs,
    names: &Names,
    ids: &Ids,
    binary_version: &str,
    roll: u64,
) -> Result<Started, LogError> {
    let files = Files::read(fs, names)?;
    // All checks are over when this returns. Nothing is written before.
    let decision = decide(&files, names, SUPPORTED)?;
    let disk = Disk {
        fs,
        names,
        ids,
        binary_version: version(binary_version),
        roll,
    };
    disk.remove_temporary(&files)?;
    match decision {
        Decision::First { volume_id } => disk.first_start(&files, volume_id),
        Decision::Later(log) => disk.later_start(&log),
    }
}

/// The version as the log can hold it.
fn version(version: &str) -> &str {
    let mut end = version.len().min(MAX_BINARY_VERSION);
    while !version.is_char_boundary(end) {
        end -= 1;
    }
    match version.get(..end) {
        Some(v) if !v.is_empty() => v,
        _ => "unknown",
    }
}

struct Disk<'a> {
    fs: &'a dyn Fs,
    names: &'a Names,
    ids: &'a Ids,
    binary_version: &'a str,
    roll: u64,
}

impl Disk<'_> {
    fn remove_temporary(&self, files: &Files) -> Result<(), LogError> {
        for path in &files.temporary {
            self.remove(path)?;
        }
        Ok(())
    }

    fn first_start(&self, files: &Files, volume_id: Option<[u8; 16]>) -> Result<Started, LogError> {
        let names = self.names;
        // The folder can be new, made by someone else a moment ago. Its
        // parent may be closed to this process; then its name is the concern
        // of whoever made it. Any other failure ends the start.
        let above = above(&names.dir);
        match self.fs.sync_dir(above) {
            Err(e) if e.kind() != io::ErrorKind::PermissionDenied => {
                return Err(LogError::io("sync", above)(e));
            }
            _ => {}
        }

        // An id that is there was synced before it got its name; the name
        // may not be durable yet.
        let volume_id = if let Some(id) = volume_id {
            self.sync_dir(&names.dir)?;
            id
        } else {
            let id = self.ids.volume_id;
            self.replace(&names.volume_id(), &names.dir, &VolumeId(id).encode())?;
            id
        };

        if files.raft {
            for segment in &files.segments {
                self.remove(&names.segment(segment.first_index))?;
            }
            for (file, path) in [(&files.vote, names.vote()), (&files.last, names.last())] {
                if file.is_some() {
                    self.remove(&path)?;
                }
            }
            self.sync_dir(&names.raft)?;
        } else {
            self.fs
                .create_dir(&names.raft)
                .map_err(LogError::io("create", &names.raft))?;
        }
        self.sync_dir(&names.dir)?;

        let term = 1;
        let mut log = SegmentHeader {
            volume_id,
            first_index: 0,
        }
        .encode();
        log.extend(self.frame(&Entry {
            index: 0,
            term: 0,
            payload: Payload::Membership(Membership {
                configs: vec![vec![NODE_ID]],
                nodes: vec![Node {
                    id: NODE_ID,
                    volume_id,
                    address: String::new(),
                }],
            }),
        })?);
        let segment = names.segment(0);
        self.create(&segment, &names.raft, &log)?;

        self.vote(volume_id, term)?;

        let mut at = length(&log);
        let campaign = self.campaign(1, term, 1)?;
        self.write(&segment, at, &campaign)?;
        at += length(&campaign);

        let batch = self.batch(
            2,
            term,
            1,
            PROTOCOL,
            &[
                self.term_start(),
                Record::ClusterVersion { protocol: PROTOCOL },
                Record::ClusterOrigin {
                    cluster_id: self.ids.cluster_id,
                    incarnation: 1,
                },
            ],
        )?;
        self.write(&segment, at, &batch)?;

        let last = Last {
            volume_id,
            counter: 1,
            index: 2,
            term,
        };
        self.create(&names.last(), &names.raft, &last.encode())?;

        let mark = Mark {
            volume_id,
            cluster_id: self.ids.cluster_id,
        };
        self.replace(&names.mark(), &names.dir, &mark.encode())?;
        Ok(Started {
            first_start: true,
            volume_id,
            cluster_id: self.ids.cluster_id,
            incarnation: 1,
            protocol: PROTOCOL,
            term,
            next_at: 2,
            last_index: 2,
        })
    }

    fn later_start(&self, log: &Checked) -> Result<Started, LogError> {
        let names = self.names;
        let mut tail = names.segment(log.tail);
        let tail_len = log.tail_len;

        // What was read may be in memory only, when the process before was
        // killed between a write and its sync. From here on it counts.
        self.sync_file(&tail)?;
        self.sync_file(&names.last())?;
        self.sync_dir(&names.raft)?;
        self.sync_dir(&names.dir)?;

        // The highest first and one by one: a crash must not leave a gap.
        for first_index in log.remove.iter().rev() {
            self.remove(&names.segment(*first_index))?;
            self.sync_dir(&names.raft)?;
        }
        if log.cut {
            self.fs
                .truncate(&tail, tail_len)
                .map_err(LogError::io("cut", &tail))?;
        }

        let mut last = LastFile {
            slots: log.slots,
            newest: log.last,
        };
        let (end, end_term) = log.end;
        if end != log.last.index {
            self.note_last(&mut last, end, end_term)?;
        }

        let used_up = |what: &str| LogError::damaged(&names.raft, format!("no {what} is left"));
        let term = log
            .vote
            .term
            .max(end_term)
            .checked_add(1)
            .ok_or_else(|| used_up("term"))?;
        let campaign_index = end.checked_add(1).ok_or_else(|| used_up("index"))?;
        let batch_index = end.checked_add(2).ok_or_else(|| used_up("index"))?;
        let at = log.state.next_at;
        let next_at = at.checked_add(1).ok_or_else(|| used_up("batch number"))?;
        let (Some((cluster_id, incarnation)), Some(protocol)) =
            (log.state.origin, log.state.protocol)
        else {
            return Err(LogError::damaged(
                &names.raft,
                "the log has no cluster id or version",
            ));
        };
        let volume_id = log.mark.volume_id;

        // Both in one write, and made before the vote: when one of them
        // cannot be made, the log is as it was.
        let mut entries = self.campaign(campaign_index, term, at)?;
        entries.extend(self.batch(batch_index, term, at, protocol, &[self.term_start()])?);

        self.vote(volume_id, term)?;
        // A crash can leave a new segment without a good entry. It has the
        // name that a new one would get, so the log goes on in it.
        if tail_len >= self.roll && log.tail != campaign_index {
            let mut segment = SegmentHeader {
                volume_id,
                first_index: campaign_index,
            }
            .encode();
            segment.extend(entries);
            tail = names.segment(campaign_index);
            self.create(&tail, &names.raft, &segment)?;
        } else {
            self.write(&tail, tail_len, &entries)?;
        }
        self.note_last(&mut last, batch_index, term)?;
        Ok(Started {
            first_start: false,
            volume_id,
            cluster_id,
            incarnation,
            protocol,
            term,
            next_at,
            last_index: batch_index,
        })
    }

    fn member(&self) -> MemberId {
        MemberId {
            node_id: NODE_ID,
            process_start: self.ids.process_start,
        }
    }

    fn term_start(&self) -> Record {
        Record::TermStart {
            member: self.member(),
            binary_version: self.binary_version.to_owned(),
        }
    }

    fn campaign(&self, index: u64, term: u64, next_at: u64) -> Result<Vec<u8>, LogError> {
        self.frame(&Entry {
            index,
            term,
            payload: Payload::Campaign(Campaign {
                member: self.member(),
                term,
                next_at,
            }),
        })
    }

    fn batch(
        &self,
        index: u64,
        term: u64,
        at: u64,
        protocol: u32,
        records: &[Record],
    ) -> Result<Vec<u8>, LogError> {
        let records = records
            .iter()
            .map(|record| encode_record(record, protocol, term))
            .collect::<Result<_, TaskError>>()
            .map_err(|e| self.cannot_encode(e.to_string()))?;
        self.frame(&Entry {
            index,
            term,
            payload: Payload::Batch(Batch {
                term,
                at,
                id: self.ids.batch_id,
                records,
            }),
        })
    }

    fn frame(&self, entry: &Entry) -> Result<Vec<u8>, LogError> {
        encode_frame(entry).ok_or_else(|| self.cannot_encode("the entry is too large"))
    }

    fn cannot_encode(&self, what: impl Into<String>) -> LogError {
        LogError::io("write an entry to", &self.names.raft)(io::Error::new(
            io::ErrorKind::InvalidInput,
            what.into(),
        ))
    }

    fn vote(&self, volume_id: [u8; 16], term: u64) -> Result<(), LogError> {
        let vote = Vote {
            volume_id,
            term,
            node_id: NODE_ID,
            committed: true,
        };
        self.replace(&self.names.vote(), &self.names.raft, &vote.encode())
    }

    /// Writes the slot of `last` that is not the newest, so that a crash
    /// leaves one good slot.
    fn note_last(&self, last: &mut LastFile, index: u64, term: u64) -> Result<(), LogError> {
        let path = self.names.last();
        let Some(counter) = last.newest.counter.checked_add(1) else {
            return Err(LogError::damaged(path, "its counter is at the end"));
        };
        let next = Last {
            counter,
            index,
            term,
            ..last.newest
        };
        let [first, second] = &mut last.slots;
        let [first_at, second_at] = LAST_SLOTS;
        let (slot, offset) = if *first == Some(last.newest) {
            (second, second_at)
        } else {
            (first, first_at)
        };
        self.write(&path, offset, &next.encode())?;
        *slot = Some(next);
        last.newest = next;
        Ok(())
    }

    /// Puts a small file in place of the one with this name, or makes it:
    /// after a crash there is the old one or the new one.
    fn replace(&self, path: &Path, dir: &Path, bytes: &[u8]) -> Result<(), LogError> {
        let mut temporary = path.as_os_str().to_owned();
        temporary.push(TEMPORARY);
        let temporary = PathBuf::from(temporary);
        self.fs
            .create(&temporary, bytes)
            .map_err(LogError::io("create", &temporary))?;
        self.fs
            .rename(&temporary, path)
            .map_err(LogError::io("replace", path))?;
        self.sync_dir(dir)
    }

    fn create(&self, path: &Path, dir: &Path, bytes: &[u8]) -> Result<(), LogError> {
        self.fs
            .create(path, bytes)
            .map_err(LogError::io("create", path))?;
        self.sync_dir(dir)
    }

    fn write(&self, path: &Path, offset: u64, bytes: &[u8]) -> Result<(), LogError> {
        self.fs
            .write_at(path, offset, bytes)
            .map_err(LogError::io("write", path))
    }

    fn remove(&self, path: &Path) -> Result<(), LogError> {
        self.fs
            .remove_file(path)
            .map_err(LogError::io("remove", path))
    }

    fn sync_file(&self, path: &Path) -> Result<(), LogError> {
        self.fs.sync_file(path).map_err(LogError::io("sync", path))
    }

    fn sync_dir(&self, path: &Path) -> Result<(), LogError> {
        self.fs.sync_dir(path).map_err(LogError::io("sync", path))
    }
}

/// What `last` holds.
struct LastFile {
    slots: [Option<Last>; 2],
    newest: Last,
}

fn length(bytes: &[u8]) -> u64 {
    u64::try_from(bytes.len()).unwrap_or(u64::MAX)
}
