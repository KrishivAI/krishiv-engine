// SPDX-License-Identifier: Apache-2.0
//! One map output: where its frames are, in memory or in its file, and how
//! they move from one to the other.
//!
//! The file is made of *segments*: runs of frames in partition order, one
//! per spill of the map task or of the finished output. A reader finds each
//! frame by its place, so more segments cost it more seeks, not more
//! memory; a commit copies an output of more than [`MAX_SEGMENTS`] into one.
//!
//! Lock order: `disk`, then `state`. `disk` is held over file writes, by
//! the map task or by the spill hook; `state` never over I/O, so readers do
//! not wait for a spill.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use krishiv_exec::exchange::MapOutputId;
use krishiv_memory::{Reservation, SpillScope};

use super::files::OutputFile;
use super::{Result, internal, lock};

/// An output with more segments is copied into one at its commit.
pub(super) const MAX_SEGMENTS: usize = 16;

/// The copy buffer of a merge.
const COPY_BYTES: usize = 256 << 10;

/// Where one frame is.
#[derive(Debug, Clone)]
pub(super) enum Location {
    Memory(Arc<Vec<u8>>),
    File { offset: u64, len: u64 },
}

impl Location {
    pub(super) fn len(&self) -> u64 {
        match self {
            Self::Memory(b) => b.len() as u64,
            Self::File { len, .. } => *len,
        }
    }
}

/// What a frame kept in memory is charged: its buffer, the `Arc` around it
/// and its place (whose vector may have doubled).
pub(super) fn held_bytes(frame: &Vec<u8>) -> usize {
    frame.capacity() + size_of::<Vec<u8>>() + 2 * size_of::<usize>() + 2 * size_of::<Location>()
}

/// One committed (or still written) map output.
#[derive(Debug)]
pub(super) struct Output {
    pub(super) id: MapOutputId,
    pub(super) committed: AtomicBool,
    disk: Mutex<Disk>,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    /// The frames of each reduce partition, ending in `End` once committed.
    frames: Vec<Vec<Location>>,
    /// The file the frames on disk are in.
    file: Option<Arc<OutputFile>>,
    /// The bytes the frames in memory are charged.
    held: usize,
    /// Their charge; `None` when the shuffle charges none.
    memory: Option<Reservation>,
}

/// The write side of the output's file, created with its first segment.
#[derive(Debug, Default)]
struct Disk {
    file: Option<Arc<OutputFile>>,
    len: u64,
    segments: usize,
    /// The partition written last.
    last: u32,
}

impl Disk {
    /// Appends a frame of partition `reduce`.
    fn append(
        &mut self,
        scope: &SpillScope,
        id: MapOutputId,
        reduce: u32,
        frame: &[u8],
    ) -> Result<Location> {
        let file = match &self.file {
            Some(f) => f,
            None => self.file.insert(Arc::new(OutputFile::create(scope, id)?)),
        };
        let (offset, len) = (self.len, frame.len() as u64);
        file.write_at(frame, offset)?;
        self.len += len;
        if self.segments == 0 || reduce < self.last {
            self.segments += 1;
        }
        self.last = reduce;
        Ok(Location::File { offset, len })
    }
}

impl Output {
    pub(super) fn new(id: MapOutputId, partitions: u32, memory: Option<Reservation>) -> Self {
        Self {
            id,
            committed: AtomicBool::new(false),
            disk: Mutex::default(),
            state: Mutex::new(State {
                frames: (0..partitions).map(|_| Vec::new()).collect(),
                file: None,
                held: 0,
                memory,
            }),
        }
    }

    /// How many frames partition `reduce` has; `None` out of range.
    pub(super) fn frames_of(&self, reduce: u32) -> Option<usize> {
        lock(&self.state).frames.get(reduce as usize).map(Vec::len)
    }

    /// The frame bytes of partition `reduce`.
    pub(super) fn bytes_of(&self, reduce: usize) -> u64 {
        lock(&self.state)
            .frames
            .get(reduce)
            .map_or(0, |f| f.iter().map(Location::len).sum())
    }

    /// The bytes held in memory.
    pub(super) fn held(&self) -> usize {
        lock(&self.state).held
    }

    /// Keeps `frame` as the next of partition `reduce`, on `charge`.
    pub(super) fn keep(
        &self,
        reduce: u32,
        frame: Vec<u8>,
        charge: Option<Reservation>,
    ) -> Result<usize> {
        let mut state = lock(&self.state);
        let bytes = held_bytes(&frame);
        push(&mut state, reduce, Location::Memory(Arc::new(frame)))?;
        state.held += bytes;
        if let (Some(memory), Some(charge)) = (&mut state.memory, charge) {
            memory.absorb(charge);
        }
        Ok(bytes)
    }

    /// Writes `frame` to the file as the next of partition `reduce`.
    pub(super) fn append(&self, scope: &SpillScope, reduce: u32, frame: &[u8]) -> Result<()> {
        let mut disk = lock(&self.disk);
        let at = disk.append(scope, self.id, reduce, frame)?;
        let mut state = lock(&self.state);
        state.file.clone_from(&disk.file);
        push(&mut state, reduce, at)
    }

    /// Writes the frames in memory to the file as one segment and frees
    /// them; the charged bytes freed. Frames kept meanwhile stay.
    pub(super) fn spill(&self, scope: &SpillScope) -> Result<usize> {
        let mut disk = lock(&self.disk);
        let mut held = Vec::new();
        for (p, frames) in lock(&self.state).frames.iter().enumerate() {
            for (at, l) in frames.iter().enumerate() {
                if let Location::Memory(b) = l {
                    held.push((p, at, Arc::clone(b)));
                }
            }
        }
        let mut written = Vec::with_capacity(held.len());
        let mut freed = 0;
        for (p, at, frame) in &held {
            let reduce = partition(*p)?;
            written.push((*p, *at, disk.append(scope, self.id, reduce, frame)?));
            freed += held_bytes(frame);
        }
        // This copy of the handles first: the frames go with the state's.
        drop(held);
        let mut state = lock(&self.state);
        state.file.clone_from(&disk.file);
        for (p, at, l) in written {
            if let Some(slot) = state.frames.get_mut(p).and_then(|f| f.get_mut(at)) {
                *slot = l;
            }
        }
        state.held = state.held.saturating_sub(freed);
        if let Some(memory) = &mut state.memory {
            memory.shrink(freed.min(memory.size()));
        }
        Ok(freed)
    }

    /// Whether the file has more segments than a finished output keeps.
    pub(super) fn needs_merge(&self) -> bool {
        lock(&self.disk).segments > MAX_SEGMENTS
    }

    /// Copies the file's frames into a new file in partition order, without
    /// decoding them. On an error the output keeps the file it has.
    pub(super) fn merge(&self, scope: &SpillScope) -> Result<()> {
        let mut disk = lock(&self.disk);
        let Some(from) = disk.file.clone() else {
            return Ok(());
        };
        let mut moves = Vec::new();
        for (p, frames) in lock(&self.state).frames.iter().enumerate() {
            for (at, l) in frames.iter().enumerate() {
                if let Location::File { offset, len } = l {
                    moves.push((p, at, *offset, *len));
                }
            }
        }
        let to = Arc::new(OutputFile::create(scope, self.id)?);
        let mut buf = vec![0_u8; COPY_BYTES];
        // The bytes waiting in `buf`, and those already in the new file.
        let (mut filled, mut written) = (0_usize, 0_u64);
        for (_, _, offset, len) in &moves {
            let (mut offset, mut left) = (*offset, *len);
            while left > 0 {
                if filled == buf.len() {
                    to.write_at(&buf, written)?;
                    written += filled as u64;
                    filled = 0;
                }
                let room = buf.len() - filled;
                let n = usize::try_from(left).map_or(room, |l| l.min(room));
                let part = buf
                    .get_mut(filled..filled + n)
                    .ok_or_else(|| internal("a merge past its buffer".to_owned()))?;
                from.read_at(part, offset)?;
                filled += n;
                offset += n as u64;
                left -= n as u64;
            }
        }
        to.write_at(buf.get(..filled).unwrap_or_default(), written)?;
        written += filled as u64;
        disk.file = Some(Arc::clone(&to));
        disk.len = written;
        disk.segments = 1;
        disk.last = u32::MAX;
        let mut state = lock(&self.state);
        state.file = Some(to);
        let mut next = 0;
        for (p, at, _, len) in moves {
            if let Some(slot) = state.frames.get_mut(p).and_then(|f| f.get_mut(at)) {
                *slot = Location::File { offset: next, len };
            }
            next += len;
        }
        Ok(())
    }

    /// Frame `at` of partition `reduce`, and how many frames it has; `None`
    /// past the last.
    pub(super) fn frame(&self, reduce: u32, at: usize) -> Result<Option<(Arc<Vec<u8>>, usize)>> {
        let (location, file, count) = {
            let state = lock(&self.state);
            let frames = state
                .frames
                .get(reduce as usize)
                .ok_or_else(|| internal(format!("reduce partition {reduce} is out of range")))?;
            let Some(l) = frames.get(at) else {
                return Ok(None);
            };
            (l.clone(), state.file.clone(), frames.len())
        };
        let bytes = match location {
            Location::Memory(b) => b,
            Location::File { offset, len } => {
                let file =
                    file.ok_or_else(|| internal("a frame on disk without its file".to_owned()))?;
                let len = usize::try_from(len)
                    .map_err(|_| internal(format!("a frame of {len} bytes")))?;
                let mut buf = vec![0_u8; len];
                file.read_at(&mut buf, offset)?;
                Arc::new(buf)
            }
        };
        Ok(Some((bytes, count)))
    }

    /// Where the output is, for an error message.
    pub(super) fn place(&self, reduce: u32) -> String {
        lock(&self.state).file.as_ref().map_or_else(
            || {
                format!(
                    "exchange {} map {} attempt {} reduce {reduce} (memory)",
                    self.id.exchange.0, self.id.map, self.id.attempt
                )
            },
            |f| f.path().display().to_string(),
        )
    }

    pub(super) fn is_committed(&self) -> bool {
        self.committed.load(Ordering::Acquire)
    }
}

fn push(state: &mut State, reduce: u32, l: Location) -> Result<()> {
    state
        .frames
        .get_mut(reduce as usize)
        .ok_or_else(|| internal(format!("reduce partition {reduce} is out of range")))?
        .push(l);
    Ok(())
}

pub(super) fn partition(p: usize) -> Result<u32> {
    u32::try_from(p).map_err(|_| internal(format!("reduce partition {p}")))
}
