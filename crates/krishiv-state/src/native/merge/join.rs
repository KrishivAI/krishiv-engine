// SPDX-License-Identifier: Apache-2.0
//! Joins files that have only cuts. The cuts pass through a few at a time, so it needs no more than a merge's reserve,
//! however many there are and however full the pool is.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;

use super::{NextName, reaches};
use crate::key::StateSlot;
use crate::native::cuts::{clip, stamp};
use crate::native::file::reader::{DataFile, slice};
use crate::native::files::StoreError;
use crate::native::output::{OutputLimits, Outputs};
use crate::native::read::{Kind, Reader};
use crate::native::types::{Cut, FileEntry, MergeJob, Stamp, Valid};

/// The most bytes that one request reads of a file.
const READ_BYTES: u64 = 512 << 10;
/// The same for all files together.
const READ_ALL: u64 = 8 << 20;
/// How many cuts wait for one that covers them or lies next to them.
const NEAR: usize = 32;

/// The cuts of one file, read piece by piece.
pub(super) struct Source {
    entry: Arc<FileEntry>,
    /// The most bytes that one request reads.
    longest: u64,
    /// Where the pieces are that were not read yet.
    ahead: VecDeque<Range<u64>>,
    /// Pieces that were read, each with its place in the file.
    stored: VecDeque<(u64, Bytes)>,
    cuts: VecDeque<Cut>,
}

impl Source {
    /// The cuts of `entry` in the pieces whose slots (first and last) and key groups are `wanted`, as one of `sources`
    /// that are read at once.
    pub(super) async fn open(
        reader: &Reader,
        entry: &Arc<FileEntry>,
        sources: usize,
        wanted: impl Fn((StateSlot, StateSlot), &Range<u32>) -> bool,
    ) -> Result<Self, StoreError> {
        // Its index is not kept.
        let file = reader.open(entry).await?;
        Ok(Self {
            entry: Arc::clone(entry),
            longest: READ_BYTES.min(READ_ALL / (sources as u64).max(1)),
            ahead: file.cuts_at(wanted).collect(),
            stored: VecDeque::new(),
            cuts: VecDeque::new(),
        })
    }

    /// Makes sure that `cuts` has the next cut, if there is one.
    async fn fill(&mut self, reader: &Reader) -> Result<(), StoreError> {
        while self.cuts.is_empty() {
            let Some((_, own)) = self.piece(reader).await? else {
                break;
            };
            self.cuts.extend(own);
        }
        Ok(())
    }

    /// The cuts of the next piece, and its place in the file.
    pub(super) async fn piece(
        &mut self,
        reader: &Reader,
    ) -> Result<Option<(u64, Vec<Cut>)>, StoreError> {
        while self.stored.is_empty() {
            if !self.read(reader).await? {
                return Ok(None);
            }
        }
        let Some((at, piece)) = self.stored.pop_front() else {
            return Ok(None);
        };
        let mut own = Vec::new();
        for cut in DataFile::cuts_in(&self.entry.name, &piece)? {
            own.extend(clip(&cut, &self.entry));
        }
        tokio::task::yield_now().await;
        Ok(Some((at, own)))
    }

    /// Leaves out the pieces to come whose place is not `wanted`.
    pub(super) fn keep(&mut self, wanted: impl Fn(u64) -> bool) {
        self.ahead.retain(|piece| wanted(piece.start));
        self.stored.retain(|(at, _)| wanted(*at));
    }

    /// Reads the next pieces that follow each other; `false` at the end.
    async fn read(&mut self, reader: &Reader) -> Result<bool, StoreError> {
        let Some(first) = self.ahead.pop_front() else {
            return Ok(false);
        };
        let (from, mut to) = (first.start, first.end);
        let mut pieces = vec![first];
        while let Some(next) =
            (self.ahead).pop_front_if(|n| n.start == to && n.end - from <= self.longest)
        {
            to = next.end;
            pieces.push(next);
        }
        let bytes = reader.piece(&self.entry.name, from..to, Kind::Cuts).await?;
        for at in pieces {
            let piece = slice(&bytes, at.start - from, at.end - at.start);
            // A short one fails its checksum.
            self.stored.push_back((at.start, piece.unwrap_or_default()));
        }
        Ok(true)
    }
}

fn order(cut: &Cut) -> (u16, u32, &Bytes) {
    (cut.slot.0, cut.groups.start, &cut.from)
}

/// Whether `a` hides all that `b` hides.
fn covers(a: &Cut, b: &Cut) -> bool {
    a.slot == b.slot
        && a.groups.start <= b.groups.start
        && b.groups.end <= a.groups.end
        && a.from <= b.from
        && match (&a.to, &b.to) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some(a), Some(b)) => a >= b,
        }
        && stamp(a) >= stamp(b)
}

/// Makes `last` wider if `cut` is the same one in key groups that touch its own.
fn extends(last: &mut Cut, cut: &Cut) -> bool {
    let touch = last.groups.start <= cut.groups.end && cut.groups.start <= last.groups.end;
    let same = last.slot == cut.slot && stamp(last) == stamp(cut);
    if !(touch && same && last.from == cut.from && last.to == cut.to) {
        return false;
    }
    last.groups = last.groups.start.min(cut.groups.start)..last.groups.end.max(cut.groups.end);
    true
}

/// Writes the cuts of the inputs of `job`, none of which has rows, that an older file still needs. The inputs are
/// picked so that one file has room for all.
pub(super) async fn join(
    reader: &Reader,
    job: &MergeJob,
    at: Stamp,
    names: &NextName,
    limits: OutputLimits,
) -> Result<Vec<FileEntry>, StoreError> {
    if !job.older.iter().any(|f| needs(f, at)) {
        return Ok(Vec::new());
    }
    let _reserve = reader.budget().merge().await;
    write(reader, job, names, limits).await
}

/// Whether a cut that is not newer than `at` may hide rows of `file`.
fn needs(file: &FileEntry, at: Stamp) -> bool {
    file.at < at && file.cuts_applied < Some(at.epoch)
}

/// Writes the cuts of the inputs of `job` that an older file still needs to files without rows. Their stamp is that of
/// the newest input with cuts, which may be newer than all rows of the job: no cut may be newer than its file. The
/// caller has the reserve of a merge.
pub(super) async fn write(
    reader: &Reader,
    job: &MergeJob,
    names: &NextName,
    limits: OutputLimits,
) -> Result<Vec<FileEntry>, StoreError> {
    let inputs: Vec<_> = job.inputs.iter().filter(|f| f.cuts > 0).collect();
    let Some(at) = inputs.iter().map(|f| f.at).max() else {
        return Ok(Vec::new());
    };
    let older: Vec<_> = job.older.iter().filter(|f| needs(f, at)).collect();
    if older.is_empty() {
        return Ok(Vec::new());
    }
    let whole_slots = job
        .cuts
        .iter()
        .filter(|c| c.from.is_empty() && c.to.is_none());
    let whole_slots: Vec<&Cut> = whole_slots.collect();
    let useful = |cut: &Cut| {
        !whole_slots.iter().any(|whole| covers(whole, cut)) && older.iter().any(|f| reaches(cut, f))
    };
    let mut sources = Vec::with_capacity(inputs.len());
    for entry in &inputs {
        sources.push(Source::open(reader, entry, inputs.len(), |_, _| true).await?);
    }
    let mut out = Outputs::new(reader, names, at, job.level, limits);
    let mut near: VecDeque<Cut> = VecDeque::with_capacity(NEAR + 1);
    loop {
        let mut next: Option<(usize, &Cut)> = None;
        for source in &mut sources {
            source.fill(reader).await?;
        }
        for (n, source) in sources.iter().enumerate() {
            if let Some(cut) = source.cuts.front()
                && next.is_none_or(|(_, first)| order(cut) < order(first))
            {
                next = Some((n, cut));
            }
        }
        let Some(cut) = next
            .map(|(n, _)| n)
            .and_then(|n| sources.get_mut(n)?.cuts.pop_front())
        else {
            break;
        };
        if near.iter().any(|kept| covers(kept, &cut)) || !useful(&cut) {
            continue;
        }
        if !near.iter_mut().any(|kept| extends(kept, &cut)) {
            near.retain(|kept| !covers(&cut, kept));
            near.push_back(cut);
        }
        if near.len() > NEAR
            && let Some(cut) = near.pop_front()
        {
            out.cut(&cut).await?;
        }
    }
    for cut in &near {
        out.cut(cut).await?;
    }
    out.finish().await?;
    let mut files = out.into_files();
    for file in &mut files {
        file.valid = Valid::All;
    }
    Ok(files)
}
