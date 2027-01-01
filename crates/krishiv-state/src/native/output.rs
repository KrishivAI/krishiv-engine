// SPDX-License-Identifier: Apache-2.0
//! Turns sorted rows and cuts into as many data files as their size asks for. A file is built whole in memory and
//! created with one request, because only such a request can refuse to replace an object. A merge has room for 16 MiB
//! but must get on with rows of any size, so a file with one that does not fit is uploaded in parts.

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::task::JoinSet;

use super::cuts::split;
use super::file::FormatError;
use super::file::reader::LargeRow;
use super::file::writer::FileWriter;
use super::files::{StateFiles, StoreError, Upload};
use super::merge::{WindowSlots, whole};
use super::read::Reader;
use super::types::{Cut, FileEntry, Fragment, NextName, Row, Stamp, Valid};
use crate::backend::internal;
use crate::key::StateSlot;

/// How large the two areas of an output may get in memory. A file ends when one is full.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OutputLimits {
    /// Bytes of row blocks. One larger row still gets a file.
    pub(crate) rows: u64,
    /// Bytes of index, filter parts and cut pieces. The index alone gets half, since readers hold it whole.
    pub(crate) side: usize,
    /// For [`rows`](Self::rows) of a merge, if the pool gives it the difference.
    pub(crate) merged_rows: u64,
}

impl Default for OutputLimits {
    fn default() -> Self {
        Self {
            rows: 16 << 20,
            side: 8 << 20,
            merged_rows: 64 << 20,
        }
    }
}

/// The length of every part of an upload but the last: some stores refuse parts of different lengths.
pub(super) const PART_BYTES: u64 = 8 << 20;
/// The pieces of a large row that are read at once. With what waits for the next part they fit into the area.
const PIECES: usize = 4;

/// After this many bytes of rows the task lets others run.
const YIELD_BYTES: usize = 1 << 20;

/// The files of one part or one merge.
pub(crate) struct Outputs<'a> {
    files: &'a dyn StateFiles,
    names: &'a NextName,
    at: Stamp,
    level: u8,
    limits: OutputLimits,
    writer: FileWriter,
    /// The name of the file at hand and its upload, once it has a row that the area has no room for.
    upload: Option<(Arc<str>, Box<dyn Upload>)>,
    done: Vec<FileEntry>,
    since_yield: usize,
}

impl<'a> Outputs<'a> {
    pub(crate) fn new(
        files: &'a dyn StateFiles,
        names: &'a NextName,
        at: Stamp,
        level: u8,
        limits: OutputLimits,
    ) -> Self {
        Self {
            files,
            names,
            at,
            level,
            limits,
            writer: FileWriter::new(),
            upload: None,
            done: Vec::new(),
            since_yield: 0,
        }
    }

    /// Adds a cut. Cuts come before all rows, sorted by slot, first key group and `from`.
    pub(crate) async fn cut(&mut self, cut: &Cut) -> Result<(), StoreError> {
        // Half of the area stays for the index and the filters of rows in the same file.
        if self.writer.side_bytes() >= self.limits.side / 2 {
            self.end_file().await?;
        }
        self.writer.add_cut(cut);
        self.pause(64 + cut.from.len()).await;
        Ok(())
    }

    /// Adds a row; keys ascend.
    pub(crate) async fn row(
        &mut self,
        key: &[u8],
        value: Option<&Bytes>,
    ) -> Result<(), StoreError> {
        let row = key.len() + value.map_or(0, Bytes::len);
        self.room_for(row).await?;
        self.writer.add_row(key, value).map_err(unwritten)?;
        self.send_parts().await?;
        self.pause(row).await;
        Ok(())
    }

    /// Adds `row` of `key`, which is [plain](LargeRow::is_plain), by copying its stored bytes in pieces. After an error
    /// the outputs can only be given up.
    pub(crate) async fn copy_row(
        &mut self,
        reader: &Reader,
        key: &[u8],
        row: &LargeRow,
    ) -> Result<(), StoreError> {
        if self.is_full() {
            self.end_file().await?;
        }
        let whole = self.writer.row_bytes().saturating_add(row.stored());
        if self.upload.is_none() && whole > self.limits.rows {
            let name = (self.names)();
            let upload = self.files.upload(&name).await?;
            self.upload = Some((name, upload));
        }
        let from = self
            .writer
            .start_copy(key, row.stored())
            .map_err(unwritten)?;
        self.send_parts().await?;
        let mut check = row.copy();
        let mut last = Bytes::new();
        let mut pieces = stream::iter(row.pieces())
            .map(|at| reader.piece(&row.file, at))
            .buffered(PIECES);
        while let Some(piece) = pieces.try_next().await? {
            row.check_piece(&mut check, &piece, key)?;
            self.writer.copy(piece.clone());
            last = piece;
            self.send_parts().await?;
            self.pause(last.len()).await;
        }
        let body = row.check_end(check, &last)?;
        self.writer.end_copy(from, body, &last);
        Ok(())
    }

    /// Uploads the parts that are complete, if the file at hand is uploaded.
    async fn send_parts(&mut self) -> Result<(), StoreError> {
        if let Some((_, upload)) = &mut self.upload {
            while let Some(part) = self.writer.part(PART_BYTES) {
                upload.part(part).await?;
            }
        }
        Ok(())
    }

    /// Whether the file at hand can take no row at all.
    fn is_full(&self) -> bool {
        (self.upload.is_some()
            && self.writer.row_bytes() >= self.limits.merged_rows.max(self.limits.rows))
            || self.writer.side_bytes() >= self.limits.side
            || self.writer.index_bytes() >= self.limits.side / 2
    }

    /// Ends the file at hand if a row of `bytes` does not go into it.
    pub(crate) async fn room_for(&mut self, bytes: usize) -> Result<(), StoreError> {
        let rows = self.writer.row_bytes().saturating_add(bytes as u64);
        let too_long = self.upload.is_none() && rows > self.limits.rows;
        if (too_long && !self.writer.is_empty()) || self.is_full() {
            self.end_file().await?;
        }
        Ok(())
    }

    async fn pause(&mut self, bytes: usize) {
        self.since_yield += bytes;
        if self.since_yield >= YIELD_BYTES {
            self.since_yield = 0;
            tokio::task::yield_now().await;
        }
    }

    async fn end_file(&mut self) -> Result<(), StoreError> {
        let writer = std::mem::replace(&mut self.writer, FileWriter::new());
        if writer.is_empty() {
            return Ok(());
        }
        let name = match &self.upload {
            Some((name, _)) => Arc::clone(name),
            None => (self.names)(),
        };
        let mut built = writer.finish(Arc::clone(&name)).map_err(|e| e.of(&name))?;
        let chunks = std::mem::take(&mut built.chunks);
        if let Some((_, upload)) = &mut self.upload {
            for part in parts_of(chunks) {
                upload.part(part).await?;
            }
            if let Some((_, upload)) = self.upload.take() {
                upload.finish().await?;
            }
        } else {
            self.files.create(&name, chunks).await?;
        }
        self.done.push(built.entry(self.at, self.level));
        Ok(())
    }

    /// Ends the last file.
    pub(crate) async fn finish(&mut self) -> Result<(), StoreError> {
        self.end_file().await
    }

    /// The entries of all files that are durable.
    pub(crate) fn into_files(self) -> Vec<FileEntry> {
        self.done
    }

    /// After an error: gives up an upload that was not finished.
    pub(crate) async fn give_up(self) {
        if let Some((_, upload)) = self.upload {
            upload.abort().await;
        }
    }
}

fn unwritten(e: FormatError) -> StoreError {
    e.of(&Arc::from("(not yet written)"))
}

/// `chunks` in parts of [`PART_BYTES`], the last one shorter.
fn parts_of(chunks: Vec<Bytes>) -> Vec<Vec<Bytes>> {
    let size = usize::try_from(PART_BYTES).unwrap_or(usize::MAX);
    let (mut parts, mut part, mut len) = (Vec::new(), Vec::new(), 0);
    for mut chunk in chunks {
        while chunk.len() >= size - len {
            part.push(chunk.split_to(size - len));
            parts.push(std::mem::take(&mut part));
            len = 0;
        }
        if !chunk.is_empty() {
            len += chunk.len();
            part.push(chunk);
        }
    }
    if !part.is_empty() {
        parts.push(part);
    }
    parts
}

/// How many level-0 files a store builds at once. Each takes at most the two areas of an [`OutputLimits`].
pub(crate) const BUILDS: usize = 2;

/// Files of one part that are built on their own: some of its rows, and all cuts if it is the first.
struct Piece {
    cuts: bool,
    rows: Range<usize>,
    /// The slots whose rows of `rows` go in, if the others go elsewhere.
    slots: Option<Arc<BTreeSet<StateSlot>>>,
}

impl Piece {
    async fn write(
        self,
        files: &dyn StateFiles,
        names: &NextName,
        at: Stamp,
        part: &Fragment,
        limits: OutputLimits,
    ) -> Result<Vec<FileEntry>, StoreError> {
        let mut out = Outputs::new(files, names, at, 0, limits);
        if self.cuts {
            for cut in &part.cuts {
                out.cut(cut).await?;
            }
        }
        let slots = self.slots.as_deref();
        for (key, value) in part.rows.get(self.rows).unwrap_or_default() {
            if slots.is_none_or(|slots| slot_of(key).is_some_and(|slot| slots.contains(&slot))) {
                out.row(key, value.as_ref()).await?;
            }
        }
        out.finish().await?;
        let mut done = out.into_files();
        if let Some(slots) = slots {
            let valid = Valid::Slots(whole(slots.iter().copied()));
            for file in &mut done {
                file.valid = valid.clone();
            }
        }
        Ok(done)
    }
}

fn slot_of(key: &[u8]) -> Option<StateSlot> {
    split(key).map(|((_, slot), _)| slot)
}

/// Cuts the rows of `slots` (`None`: all) into ranges of about the same size, none over `limit` unless one row is.
fn even(rows: &[Row], slots: Option<&BTreeSet<StateSlot>>, limit: u64) -> Vec<Range<usize>> {
    let size = |(key, value): &Row| {
        let own = slots.is_none_or(|slots| slot_of(key).is_some_and(|slot| slots.contains(&slot)));
        let bytes = key.len() + value.as_ref().map_or(0, Bytes::len);
        if own { bytes as u64 } else { 0 }
    };
    let total: u64 = rows.iter().map(size).sum();
    // A range ends with the row that reaches its share, so a share leaves some room.
    let share = total.div_ceil(total.div_ceil((limit - limit / 16).max(1)).max(1));
    let (mut ranges, mut from, mut bytes) = (Vec::new(), 0, 0);
    for (n, row) in rows.iter().enumerate() {
        let row = size(row);
        if bytes > 0 && bytes + row > limit {
            ranges.push(from..n);
            (from, bytes) = (n, 0);
        }
        bytes += row;
        if bytes > 0 && bytes >= share {
            ranges.push(from..n + 1);
            (from, bytes) = (n + 1, 0);
        }
    }
    if bytes > 0 {
        ranges.push(from..rows.len());
    }
    ranges
}

/// Stores one part ([`DataFiles::write`](super::types::DataFiles::write)). If only some of its rows belong to
/// `windows`, those and the others get files of their own, which name their slots, and so do the cuts. Rows for more
/// than one file are built and stored by tasks of their own, as many at once as `builds` lets.
pub(crate) async fn write(
    files: &Arc<dyn StateFiles>,
    names: &NextName,
    at: Stamp,
    part: Fragment,
    windows: &WindowSlots,
    limits: OutputLimits,
    builds: &Arc<Semaphore>,
) -> Result<Vec<FileEntry>, StoreError> {
    let mut sides = [BTreeSet::new(), BTreeSet::new()];
    if !windows.is_empty() {
        for slot in part.rows.iter().filter_map(|(key, _)| slot_of(key)) {
            let [others, own] = &mut sides;
            let side = if windows.contains(&slot) { own } else { others };
            side.insert(slot);
        }
    }
    let windowed = !sides[1].is_empty();
    let sides: Vec<_> = if sides.iter().any(BTreeSet::is_empty) {
        vec![None]
    } else {
        sides.into_iter().map(|side| Some(Arc::new(side))).collect()
    };
    let mut pieces = Vec::new();
    for slots in sides {
        let ranges = even(&part.rows, slots.as_deref(), limits.rows);
        pieces.extend(ranges.into_iter().map(|rows| Piece {
            cuts: false,
            rows,
            slots: slots.clone(),
        }));
    }
    if !part.cuts.is_empty() {
        match pieces.first_mut() {
            // A file with cuts is never dropped whole, so rows of windows do not go into it.
            Some(first) if !windowed => first.cuts = true,
            _ => pieces.insert(
                0,
                Piece {
                    cuts: true,
                    rows: 0..0,
                    slots: None,
                },
            ),
        }
    }
    if pieces.len() <= 1 {
        let _build = permit(builds).await?;
        return match pieces.pop() {
            Some(piece) => piece.write(&**files, names, at, &part, limits).await,
            None => Ok(Vec::new()),
        };
    }

    let part = Arc::new(part);
    let mut done: Vec<Vec<FileEntry>> = pieces.iter().map(|_| Vec::new()).collect();
    // Dropped with this future, which stops the tasks. What they stored by then has no name in any version.
    let mut tasks = JoinSet::new();
    for (n, piece) in pieces.into_iter().enumerate() {
        let (files, names) = (Arc::clone(files), Arc::clone(names));
        let (part, builds) = (Arc::clone(&part), Arc::clone(builds));
        tasks.spawn(async move {
            let _build = permit(&builds).await?;
            let written = piece.write(&*files, &names, at, &part, limits).await?;
            Ok::<_, StoreError>((n, written))
        });
    }
    while let Some(ended) = tasks.join_next().await {
        let ended =
            ended.unwrap_or_else(|e| Err(internal(format!("a file task ended: {e}")).into()));
        match ended {
            Ok((n, written)) => {
                if let Some(place) = done.get_mut(n) {
                    *place = written;
                }
            }
            Err(e) => {
                tasks.shutdown().await;
                return Err(e);
            }
        }
    }
    Ok(done.into_iter().flatten().collect())
}

async fn permit(builds: &Semaphore) -> Result<SemaphorePermit<'_>, StoreError> {
    let permit = builds.acquire().await;
    permit.map_err(|e| internal(format!("no more files are built: {e}")).into())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use krishiv_types::stream::EpochId;

    use super::*;
    use crate::key::encode_key;
    use crate::native::file::reader::{DataFile, read};
    use crate::native::testing::{MemFiles, block_on};
    use crate::native::types::CutStamp;
    use crate::snapshot::KeyGroup;

    const AT: Stamp = Stamp {
        epoch: EpochId(8),
        part: 2,
    };

    fn names() -> NextName {
        let next = AtomicU32::new(0);
        Arc::new(move || Arc::from(format!("d/{}", next.fetch_add(1, Ordering::Relaxed))))
    }

    fn row(i: u32, value: usize) -> Row {
        let key = encode_key(
            KeyGroup::new(i / 100).unwrap(),
            StateSlot(1),
            &i.to_be_bytes(),
        );
        // Bytes that LZ4 cannot make smaller.
        let mut x = u64::from(i) | 1;
        let bytes = std::iter::repeat_with(|| {
            x = x.wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(23) ^ 0x5bd1;
            x.to_le_bytes()[3]
        });
        (key, Some(bytes.take(value).collect()))
    }

    fn all_rows(files: &MemFiles, entries: &[FileEntry]) -> Vec<Row> {
        let mut rows = Vec::new();
        for entry in entries {
            let file = block_on(DataFile::open(files, entry)).unwrap();
            block_on(file.check(files, entry)).unwrap();
            for n in 0..file.blocks() {
                let stored = block_on(read(files, &entry.name, file.block_at(n).unwrap()));
                let block = file.block(n, &stored.unwrap()).unwrap();
                let mut cursor = block.cursor();
                while let Some((k, v)) = cursor.advance().unwrap() {
                    rows.push((Bytes::copy_from_slice(k), v));
                }
            }
        }
        rows
    }

    fn check(part: &Fragment, limits: OutputLimits) -> (Arc<MemFiles>, Vec<FileEntry>) {
        let files = Arc::new(MemFiles::default());
        let entries = block_on(write(
            &(Arc::<MemFiles>::clone(&files) as Arc<dyn StateFiles>),
            &names(),
            AT,
            part.clone(),
            &WindowSlots::default(),
            limits,
            &Arc::new(Semaphore::new(BUILDS)),
        ))
        .unwrap();
        assert!(all_rows(&files, &entries) == part.rows, "the rows differ");
        for e in &entries {
            assert_eq!((e.at, e.level, &e.valid), (AT, 0, &Valid::All));
            assert_eq!(block_on(files.size(&e.name)).unwrap(), e.size);
        }
        assert_eq!(files.objects.lock().unwrap().len(), entries.len());
        (files, entries)
    }

    #[test]
    fn a_part_becomes_files_of_at_most_the_target_size() {
        let limits = OutputLimits::default();
        let part = |rows, value| Fragment {
            rows: (0..rows).map(|i| row(i, value)).collect(),
            cuts: Vec::new(),
        };
        assert!(check(&part(0, 0), limits).1.is_empty());
        assert_eq!(check(&part(1, 5), limits).1.len(), 1);
        let entries = check(&part(4_000, 10_000), limits).1;
        assert_eq!(entries.len(), 3);
        assert!(entries.iter().all(|e| e.size < (16 << 20) + (1 << 20)));
        // A row above the target has a file, and the largest block says so.
        let entries = check(&part(3, 20 << 20), limits).1;
        assert_eq!(entries.len(), 3);
        assert!(entries.iter().all(|e| e.largest_block > 20 << 20));
    }

    #[test]
    fn long_keys_end_a_file_by_its_index() {
        let rows = (0..600u32)
            .map(|i| {
                let mut user = i.to_be_bytes().to_vec();
                user.resize(60_000, b'k');
                let key = encode_key(KeyGroup::new(0).unwrap(), StateSlot(1), &user);
                (key, None)
            })
            .collect();
        let part = Fragment {
            rows,
            cuts: Vec::new(),
        };
        let limits = OutputLimits {
            rows: 1 << 30,
            side: 8 << 20,
            merged_rows: 1 << 30,
        };
        let entries = check(&part, limits).1;
        assert!(entries.len() > 3, "{}", entries.len());
        assert!(entries.iter().all(|e| e.last.open));
    }

    #[test]
    fn many_cuts_spread_over_files_and_none_is_lost() {
        let cuts: Vec<Cut> = (0..5_000u32)
            .map(|i| Cut {
                slot: StateSlot(1),
                groups: i / 10..i / 10 + 1,
                from: Bytes::from(i.to_be_bytes().to_vec()),
                to: None,
                at: CutStamp::OfFile { part: 2 },
            })
            .collect();
        let part = Fragment {
            rows: (0..500).map(|i| row(i, 9)).collect(),
            cuts: cuts.clone(),
        };
        let limits = OutputLimits {
            rows: 1 << 20,
            side: 64 << 10,
            merged_rows: 1 << 20,
        };
        let (files, entries) = check(&part, limits);
        assert!(entries.len() > 2);
        let mut back = Vec::new();
        for entry in &entries {
            let file = block_on(DataFile::open(&*files, entry)).unwrap();
            for at in file.cuts_at(|_, _| true) {
                let stored = block_on(read(&*files, &entry.name, at)).unwrap();
                back.extend(file.cuts(entry, &stored).unwrap());
            }
        }
        let fixed = |cut: Cut| Cut {
            at: CutStamp::Fixed(AT),
            ..cut
        };
        assert_eq!(back, cuts.into_iter().map(fixed).collect::<Vec<_>>());
        let total: u32 = entries.iter().map(|e| e.cuts).sum();
        assert_eq!(total, 5_000);
    }

    #[test]
    fn a_taken_name_fails_the_part() {
        let files = Arc::new(MemFiles::default());
        files.put("d/0", Bytes::new());
        let part = Fragment {
            rows: vec![row(1, 1)],
            cuts: Vec::new(),
        };
        let result = block_on(write(
            &(Arc::<MemFiles>::clone(&files) as Arc<dyn StateFiles>),
            &names(),
            AT,
            part,
            &WindowSlots::default(),
            OutputLimits::default(),
            &Arc::new(Semaphore::new(BUILDS)),
        ));
        assert!(matches!(result, Err(StoreError::Exists { file }) if &*file == "d/0"));
        assert!(files.objects.lock().unwrap()["d/0"].is_empty());
    }

    /// Rows in two slots by turns of 50, and a few cuts.
    fn two_slots() -> Fragment {
        let rows = (0..400).map(|i| {
            let slot = StateSlot(1 + u16::from(i / 50 % 2 == 1));
            let key = encode_key(KeyGroup::new(i / 100).unwrap(), slot, &i.to_be_bytes());
            (key, row(i, 20_000).1)
        });
        let cuts = (0..3).map(|i| Cut {
            slot: StateSlot(1),
            groups: i..i + 1,
            from: Bytes::new(),
            to: None,
            at: CutStamp::OfFile { part: 2 },
        });
        Fragment {
            rows: rows.collect(),
            cuts: cuts.collect(),
        }
    }

    #[test]
    fn the_files_of_a_large_part_are_built_side_by_side() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .build()
            .unwrap();
        let limits = OutputLimits {
            rows: 1 << 20,
            side: 1 << 20,
            merged_rows: 1 << 20,
        };
        let part = two_slots();
        for windows in [vec![], vec![StateSlot(2)], vec![StateSlot(1), StateSlot(2)]] {
            let mem = Arc::new(MemFiles::default());
            let files: Arc<dyn StateFiles> = Arc::<MemFiles>::clone(&mem);
            let builds = Arc::new(Semaphore::new(BUILDS));
            let own: WindowSlots = Arc::new(windows.iter().copied().collect());
            let names = names();
            let written = write(&files, &names, AT, part.clone(), &own, limits, &builds);
            let entries = runtime.block_on(written).unwrap();
            assert_eq!(builds.available_permits(), BUILDS);
            assert_eq!(mem.objects.lock().unwrap().len(), entries.len());
            assert!(entries.len() >= 8, "{} files", entries.len());
            assert!(entries.iter().all(|e| e.size < (1 << 20) + (64 << 10)));

            // All cuts are in the first file, which has no rows if there are windows.
            assert_eq!(entries[0].cuts, 3);
            assert!(entries[1..].iter().all(|e| e.cuts == 0));
            let first = all_rows(&mem, &entries[..1]);
            assert_eq!(first.is_empty(), !windows.is_empty());

            let mut rows = Vec::new();
            for entry in &entries {
                let of_file = all_rows(&mem, std::slice::from_ref(entry));
                if windows.len() == 1 && entry.cuts == 0 {
                    let slot = slot_of(&of_file[0].0).unwrap();
                    assert!(of_file.iter().all(|(key, _)| slot_of(key) == Some(slot)));
                    assert_eq!(entry.valid, Valid::Slots(whole([slot])));
                } else {
                    assert_eq!(entry.valid, Valid::All);
                }
                rows.extend(of_file);
            }
            if windows.len() == 1 {
                rows.sort();
            }
            assert!(rows == part.rows, "the rows differ");
        }
    }

    #[test]
    fn one_file_that_fails_fails_a_large_part() {
        let limits = OutputLimits {
            rows: 1 << 20,
            side: 1 << 20,
            merged_rows: 1 << 20,
        };
        let mem = Arc::new(MemFiles::default());
        mem.put("d/3", Bytes::new());
        let files: Arc<dyn StateFiles> = Arc::<MemFiles>::clone(&mem);
        let builds = Arc::new(Semaphore::new(BUILDS));
        let (names, windows) = (names(), WindowSlots::default());
        let written = write(&files, &names, AT, two_slots(), &windows, limits, &builds);
        let result = block_on(written);
        assert!(matches!(result, Err(StoreError::Exists { file }) if &*file == "d/3"));
        assert!(mem.objects.lock().unwrap()["d/3"].is_empty());
        assert_eq!(builds.available_permits(), BUILDS);
    }

    #[test]
    fn a_large_part_is_cut_evenly() {
        let sizes = |sizes: &[usize], limit| {
            let rows: Vec<Row> = (0..).zip(sizes).map(|(i, size)| row(i, *size)).collect();
            let ranges = even(&rows, None, limit);
            let ends: Vec<_> = ranges.iter().map(|r| r.end).collect();
            let starts: Vec<_> = ranges.iter().map(|r| r.start).collect();
            assert_eq!(starts, [&[0], &ends[..]].concat()[..ranges.len()]);
            assert_eq!(ends.last().copied().unwrap_or(0), rows.len());
            ranges.into_iter().map(|r| r.len()).collect::<Vec<_>>()
        };
        assert!(sizes(&[], 1_000).is_empty());
        assert_eq!(sizes(&[0; 10], 1_000), [10]);
        assert_eq!(sizes(&[92; 12], 1_000), [6, 6]);
        assert_eq!(sizes(&[5_000, 5_000, 1], 1_000), [1, 1, 1]);
        assert_eq!(sizes(&[1, 5_000, 1], 1_000), [1, 1, 1]);
    }
}
