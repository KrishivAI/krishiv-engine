// SPDX-License-Identifier: Apache-2.0
//! Turns sorted rows and cuts into as many data files as their size asks for. A file is built whole in memory and
//! created with one request, because only such a request can refuse to replace an object.

use std::sync::Arc;

use bytes::Bytes;

use super::file::FormatError;
use super::file::writer::FileWriter;
use super::files::{StateFiles, StoreError};
use super::types::{Cut, FileEntry, Fragment, NextName, Stamp};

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
        self.pause(cut.from.len()).await;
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
        self.writer
            .add_row(key, value)
            .map_err(|e: FormatError| e.of(&Arc::from("(not yet written)")))?;
        self.pause(row).await;
        Ok(())
    }

    /// Ends the file at hand if a row of `bytes` does not go into it.
    pub(crate) async fn room_for(&mut self, bytes: usize) -> Result<(), StoreError> {
        let rows = self.writer.row_bytes().saturating_add(bytes as u64);
        if (rows > self.limits.rows && !self.writer.is_empty())
            || self.writer.side_bytes() >= self.limits.side
            || self.writer.index_bytes() >= self.limits.side / 2
        {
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
        let name = (self.names)();
        let mut built = writer.finish(Arc::clone(&name)).map_err(|e| e.of(&name))?;
        let chunks = std::mem::take(&mut built.chunks);
        self.files.create(&name, chunks).await?;
        self.done.push(built.entry(self.at, self.level));
        Ok(())
    }

    /// The entries of all files, which are durable.
    pub(crate) async fn finish(mut self) -> Result<Vec<FileEntry>, StoreError> {
        self.end_file().await?;
        Ok(self.done)
    }
}

/// Stores one part ([`DataFiles::write`](super::types::DataFiles::write)).
pub(crate) async fn write(
    files: &dyn StateFiles,
    names: &NextName,
    at: Stamp,
    part: &Fragment,
    limits: OutputLimits,
) -> Result<Vec<FileEntry>, StoreError> {
    let mut out = Outputs::new(files, names, at, 0, limits);
    for cut in &part.cuts {
        out.cut(cut).await?;
    }
    for (key, value) in &part.rows {
        out.row(key, value.as_ref()).await?;
    }
    out.finish().await
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use futures::executor::block_on;
    use krishiv_types::stream::EpochId;

    use super::*;
    use crate::key::{StateSlot, encode_key};
    use crate::native::file::reader::{DataFile, read};
    use crate::native::testing::MemFiles;
    use crate::native::types::{CutStamp, Row, Valid};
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

    fn check(part: &Fragment, limits: OutputLimits) -> (MemFiles, Vec<FileEntry>) {
        let files = MemFiles::default();
        let entries = block_on(write(&files, &names(), AT, part, limits)).unwrap();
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
            let file = block_on(DataFile::open(&files, entry)).unwrap();
            for at in file.cuts_at(|_, _| true) {
                let stored = block_on(read(&files, &entry.name, at)).unwrap();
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
        let files = MemFiles::default();
        files.put("d/0", Bytes::new());
        let part = Fragment {
            rows: vec![row(1, 1)],
            cuts: Vec::new(),
        };
        let result = block_on(write(&files, &names(), AT, &part, OutputLimits::default()));
        assert!(matches!(result, Err(StoreError::Exists { file }) if &*file == "d/0"));
        assert!(files.objects.lock().unwrap()["d/0"].is_empty());
    }
}
