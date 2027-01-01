// SPDX-License-Identifier: Apache-2.0
//! The Parquet files of one task over many Iceberg tables: the production [`KeyFiles`].
//!
//! A section (table, schema, spec) has one parsed [`DataFileWriter`], which writes nothing itself:
//! it conforms and splits batches, and each opened key gets a writer made from it. These writers do
//! not charge memory, since the task's writer charges [`OpenFile::held`] for all of them. Every
//! opened key writes under its own write id, so no two of them can choose the same file name, even
//! when two sections are of one table.
//!
//! The partition values seen by [`TableFiles::split`] stay in memory until the task ends and are
//! not charged: some tens of bytes per key, next to an open file or held-back rows of that key.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use iceberg::spec::TableMetadata;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_io::ScalarValue;
use krishiv_memory::Reservation;

use super::super::data_file::WrittenDataFile;
use super::super::storage::Registered;
use super::super::table_keys::refuse_encrypted;
use super::super::write::{DataFileWriter, FileGuard, TaskIds, conform};
use super::writer::{KeyFiles, OpenFile};

type Result<T> = std::result::Result<T, KrishivError>;

/// The finished files of a task, deleted when dropped.
type Finished = Arc<Mutex<Vec<FileGuard>>>;

struct SectionTable {
    template: DataFileWriter,
    /// The partition values of each key seen.
    keys: HashMap<Vec<u8>, Vec<Option<ScalarValue>>>,
}

/// The files of one task.
#[derive(Default)]
pub(crate) struct TableFiles {
    sections: BTreeMap<u32, SectionTable>,
    /// Files opened so far; it makes their write ids distinct.
    opened: u64,
    finished: Finished,
}

impl TableFiles {
    pub(crate) fn has_section(&self, section: u32) -> bool {
        self.sections.contains_key(&section)
    }

    /// Registers the table state that `section` writes with. A section that exists is left as it
    /// is. `target` overrides the table's target file size. `mem` is not charged.
    pub(crate) fn add_section(
        &mut self,
        section: u32,
        metadata: &TableMetadata,
        registered: Registered,
        ids: TaskIds<'_>,
        target: Option<u64>,
        mem: Reservation,
    ) -> Result<()> {
        if self.has_section(section) {
            return Ok(());
        }
        refuse_encrypted(metadata, "a streaming write to")?;
        let mut template = DataFileWriter::with_registered(metadata, registered, ids, 1, mem)?;
        if let Some(bytes) = target {
            template = template.with_target_file_bytes(bytes)?;
        }
        let keys = HashMap::new();
        self.sections
            .insert(section, SectionTable { template, keys });
        Ok(())
    }

    /// The rows of `batch` (of the table's schema) by partition key, keys in first-row order.
    pub(crate) fn split(
        &mut self,
        section: u32,
        batch: &RecordBatch,
    ) -> Result<Vec<(Vec<u8>, RecordBatch)>> {
        let table = self
            .sections
            .get_mut(&section)
            .ok_or_else(|| unknown(section))?;
        let batch = conform(&table.template.arrow, batch, &table.template.table)?;
        let mut out = Vec::new();
        for (key, values, rows) in table.template.split(&batch)? {
            if !table.keys.contains_key(&key) {
                table.keys.insert(key.clone(), values);
            }
            out.push((key, rows));
        }
        Ok(out)
    }
}

impl KeyFiles for TableFiles {
    type Open = KeyFile;
    type File = WrittenDataFile;

    async fn open(&mut self, section: u32, partition: &[u8]) -> Result<KeyFile> {
        let table = self
            .sections
            .get_mut(&section)
            .ok_or_else(|| unknown(section))?;
        let values = table.keys.get(partition).cloned().ok_or_else(|| {
            internal(format!(
                "a partition of section {section} was opened before its rows were split"
            ))
        })?;
        self.opened += 1;
        Ok(KeyFile {
            writer: table.template.another(self.opened),
            key: partition.to_vec(),
            values,
            finished: Arc::clone(&self.finished),
        })
    }

    fn keep(self) {
        let mut finished = self.finished.lock().unwrap_or_else(PoisonError::into_inner);
        for guard in finished.drain(..) {
            guard.keep();
        }
    }
}

/// The open file of one key.
pub(crate) struct KeyFile {
    writer: DataFileWriter,
    key: Vec<u8>,
    values: Vec<Option<ScalarValue>>,
    finished: Finished,
}

impl OpenFile for KeyFile {
    type File = WrittenDataFile;

    async fn write(&mut self, rows: &RecordBatch) -> Result<()> {
        self.writer.write_group(&self.key, &self.values, rows).await
    }

    fn held(&self) -> usize {
        self.writer.held()
    }

    fn fixed(&self) -> usize {
        self.writer.fixed()
    }

    async fn flush(&mut self) -> Result<()> {
        self.writer.flush().await
    }

    async fn finish(self) -> Result<Vec<WrittenDataFile>> {
        let (files, guard) = self.writer.finish_guarded().await?;
        self.finished
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(guard);
        Ok(files)
    }
}

fn unknown(section: u32) -> KrishivError {
    internal(format!("the dynamic sink has no table section {section}"))
}

fn internal(message: String) -> KrishivError {
    KrishivError::from(InternalError { message })
}

#[cfg(test)]
mod tests;
