// SPDX-License-Identifier: Apache-2.0
//! DELETE, UPDATE and MERGE: rows are marked deleted in place, and their new values are appended.
//!
//! A statement reads the table with two more columns, the fragment and the offset of each row, and
//! sends them back with what becomes of the row. The commit adds the offsets to the deletion files
//! of their fragments and the new rows as new fragments, in one version. As lance-spark does, a
//! statement that matches nothing makes a version too.
//!
//! On a table with stable row ids a changed row keeps its `_rowid`, in UPDATE and in MERGE alike.
//! (lance-spark gives the rows a MERGE updates new ids.)
//!
//! A commit that loses to another writer leaves its deletion files behind, unreferenced, for the
//! table's cleanup; the new data files are deleted.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array as _, BooleanArray, RecordBatch};
use arrow_schema::Schema;
use arrow_select::filter::filter_record_batch;
use futures::{StreamExt, TryStreamExt};
use krishiv_arrow_bridge::schema_59_to_60;
use krishiv_common::error::{KrishivError, KrishivInvalidArrowData};
use krishiv_exec::planner::{
    CardinalityRule, ROW_WRITE_COLUMN, RowIdScan, RowLevelCapabilities, RowLevelOperation,
    RowLevelTable, RowLevelWrite,
};
use krishiv_exec::{ROW_FILE_COLUMN, ROW_POSITION_COLUMN};
use krishiv_exec::{ScanPushdown, Sink};
use krishiv_plan::Expr;
use lance_core::{Error, Result as LanceResult};
use lance_select::RowAddrTreeMap;
use lance_table::format::{Fragment, RowIdMeta};
use lance_table::rowids::{RowIdSequence, write_row_ids};
use lance_table::transaction::{Operation, UpdateMode};
use lance_table_runtime::Table;
use lance_table_runtime::rowids::load_row_id_sequence;
use tokio::runtime::Handle;

use crate::error::internal;
use crate::extension;
use crate::options::LanceWriteOptions;
use crate::scan::LanceScan;
use crate::sink::{Job, LanceWrite, Target};
use crate::stored::existing_schema;
use crate::table::LanceTable;
use crate::types::has_nanoseconds;

/// Deletion files written at once.
const DELETION_FILES: usize = 8;

/// The fragment of a row as the engine carries it: the "data file" a row-level statement names.
pub(crate) fn fragment_name(fragment: u64) -> [u8; 8] {
    fragment.to_be_bytes()
}

/// The fragment [`fragment_name`] names.
fn fragment_of(name: &[u8]) -> Option<u64> {
    name.try_into().ok().map(u64::from_be_bytes)
}

/// What a row-level statement changes.
pub(crate) struct Changes {
    /// The version the statement read.
    pub(crate) table: Arc<Table>,
    pub(crate) planned: LanceTable,
    pub(crate) op: RowLevelOperation,
}

impl fmt::Debug for Changes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Changes")
            .field("op", &self.op)
            .field("version", &self.table.version_id())
            .finish_non_exhaustive()
    }
}

/// Which columns of a statement's rows are the table's.
#[derive(Clone, Copy)]
struct Layout {
    /// The table's columns come first.
    columns: usize,
    /// Whether the fragment and the offset follow them.
    ids: bool,
    /// Whether a flag follows those: write the row, or only delete the old one.
    write: bool,
}

impl Layout {
    fn of(schema: &Schema) -> Self {
        let mut names = schema.fields().iter().rev().map(|f| f.name().as_str());
        let mut last = names.next();
        let write = last == Some(ROW_WRITE_COLUMN);
        if write {
            last = names.next();
        }
        let ids = last == Some(ROW_POSITION_COLUMN) && names.next() == Some(ROW_FILE_COLUMN);
        let extra = if ids { 2 + usize::from(write) } else { 0 };
        Self {
            columns: schema.fields().len() - extra,
            ids,
            write: write && ids,
        }
    }
}

/// One batch of a row-level statement, taken apart.
pub(crate) struct Split {
    /// The addresses of the stored rows that go.
    pub(crate) deleted: Vec<u64>,
    /// Rows to write that get new row ids.
    pub(crate) fresh: Option<RecordBatch>,
    /// Rows to write that keep the id of the row they replace, and the addresses of those.
    pub(crate) moved: Option<(RecordBatch, Vec<u64>)>,
}

/// Checks that the stored rows which `batch` writes again keep their values in the columns `stored`.
pub(crate) fn check_rewritten(batch: &RecordBatch, stored: &Schema) -> Result<(), KrishivError> {
    let layout = Layout::of(&batch.schema());
    if !layout.ids || layout.columns == 0 {
        return Ok(());
    }
    let writes = if layout.write {
        batch.column(layout.columns + 2).as_boolean_opt()
    } else {
        None
    };
    let rewritten: Vec<bool> = addresses(batch, layout)?
        .iter()
        .enumerate()
        .map(|(row, address)| {
            address.is_some() && writes.is_none_or(|w| w.is_valid(row) && w.value(row))
        })
        .collect();
    let columns = batch.columns().iter().take(layout.columns);
    for (column, field) in columns.zip(stored.fields()) {
        // The rows were read with these rounded down to microseconds.
        if has_nanoseconds(field.data_type()) && rewritten.contains(&true) {
            return Err(KrishivInvalidArrowData {
                reason: format!(
                    "the column `{}` holds nanosecond timestamps, which a row that is read and \
                     written again would lose",
                    field.name()
                ),
            }
            .into());
        }
        extension::check_rewritten(column, field, &rewritten)?;
    }
    Ok(())
}

/// Takes `batch` apart. With `keep_ids`, rows that replace a stored one are set apart.
pub(crate) fn split(batch: &RecordBatch, keep_ids: bool) -> Result<Split, KrishivError> {
    let layout = Layout::of(&batch.schema());
    if !layout.ids {
        return Ok(Split {
            deleted: Vec::new(),
            fresh: Some(batch.clone()),
            moved: None,
        });
    }
    let addresses = addresses(batch, layout)?;
    let writes: Vec<bool> = if layout.write {
        let flags = batch
            .column(layout.columns + 2)
            .as_boolean_opt()
            .ok_or_else(|| internal("the write flag of a Lance row is not a boolean"))?;
        flags.iter().map(|flag| flag == Some(true)).collect()
    } else {
        // DELETE sends no columns, UPDATE sends every one.
        vec![layout.columns > 0; batch.num_rows()]
    };
    if addresses
        .iter()
        .zip(&writes)
        .any(|(address, write)| address.is_none() && !(layout.write && *write))
    {
        return Err(internal("a changed Lance row without its place"));
    }
    let keeps = |address: &Option<u64>| keep_ids && address.is_some();
    let columns = || {
        batch
            .project(&(0..layout.columns).collect::<Vec<_>>())
            .map_err(|e| internal(&format!("the columns of a Lance row: {e}")))
    };
    let pick = |wanted: BooleanArray| -> Result<Option<RecordBatch>, KrishivError> {
        match wanted.true_count() {
            0 => Ok(None),
            all if all == wanted.len() => columns().map(Some),
            _ => filter_record_batch(&columns()?, &wanted)
                .map(Some)
                .map_err(|e| internal(&format!("the rows of a Lance change: {e}"))),
        }
    };
    let rows = || addresses.iter().zip(&writes);
    let fresh = pick(rows().map(|(a, w)| Some(*w && !keeps(a))).collect())?;
    let moved = pick(rows().map(|(a, w)| Some(*w && keeps(a))).collect())?;
    let from = rows().filter(|(_, write)| **write).filter_map(|(a, _)| *a);
    Ok(Split {
        moved: moved.map(|batch| (batch, from.collect())),
        fresh,
        deleted: addresses.iter().flatten().copied().collect(),
    })
}

/// The address of the stored row behind each row of `batch`, null for an inserted one.
fn addresses(batch: &RecordBatch, layout: Layout) -> Result<Vec<Option<u64>>, KrishivError> {
    let files = batch.column(layout.columns);
    let positions = batch
        .column(layout.columns + 1)
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(|| internal("the offset of a Lance row is not a bigint"))?;
    let names: Vec<Option<&[u8]>> = if let Some(names) = files.as_binary_view_opt() {
        names.iter().collect()
    } else if let Some(names) = files.as_binary_opt::<i32>() {
        names.iter().collect()
    } else if let Some(names) = files.as_binary_opt::<i64>() {
        names.iter().collect()
    } else {
        return Err(internal("the fragment of a Lance row is not binary"));
    };
    names
        .into_iter()
        .zip(positions)
        .map(|row| match row {
            (None, None) => Ok(None),
            (Some(name), Some(position)) => fragment_of(name)
                .and_then(|fragment| u32::try_from(fragment).ok())
                .zip(u32::try_from(position).ok())
                .map(|(fragment, offset)| Some(u64::from(fragment) << 32 | u64::from(offset)))
                .ok_or_else(|| internal("a Lance row with a place no table has")),
            _ => Err(internal("a Lance row with half a place")),
        })
        .collect()
}

/// New fragments of one stream of rows.
pub(crate) struct Written {
    pub(crate) fragments: Vec<Fragment>,
    /// For rows that keep their ids: the old address of each, in the order of the fragments' rows.
    pub(crate) moved: Vec<u64>,
}

impl Changes {
    /// Whether a changed row keeps its row id.
    pub(crate) fn keeps_row_ids(&self) -> bool {
        self.table.manifest().uses_stable_row_ids()
    }

    /// The operation that deletes the rows at `deleted` and adds `written`. Writes the deletion
    /// files.
    pub(crate) async fn operation(
        &self,
        deleted: &RowAddrTreeMap,
        written: Vec<Written>,
    ) -> LanceResult<Operation> {
        let mut updated_fragments = Vec::new();
        let mut removed = Vec::new();
        let ids: Vec<u32> = deleted.iter().map(|(fragment, _)| *fragment).collect();
        let mut marked = futures::stream::iter(ids)
            .map(|id| self.mark(id, deleted))
            .buffered(DELETION_FILES);
        while let Some((id, fragment)) = marked.try_next().await? {
            match fragment {
                Some(fragment) => updated_fragments.push(fragment),
                None => removed.push(id),
            }
        }
        if self.op == RowLevelOperation::Delete {
            return Ok(Operation::Delete {
                updated_fragments,
                deleted_fragment_ids: removed,
                // Only for people who read the history: the rows were found by the engine.
                predicate: String::new(),
            });
        }
        let mut new_fragments = Vec::new();
        for mut part in written {
            if !part.moved.is_empty() {
                self.keep_ids(&mut part).await?;
            }
            new_fragments.append(&mut part.fragments);
        }
        Ok(Operation::Update {
            removed_fragment_ids: removed,
            updated_fragments,
            new_fragments,
            fields_modified: Vec::new(),
            compacted_sstables: Vec::new(),
            mem_wal_dir_id: None,
            // Every column may have changed, so no index may claim to cover the new fragments.
            fields_for_preserving_frag_bitmap: self
                .table
                .schema()
                .fields_pre_order()
                .filter_map(|field| u32::try_from(field.id).ok())
                .collect(),
            update_mode: Some(UpdateMode::RewriteRows),
            inserted_rows_filter: None,
            updated_fragment_offsets: None,
        })
    }

    /// Fragment `id` with its rows in `deleted` marked, `None` when no row is left.
    async fn mark(
        &self,
        id: u32,
        deleted: &RowAddrTreeMap,
    ) -> LanceResult<(u64, Option<Fragment>)> {
        let fragment = usize::try_from(id)
            .ok()
            .and_then(|id| self.table.get_fragment(id))
            .ok_or_else(|| Error::internal(format!("no fragment {id} to delete rows of")))?;
        let left = match deleted.get_fragment_bitmap(id) {
            Some(offsets) => fragment.extend_deletions(offsets.iter()).await?,
            // The map holds the whole fragment.
            None => None,
        };
        Ok((u64::from(id), left.map(|f| f.metadata().clone())))
    }

    /// Gives the rows of `part` the ids of the rows they replace.
    async fn keep_ids(&self, part: &mut Written) -> LanceResult<()> {
        // Sorted, so that the ids of one old fragment at a time are in memory.
        let mut by_address: Vec<(u64, usize)> = part.moved.iter().copied().zip(0..).collect();
        by_address.sort_unstable();
        let mut ids = vec![0_u64; part.moved.len()];
        for rows in by_address.chunk_by(|a, b| a.0 >> 32 == b.0 >> 32) {
            let Some((first, _)) = rows.first() else {
                continue;
            };
            let fragment = usize::try_from(first >> 32)
                .ok()
                .and_then(|id| self.table.get_fragment(id))
                .ok_or_else(|| Error::internal("a changed row of an unknown fragment"))?;
            let stored: Vec<u64> = load_row_id_sequence(&self.table, fragment.metadata())
                .await?
                .iter()
                .collect();
            for (address, at) in rows {
                let id = usize::try_from(address & u64::from(u32::MAX))
                    .ok()
                    .and_then(|offset| stored.get(offset))
                    .ok_or_else(|| Error::internal("a changed row past the end of its fragment"))?;
                if let Some(slot) = ids.get_mut(*at) {
                    *slot = *id;
                }
            }
        }
        let mut rest = ids.as_slice();
        for fragment in &mut part.fragments {
            let rows = fragment.physical_rows.unwrap_or(usize::MAX);
            let (own, after) = rest
                .split_at_checked(rows)
                .ok_or_else(|| Error::internal("a new fragment with more rows than were sent"))?;
            let sequence = write_row_ids(&RowIdSequence::from(own));
            fragment.row_id_meta = Some(RowIdMeta::Inline(sequence.into()));
            rest = after;
        }
        if rest.is_empty() {
            Ok(())
        } else {
            Err(Error::internal(
                "new fragments with fewer rows than were sent",
            ))
        }
    }
}

/// The row-level statements of a Lance table.
pub(crate) struct LanceRowLevel {
    table: LanceTable,
    latest: Arc<Table>,
    handle: Handle,
    op: RowLevelOperation,
}

impl fmt::Debug for LanceRowLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LanceRowLevel")
            .field("op", &self.op)
            .field("version", &self.latest.version())
            .finish_non_exhaustive()
    }
}

impl LanceRowLevel {
    /// `None` for a table opened at an older version, which takes no writes.
    pub(crate) fn new(table: &LanceTable, handle: &Handle, op: RowLevelOperation) -> Option<Self> {
        Some(Self {
            latest: Arc::clone(table.inner.latest.as_ref()?),
            table: table.clone(),
            handle: handle.clone(),
            op,
        })
    }

    fn scan_of(
        &self,
        fragments: Option<&BTreeSet<u64>>,
    ) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        let scan = LanceScan::for_row_level(
            Arc::clone(&self.table.inner),
            self.table.schema(),
            fragments,
        );
        Ok(Arc::new(RowIdScan::new(Arc::new(scan))?))
    }
}

impl RowLevelTable for LanceRowLevel {
    fn capabilities(&self) -> RowLevelCapabilities {
        let mut capabilities =
            RowLevelCapabilities::copy_on_write(CardinalityRule::SparkMergeCardinality);
        capabilities.merge_on_read = true;
        capabilities.idempotent_commit = true;
        capabilities
    }

    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        self.scan_of(None)
    }

    fn hidden_columns(&self) -> Vec<arrow_schema::Field> {
        self.table.hidden_columns()
    }

    fn scan_files(&self, files: &[Vec<u8>]) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        let fragments = files
            .iter()
            .map(|name| {
                fragment_of(name)
                    .filter(|id| self.table.inner.units.iter().any(|u| u.fragment == *id))
                    .ok_or_else(|| internal("a fragment the Lance table does not have"))
            })
            .collect::<Result<BTreeSet<_>, _>>()?;
        self.scan_of(Some(&fragments))
    }

    /// Always: Lance has no other way to change rows.
    fn merge_on_read(&self, _condition: Option<&Expr>, _qualifier: Option<&str>) -> bool {
        true
    }

    fn rewriter(&self, request: &RowLevelWrite) -> krishiv_exec::Result<Arc<dyn Sink>> {
        let layout = Layout::of(&request.input_schema);
        // Whole rewritten files would come back as second copies of their rows.
        if !layout.ids && (self.op != RowLevelOperation::Merge || !request.touched.is_empty()) {
            return Err(internal("a Lance change without the places of its rows"));
        }
        let rows = Schema::new(
            request
                .input_schema
                .fields()
                .iter()
                .take(layout.columns)
                .cloned()
                .collect::<Vec<_>>(),
        );
        let stored = schema_59_to_60(&(&self.table.inner.stored).into())?;
        Ok(Arc::new(LanceWrite::new(Job {
            handle: self.handle.clone(),
            session: self.latest.session(),
            uri: self.latest.uri().to_owned(),
            name: request.table_name.clone(),
            target: Target::RowLevel(Arc::new(Changes {
                table: Arc::clone(&self.latest),
                planned: self.table.clone(),
                op: self.op,
            })),
            stored: existing_schema(&rows, &stored)?,
            options: LanceWriteOptions::parse(&request.options)?,
            idempotency_key: request.idempotency_key(),
        })))
    }
}
