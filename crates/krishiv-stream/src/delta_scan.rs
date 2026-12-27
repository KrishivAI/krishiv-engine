// SPDX-License-Identifier: Apache-2.0
//! `StreamDeltaScan`: the changes a base table had between two of its versions, as a [`StreamSource`].
//!
//! The rows after version `from`, up to and including version `to`, each with its weight; with no `from`, the
//! whole table at `to` as insertions (epoch 0). What a change is, and how it is read, is the table's own
//! business: a [`ChangeSource`] plans the range into [`ChangeUnit`]s and reads them. This module makes them a
//! source an epoch-batched task drives as any other.
//!
//! There is one split, and its offset is a version. A range is read whole: a commit cannot be applied in part,
//! so [`ReadLimit`] does not divide it. Versions are compared only for equality, because the snapshot ids of
//! some formats are not ordered. The scan has no state: a replay plans the same offsets again, and the source
//! must answer with the same units and rows.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_exec::Result;
use krishiv_exec::physical::StreamDeltaScanPlan;
use krishiv_exec::planner::TableVersion;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use crate::ivm_state::internal;
use crate::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};

#[cfg(test)]
pub(crate) mod tests;

const SPLIT: &str = "0";
const OFFSET_VERSION: u16 = 1;
const UNIT_VERSION: u16 = 1;
/// Bytes of a read unit in front of the source's own descriptor: a flag for `from`, `from`, `to`, and the
/// version of the descriptor.
const UNIT_HEADER: usize = 1 + 8 + 8 + 2;

/// A table that can say what changed between two of its versions.
pub trait ChangeSource: Send + Sync + fmt::Debug {
    /// The rows of a change, after the scan's projection.
    fn schema(&self) -> SchemaRef;

    /// Whether the rows read are exactly those the scan's filter keeps. If not, a filter above must remove
    /// the others.
    fn filters_exactly(&self) -> bool;

    /// The units that together hold the changes after `from` up to and including `to`; with no `from`, the
    /// whole table at `to`. The same versions always give the same units.
    fn units(
        &self,
        from: Option<TableVersion>,
        to: TableVersion,
    ) -> BoxFuture<'_, Result<Vec<ChangeUnit>>>;

    /// Opens one unit of [`Self::units`].
    fn reader(&self, unit: ChangeUnit) -> BoxFuture<'_, Result<Box<dyn ChangeReader>>>;
}

/// A part of a range of changes that one task reads. Its bytes are the source's own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeUnit {
    /// The version of `descriptor`'s form.
    pub version: u16,
    /// What the source needs to read the unit.
    pub descriptor: Arc<[u8]>,
}

/// Reads one [`ChangeUnit`].
pub trait ChangeReader: Send {
    /// The next changes, or `None` after the last. A batch without weights holds insertions. Dropping the
    /// future must lose no rows: the next call returns them.
    fn next(&mut self) -> BoxFuture<'_, Result<Option<Batch>>>;
}

/// The change feed of one base table over one range of versions.
#[derive(Debug)]
pub struct StreamDeltaScan {
    id: SourceId,
    schema: SchemaRef,
    from: Option<TableVersion>,
    to: TableVersion,
    source: Arc<dyn ChangeSource>,
}

/// The source of a plan node, over the changes `source` reads for the node's scan.
///
/// # Errors
/// `INTERNAL_ERROR` when the node's `to` is not pinned, or when it asks for something a change feed does not
/// do: row ids, runtime filters, files decided while planning, or an exact filter that `source` does not apply.
pub fn delta_scan(
    plan: &StreamDeltaScanPlan,
    id: SourceId,
    source: Arc<dyn ChangeSource>,
) -> Result<StreamDeltaScan> {
    let scan = &plan.scan;
    let Some(to) = plan.to else {
        return Err(internal(
            "a delta scan must have its end version pinned before it runs",
        ));
    };
    if scan.row_id || scan.decided.is_some() || !scan.runtime_filters.is_empty() {
        return Err(internal(
            "a delta scan has no row ids, runtime filters or files decided while planning",
        ));
    }
    if scan.filter.as_ref().is_some_and(|filter| filter.exact) && !source.filters_exactly() {
        return Err(internal(
            "a delta scan's filter is exact, but its change source does not apply it",
        ));
    }
    Ok(StreamDeltaScan {
        id,
        schema: source.schema(),
        from: plan.from,
        to,
        source,
    })
}

impl StreamDeltaScan {
    async fn plan_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> Result<Vec<ReadUnit>> {
        let from = version_of(&from)?;
        let to = match to {
            Some(offset) => version_of(&offset)?,
            None => Some(self.to),
        };
        if from == to {
            return Ok(Vec::new());
        }
        let Some(to) = to else {
            return Err(internal("a delta scan cannot end before the first version"));
        };
        let units = self.source.units(from, to).await?;
        units
            .into_iter()
            .enumerate()
            .map(|(index, unit)| {
                Ok(ReadUnit {
                    split: split.clone(),
                    index: u32::try_from(index)
                        .map_err(|_| internal("a delta scan has too many read units"))?,
                    version: UNIT_VERSION,
                    descriptor: encode_unit(from, to, &unit),
                })
            })
            .collect()
    }

    async fn open(&self, unit: ReadUnit) -> Result<Box<dyn SplitReader>> {
        let (from, to, unit) = decode_unit(&unit)?;
        let reader = self.source.reader(unit).await?;
        Ok(Box::new(DeltaReader {
            schema: Arc::clone(&self.schema),
            reader,
            from,
            to,
            ended: false,
        }))
    }
}

impl StreamSource for StreamDeltaScan {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn replayable(&self) -> bool {
        true
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        ready(Ok(vec![SplitId::new(SPLIT)])).boxed()
    }

    fn initial_offset(
        &self,
        _split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        ready(Ok(offset_of(self.from))).boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        _start: &'a BTreeMap<SplitId, SourceOffset>,
        _limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        let end = BTreeMap::from([(SplitId::new(SPLIT), offset_of(Some(self.to)))]);
        ready(Ok(end)).boxed()
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        self.plan_units(split, from, to).boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        self.open(unit).boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        _units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        Err(internal(
            "a delta scan is read a whole range at a time, so it has no positions to combine",
        ))
    }

    fn committed<'a>(
        &'a self,
        _offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        false
    }
}

struct DeltaReader {
    schema: SchemaRef,
    reader: Box<dyn ChangeReader>,
    from: Option<TableVersion>,
    to: TableVersion,
    ended: bool,
}

impl DeltaReader {
    async fn read(&mut self) -> Result<SplitEvent> {
        if self.ended {
            return Ok(SplitEvent::End);
        }
        let Some(batch) = self.reader.next().await? else {
            self.ended = true;
            return Ok(SplitEvent::End);
        };
        check_columns(&self.schema, &batch)?;
        Ok(SplitEvent::Data(batch))
    }
}

impl SplitReader for DeltaReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        self.read().boxed()
    }

    fn position(&self) -> SourceOffset {
        offset_of(if self.ended { Some(self.to) } else { self.from })
    }
}

fn check_columns(schema: &SchemaRef, batch: &Batch) -> Result<()> {
    let read = batch.data().schema();
    let fits = read.fields().len() == schema.fields().len()
        && (read.fields().iter().zip(schema.fields()))
            .all(|(read, wanted)| read.data_type() == wanted.data_type());
    if fits {
        return Ok(());
    }
    Err(internal(
        "a change source returned a batch whose columns are not those of its schema",
    ))
}

/// The offset after `version`; no bytes when nothing has been read.
fn offset_of(version: Option<TableVersion>) -> SourceOffset {
    match version {
        Some(TableVersion(version)) => SourceOffset::new(OFFSET_VERSION, &version.to_le_bytes()),
        None => SourceOffset::new(OFFSET_VERSION, &[]),
    }
}

fn version_of(offset: &SourceOffset) -> Result<Option<TableVersion>> {
    if offset.version == OFFSET_VERSION {
        if offset.bytes.is_empty() {
            return Ok(None);
        }
        if let Ok(bytes) = <[u8; 8]>::try_from(&offset.bytes[..]) {
            return Ok(Some(TableVersion(i64::from_le_bytes(bytes))));
        }
    }
    Err(internal("not an offset of a delta scan"))
}

fn encode_unit(from: Option<TableVersion>, to: TableVersion, unit: &ChangeUnit) -> Arc<[u8]> {
    let mut bytes = Vec::with_capacity(UNIT_HEADER + unit.descriptor.len());
    bytes.push(u8::from(from.is_some()));
    bytes.extend_from_slice(&from.map_or(0, |version| version.0).to_le_bytes());
    bytes.extend_from_slice(&to.0.to_le_bytes());
    bytes.extend_from_slice(&unit.version.to_le_bytes());
    bytes.extend_from_slice(&unit.descriptor);
    bytes.into()
}

fn decode_unit(unit: &ReadUnit) -> Result<(Option<TableVersion>, TableVersion, ChangeUnit)> {
    let decode = |bytes: &[u8]| {
        let (flag, bytes) = bytes.split_first_chunk::<1>()?;
        let (from, bytes) = bytes.split_first_chunk::<8>()?;
        let (to, bytes) = bytes.split_first_chunk::<8>()?;
        let (version, descriptor) = bytes.split_first_chunk::<2>()?;
        let from = match flag {
            [0] => None,
            [1] => Some(TableVersion(i64::from_le_bytes(*from))),
            _ => return None,
        };
        let unit = ChangeUnit {
            version: u16::from_le_bytes(*version),
            descriptor: descriptor.into(),
        };
        Some((from, TableVersion(i64::from_le_bytes(*to)), unit))
    };
    (unit.version == UNIT_VERSION)
        .then(|| decode(&unit.descriptor))
        .flatten()
        .ok_or_else(|| internal("not a read unit of a delta scan"))
}
