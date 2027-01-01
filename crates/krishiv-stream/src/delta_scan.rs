// SPDX-License-Identifier: Apache-2.0
//! `StreamDeltaScan`: the changes a base table had between two of its versions, as a [`StreamSource`].
//!
//! The rows after version `from`, up to and including version `to`, each with its weight; with no `from`, the
//! whole table at `to` as insertions (epoch 0). What a change is, and how it is read, is the table's own
//! business: a [`ChangeSource`] plans the range into [`ChangeUnit`]s and reads them. This module makes them a
//! source an epoch-batched task drives as any other.
//!
//! There is one split, and its offset is a [`Position`]: a version, or a part of the first one read. A range of
//! changes is read whole: a commit cannot be applied in part, so [`ReadLimit`] does not divide it. The snapshot a
//! scan starts with holds only insertions, so a byte limit cuts it between its units when the source tells their
//! sizes. What is read before its last part is not the table at any version, and only the state may hold it.
//! Versions are compared only for equality, because the snapshot ids of some formats are not ordered. The scan has
//! no state: a replay plans the same offsets again, and the source
//! must answer with the same units and rows.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_exec::Result;
use krishiv_exec::change_source::{ChangeReader, ChangeSource, ChangeUnit};
use krishiv_exec::physical::StreamDeltaScanPlan;
use krishiv_plan::TableVersion;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use crate::ivm_state::internal;
use crate::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};

#[cfg(test)]
pub(crate) mod tests;

const SPLIT: &str = "0";
const OFFSET_VERSION: u16 = 1;
/// The version of the offset inside a snapshot. A build that only knows whole versions refuses it.
const PART_VERSION: u16 = 2;
const UNIT_VERSION: u16 = 1;
/// Bytes of a read unit in front of the source's own descriptor: a flag for `from`, `from`, `to`, and the
/// version of the descriptor.
const UNIT_HEADER: usize = 1 + 8 + 8 + 2;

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
    Ok(StreamDeltaScan::new(id, source, plan.from, to))
}

impl StreamDeltaScan {
    /// Reads what `source` has after `from`, up to and including `to`.
    pub(crate) fn new(
        id: SourceId,
        source: Arc<dyn ChangeSource>,
        from: Option<TableVersion>,
        to: TableVersion,
    ) -> Self {
        Self {
            id,
            schema: source.schema(),
            from,
            to,
            source,
        }
    }

    async fn plan_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> Result<Vec<ReadUnit>> {
        let from = Position::of(&from)?;
        let to = match to {
            Some(offset) => Position::of(&offset)?,
            None => Position::At(self.to),
        };
        if from == to {
            return Ok(Vec::new());
        }
        let (from, to, units) = match (from, to) {
            (Position::At(from), Position::At(to)) => {
                (Some(from), to, self.source.units(Some(from), to).await?)
            }
            (Position::Start, Position::At(to)) => (None, to, self.source.units(None, to).await?),
            (Position::Start | Position::Part(_), Position::At(_) | Position::Part(_)) => {
                let (to, units) = self.snapshot_part(from, to).await?;
                (None, to, units)
            }
            (_, Position::Start) | (Position::At(_), Position::Part(_)) => {
                return Err(internal("a delta scan cannot end before its start"));
            }
        };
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

    /// The version and the units of a snapshot between two positions, of which at least one is inside it.
    async fn snapshot_part(
        &self,
        from: Position,
        to: Position,
    ) -> Result<(TableVersion, Vec<ChangeUnit>)> {
        let wrong = || internal("the parts of a delta scan's snapshot do not follow each other");
        let version = to.version().ok_or_else(wrong)?;
        if from.version().is_some_and(|from| from != version) {
            return Err(wrong());
        }
        let mut units = self.source.units(None, version).await?;
        let at = |position: Position| match position {
            Position::Start => Ok(0),
            Position::At(_) => Ok(units.len()),
            Position::Part(part) if part.of == units.len() => Ok(part.done),
            Position::Part(part) => Err(internal(format!(
                "the snapshot of a table at version {} has {} parts and had {} when its first ones were read",
                version.0,
                units.len(),
                part.of
            ))),
        };
        let (start, end) = (at(from)?, at(to)?);
        if start > end || end > units.len() {
            return Err(wrong());
        }
        units.truncate(end);
        Ok((version, units.split_off(start)))
    }

    /// Where the next epoch ends: at the scan's version, or inside its snapshot when that has more than `limit`.
    async fn end(&self, start: Position, limit: &ReadLimit) -> Result<Position> {
        let (version, done) = match start {
            Position::At(_) => return Ok(Position::At(self.to)),
            Position::Start => (self.to, 0),
            Position::Part(part) => (part.version, part.done),
        };
        let whole = Position::At(version);
        let Some(limit) = byte_limit(limit) else {
            return Ok(whole);
        };
        let Some(sizes) = self.source.snapshot_bytes(version).await? else {
            return Ok(whole);
        };
        let mut bytes = 0_u64;
        // One unit is always read, or a limit below its size would never end.
        let more = (sizes.iter().skip(done).enumerate())
            .take_while(|(i, size)| {
                bytes = bytes.saturating_add(**size);
                *i == 0 || bytes <= limit
            })
            .count();
        let done = done.saturating_add(more);
        Ok(if done >= sizes.len() {
            whole
        } else {
            Position::Part(Part {
                version,
                done,
                of: sizes.len(),
            })
        })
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
        ready(Ok(self.from.map_or(Position::Start, Position::At).offset())).boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        async move {
            let split = SplitId::new(SPLIT);
            let start = match start.get(&split) {
                Some(offset) => Position::of(offset)?,
                None => self.from.map_or(Position::Start, Position::At),
            };
            let end = self.end(start, limit).await?;
            Ok(BTreeMap::from([(split, end.offset())]))
        }
        .boxed()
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
        // Of the unit's range. Nobody combines the positions of a delta scan, so a part needs none of its own.
        if self.ended {
            return Position::At(self.to).offset();
        }
        self.from.map_or(Position::Start, Position::At).offset()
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

/// The most bytes `limit` lets an epoch read, when it sets any.
fn byte_limit(limit: &ReadLimit) -> Option<u64> {
    if limit.reads_all() {
        return None;
    }
    match limit {
        ReadLimit::MaxBytes(bytes) => Some(*bytes),
        ReadLimit::Composite(limits) => limits.iter().filter_map(byte_limit).min(),
        _ => None,
    }
}

/// How far a scan has read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Position {
    /// Nothing is read.
    Start,
    /// Some of the units of the snapshot the scan starts with.
    Part(Part),
    /// Everything up to and including the version.
    At(TableVersion),
}

/// A position inside a snapshot: `done` of its `of` units are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Part {
    version: TableVersion,
    done: usize,
    of: usize,
}

impl Position {
    /// The position an offset of a delta scan stands for.
    pub(crate) fn of(offset: &SourceOffset) -> Result<Self> {
        let position = match offset.version {
            OFFSET_VERSION if offset.bytes.is_empty() => Some(Self::Start),
            OFFSET_VERSION => <[u8; 8]>::try_from(&offset.bytes[..])
                .ok()
                .map(|bytes| Self::At(TableVersion(i64::from_le_bytes(bytes)))),
            PART_VERSION => part_of(&offset.bytes).map(Self::Part),
            _ => None,
        };
        position.ok_or_else(|| internal("not an offset of a delta scan"))
    }

    fn offset(self) -> SourceOffset {
        match self {
            Self::Start => SourceOffset::new(OFFSET_VERSION, &[]),
            Self::At(version) => SourceOffset::new(OFFSET_VERSION, &version.0.to_le_bytes()),
            Self::Part(part) => {
                let mut bytes = part.version.0.to_le_bytes().to_vec();
                bytes.extend_from_slice(&(part.done as u64).to_le_bytes());
                bytes.extend_from_slice(&(part.of as u64).to_le_bytes());
                SourceOffset::new(PART_VERSION, &bytes)
            }
        }
    }

    /// The version read, in whole or in part.
    pub(crate) const fn version(self) -> Option<TableVersion> {
        match self {
            Self::Start => None,
            Self::Part(part) => Some(part.version),
            Self::At(version) => Some(version),
        }
    }

    /// Whether the rows read are only a part of a snapshot.
    pub(crate) const fn is_part(self) -> bool {
        matches!(self, Self::Part(_))
    }
}

fn part_of(bytes: &[u8]) -> Option<Part> {
    let (version, bytes) = bytes.split_first_chunk::<8>()?;
    let (done, bytes) = bytes.split_first_chunk::<8>()?;
    let of = <[u8; 8]>::try_from(bytes).ok()?;
    let part = Part {
        version: TableVersion(i64::from_le_bytes(*version)),
        done: usize::try_from(u64::from_le_bytes(*done)).ok()?,
        of: usize::try_from(u64::from_le_bytes(of)).ok()?,
    };
    (part.done < part.of).then_some(part)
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
