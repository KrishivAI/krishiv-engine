// SPDX-License-Identifier: Apache-2.0
//! The recorded input files as a stream: one file per batch, as the generator read them
//! (`maxFilesPerTrigger` 1).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_session::stream_sources::{BuiltStreamSource, StreamSourceDeps, StreamSourceFactory};
use krishiv_stream::source::{ReadLimit, ReadUnit, SplitReader, StreamSource};
use krishiv_stream::sources::memory::MemorySource;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use krishiv_types::{DataType, StructField, StructType};
use serde_json::Value;

type Offsets = BTreeMap<SplitId, SourceOffset>;
type Result<T> = std::result::Result<T, KrishivError>;

/// The rows `(k, t, v)` of the files there are, in order.
#[derive(Debug, Default)]
pub(super) struct Files(pub(super) Mutex<Vec<RecordBatch>>);

/// The rows of a file with a JSON object per line.
pub(super) fn batch(file: &Path) -> RecordBatch {
    let text = std::fs::read_to_string(file).expect("an input file");
    let rows: Vec<Value> = (text.lines())
        .map(|line| serde_json::from_str(line).expect("a row"))
        .collect();
    let long = |name: &str| -> ArrayRef {
        Arc::new(
            rows.iter()
                .map(|r| r[name].as_i64())
                .collect::<Int64Array>(),
        )
    };
    let key: StringViewArray = rows.iter().map(|r| r["k"].as_str()).collect();
    RecordBatch::try_from_iter_with_nullable([
        ("k", Arc::new(key) as ArrayRef, true),
        ("t", long("t"), true),
        ("v", long("v"), true),
    ])
    .expect("rows")
}

/// The source `recorded` over the files.
#[derive(Debug)]
pub(super) struct Recorded(pub(super) Arc<Files>);

impl StreamSourceFactory for Recorded {
    fn name(&self) -> &str {
        "recorded"
    }

    fn schema(
        &self,
        _options: &BTreeMap<String, OptionValue>,
        _user_schema: Option<&StructType>,
    ) -> Result<StructType> {
        Ok(StructType::new([
            StructField::new("k", DataType::String, true),
            StructField::new("t", DataType::Long, true),
            StructField::new("v", DataType::Long, true),
        ]))
    }

    fn build(
        &self,
        id: SourceId,
        _options: &BTreeMap<String, OptionValue>,
        _deps: &StreamSourceDeps,
    ) -> Result<BuiltStreamSource> {
        let files = self.0.0.lock().unwrap_or_else(PoisonError::into_inner);
        let source = MemorySource::new(id, files[0].schema());
        for batch in files.iter() {
            source.add(batch.clone())?;
        }
        Ok(BuiltStreamSource::new(
            Arc::new(OneByOne(source)),
            "Recorded",
        ))
    }
}

/// A memory source that gives an epoch one batch at most.
#[derive(Debug)]
struct OneByOne(MemorySource);

/// `ends`, no split more than one batch after `start`. A memory source's offset is the number of batches before it.
fn one_more(start: &Offsets, ends: Offsets) -> Offsets {
    let count = |offset: &SourceOffset| {
        let bytes: &[u8] = &offset.bytes;
        u64::from_le_bytes(bytes.try_into().expect("a memory source offset"))
    };
    (ends.into_iter())
        .map(|(split, end)| {
            let next = start.get(&split).map_or(1, |from| count(from) + 1);
            let end = SourceOffset::new(end.version, &count(&end).min(next).to_le_bytes());
            (split, end)
        })
        .collect()
}

impl StreamSource for OneByOne {
    fn id(&self) -> SourceId {
        self.0.id()
    }

    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    fn replayable(&self) -> bool {
        true
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        self.0.splits()
    }

    fn initial_offset(&self, split: SplitId, start: bool) -> BoxFuture<'_, Result<SourceOffset>> {
        self.0.initial_offset(split, start)
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a Offsets,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<Offsets>> {
        Box::pin(async move { Ok(one_more(start, self.0.latest_offset(start, limit).await?)) })
    }

    fn head(&self, _cut: &Offsets) -> Option<Offsets> {
        None
    }

    fn reached(&self, split: &SplitId, at: &SourceOffset, head: &SourceOffset) -> bool {
        self.0.reached(split, at, head)
    }

    fn supports_available_now(&self) -> bool {
        true
    }

    fn prepare_available_now<'a>(&'a self, start: &'a Offsets) -> BoxFuture<'a, Result<Offsets>> {
        self.0.prepare_available_now(start)
    }

    fn latest_offset_until<'a>(
        &'a self,
        start: &'a Offsets,
        limit: &'a ReadLimit,
        until: &'a Offsets,
    ) -> BoxFuture<'a, Result<Offsets>> {
        Box::pin(async move {
            let ends = self.0.latest_offset_until(start, limit, until).await?;
            Ok(one_more(start, ends))
        })
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        self.0.read_units(split, from, to)
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        self.0.reader(unit)
    }

    fn combine_positions(
        &self,
        split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        self.0.combine_positions(split, units)
    }

    fn committed<'a>(&'a self, offsets: &'a Offsets) -> BoxFuture<'a, Result<()>> {
        self.0.committed(offsets)
    }

    fn committed_is_destructive(&self) -> bool {
        false
    }
}
