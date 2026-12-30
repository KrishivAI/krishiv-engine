// SPDX-License-Identifier: Apache-2.0
//! The fixed LIBSVM read schema; the vector size is the `numFeatures` option or the largest index.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_common::error::{KrishivError, LegacyErrorTemp3014};
use krishiv_types::arrow::SPARK_METADATA_KEY;
use krishiv_types::{ArrayType, DataType, StructField, StructType, UdtType};

use crate::error::{FormatError, FormatResult};
use crate::io::FileRef;
use crate::io::{ByteRange, IoContext};
use crate::options::FormatOptions;
use crate::text::LineSep;
use crate::text::codec::{Codec, CompressionSuffixes};
use crate::text::drive::{InferPartition, Run, infer_partition};
use crate::text::reader::{LineReader, ReadChunk};

/// The storage and classes of Spark ML's `VectorUDT`.
pub(super) fn vector_type() -> DataType {
    let storage = DataType::Struct(StructType::new(vec![
        StructField::new("type", DataType::Byte, false),
        StructField::new("size", DataType::Integer, true),
        StructField::new(
            "indices",
            DataType::Array(Arc::new(ArrayType::new(DataType::Integer, false))),
            true,
        ),
        StructField::new(
            "values",
            DataType::Array(Arc::new(ArrayType::new(DataType::Double, false))),
            true,
        ),
    ]));
    DataType::Udt(Arc::new(UdtType::jvm(
        storage,
        "org.apache.spark.ml.linalg.VectorUDT".to_owned(),
        Some("pyspark.ml.linalg.VectorUDT".to_owned()),
    )))
}

fn schema(num_features: i64) -> SchemaRef {
    let label: Field = DataType::Double.to_arrow_field("label", true);
    let mut features = vector_type().to_arrow_field("features", true);
    let mut metadata = features.metadata().clone();
    metadata.insert(
        SPARK_METADATA_KEY.to_owned(),
        format!("{{\"ml_attr\":{{\"num_attrs\":{num_features}}},\"numFeatures\":{num_features}}}"),
    );
    features = features.with_metadata(metadata);
    Arc::new(Schema::new(vec![label, features]))
}

struct Part {
    splits: VecDeque<FileRef>,
    reading: Option<(FileRef, LineReader)>,
    suffixes: CompressionSuffixes,
    /// The largest 1-based index of the last entry of any line (1 for a line
    /// with a label only, as Spark's `max(last 0-based index or 0) + 1`); `None` without a point.
    max: Option<i64>,
}

impl InferPartition for Part {
    type Shared = ();

    fn run(&mut self, _shared: &()) -> FormatResult<Run> {
        loop {
            let Some((file, reader)) = self.reading.as_mut() else {
                let Some(file) = self.splits.pop_front() else {
                    return Ok(Run::Done);
                };
                let codec = Codec::of_path(file.path.as_ref(), self.suffixes);
                let reader = LineReader::new(
                    file.size,
                    ByteRange::whole(file.size),
                    true,
                    LineSep::Default,
                )
                .compressed(codec);
                self.reading = Some((file, reader));
                continue;
            };
            match reader.next_line().map_err(|e| e.at(&file.display_path()))? {
                ReadChunk::End => self.reading = None,
                ReadChunk::NeedData(need) => return Ok(Run::Read(file.clone(), need)),
                ReadChunk::Line(line, offset) => {
                    let text = super::decode::line_text(&line, offset);
                    let Some(point) =
                        super::decode::parse_line(&text).map_err(|e| e.at(&file.display_path()))?
                    else {
                        continue;
                    };
                    // A point without features has size 0.
                    let last = point.indices.last().map_or(1, |i| i64::from(*i) + 1);
                    self.max = Some(self.max.map_or(last, |m| m.max(last)));
                }
            }
        }
    }

    fn push(&mut self, range: &Range<u64>, bytes: &Bytes) -> FormatResult<()> {
        if let Some((file, reader)) = self.reading.as_mut() {
            reader
                .push(range, bytes)
                .map_err(|e| e.at(&file.display_path()))?;
        }
        Ok(())
    }

    fn buffered_bytes(&self) -> usize {
        self.reading.as_ref().map_or(0, |(_, r)| r.buffered_bytes())
    }
}

pub(super) fn infer_schema<'a>(
    io: &'a IoContext,
    files: &'a [FileRef],
    o: &'a FormatOptions,
) -> BoxFuture<'a, FormatResult<SchemaRef>> {
    Box::pin(async move {
        if let Some(n) = super::options::num_features(o) {
            return Ok(schema(n));
        }
        let part = Part {
            splits: files.iter().cloned().collect(),
            reading: None,
            suffixes: CompressionSuffixes::of(o),
            max: None,
        };
        let part = infer_partition(io, &Arc::new(()), part).await?;
        match part.max {
            Some(n) => Ok(schema(n)),
            None => Err(FormatError::Other(KrishivError::from(
                LegacyErrorTemp3014 {},
            ))),
        }
    })
}
