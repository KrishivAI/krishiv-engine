// SPDX-License-Identifier: Apache-2.0
//! Sans-IO LIBSVM decoder, following Spark 4.2.0's `MLUtils.parseLibSVMRecord`.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::builder::{Float64Builder, Int8Builder, Int32Builder, ListBuilder};
use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, RecordBatchOptions, StructArray,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType as ArrowType, SchemaRef};
use bytes::Bytes;

use crate::error::{FormatError, FormatResult, internal};
use crate::format::{Decoder, FileMetadata, ScanUnitMetrics, Step, UnitPlan};
use crate::io::ByteRange;
use crate::options::FormatOptions;
use crate::request::{ROW_INDEX_COLUMN, ScanRequest};
use crate::text::reader::{LineReader, LineSep, ReadChunk};
use crate::text::{BATCH_ROWS, Charset, TextMetadata};

/// One parsed row: 0-based indices in ascending order.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Point {
    pub(super) label: f64,
    pub(super) indices: Vec<i32>,
    pub(super) values: Vec<f64>,
}

/// The text of a line that starts at `offset`, without the byte order mark of the file.
pub(super) fn line_text(line: &[u8], offset: u64) -> String {
    let line = if offset == 0 {
        line.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(line)
    } else {
        line
    };
    Charset::Utf8.decode(line).into_owned()
}

fn bad_number(s: &str) -> FormatError {
    internal(format!("For input string: \"{s}\"")).into()
}

/// Java's `Double.parseDouble`: surrounding whitespace, a `d`/`f` suffix, `NaN` and `Infinity`.
fn java_double(s: &str) -> FormatResult<f64> {
    let t = s.trim_matches(|c: char| c <= ' ');
    let unsigned = t.strip_prefix(['+', '-']).unwrap_or(t);
    let negative = t.starts_with('-');
    match unsigned {
        "NaN" => return Ok(f64::NAN),
        "Infinity" => {
            return Ok(if negative {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            });
        }
        _ => {}
    }
    // Rust also accepts `inf` and `nan` in any case; Java does not.
    if !unsigned.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
        return Err(bad_number(s));
    }
    let digits = t.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(t);
    digits.parse().map_err(|_| bad_number(s))
}

/// Parses one line; `None` for a blank line or a `#` comment.
pub(super) fn parse_line(text: &str) -> FormatResult<Option<Point>> {
    let line = text.trim_matches(|c: char| c <= ' ');
    if line.is_empty() || line.starts_with('#') {
        return Ok(None);
    }
    let mut items = line.split(' ');
    let label = java_double(items.next().unwrap_or_default())?;
    let mut indices = Vec::new();
    let mut values = Vec::new();
    for item in items.filter(|i| !i.is_empty()) {
        let mut parts = item.split(':');
        let first = parts.next().unwrap_or_default();
        let index: i32 = first.parse().map_err(|_| bad_number(first))?;
        let value = parts
            .next()
            .ok_or_else(|| internal("Index 1 out of bounds for length 1".to_owned()))?;
        indices.push(index.wrapping_sub(1));
        values.push(java_double(value)?);
    }
    let mut previous = -1_i32;
    for &current in &indices {
        if current <= previous {
            return Err(internal(format!(
                "requirement failed: indices should be one-based and in ascending order; \
                 found current={current}, previous={previous}; line=\"{line}\""
            ))
            .into());
        }
        previous = current;
    }
    Ok(Some(Point {
        label,
        indices,
        values,
    }))
}

/// `numFeatures` of the `features` column's metadata, when positive.
fn table_num_features(table: &arrow_schema::Schema) -> Option<i32> {
    let field = table.field_with_name("features").ok()?;
    let json = field
        .metadata()
        .get(krishiv_types::arrow::SPARK_METADATA_KEY)?;
    let value: serde_json::Value = serde_json::from_str(json).ok()?;
    let n = value.get("numFeatures")?.as_i64()?;
    i32::try_from(n).ok().filter(|n| *n > 0)
}

#[derive(Debug)]
pub(super) struct LibSvmDecoder {
    schema: SchemaRef,
    num_features: i32,
    dense: bool,
    source: LineReader,
    prefix: Option<LineReader>,
    row_no: i64,
    done: bool,
    failed: Option<FormatError>,
    metrics: ScanUnitMetrics,
}

impl LibSvmDecoder {
    pub(super) fn new(
        m: &Arc<dyn FileMetadata>,
        units: &UnitPlan,
        req: &ScanRequest,
        o: &FormatOptions,
    ) -> FormatResult<Self> {
        let m: TextMetadata = crate::text::downcast(m)?;
        let schema = req.output_schema()?;
        let num_features = table_num_features(&req.table_schema).ok_or_else(|| {
            internal("Illegal schema for libsvm data: numFeatures is not set".to_owned())
        })?;
        let split = units.units.first().map_or(ByteRange::new(0, 0), |u| {
            ByteRange::new(u.bytes.start, u.bytes.end)
        });
        let source = LineReader::new(m.size, split, true, LineSep::Default).compressed(m.codec);
        let prefix = (req.metadata_cols.row_index && split.start > 0).then(|| {
            LineReader::new(
                m.size,
                ByteRange::new(0, split.start),
                true,
                LineSep::Default,
            )
            .compressed(m.codec)
        });
        Ok(Self {
            schema,
            num_features,
            dense: super::options::dense(o)?,
            source,
            prefix,
            row_no: 0,
            done: units.units.is_empty(),
            failed: None,
            metrics: ScanUnitMetrics {
                units: units.units.len() as u64,
                ..Default::default()
            },
        })
    }

    fn check_bounds(&self, point: &Point) -> FormatResult<()> {
        let size = self.num_features;
        match point.indices.last() {
            Some(&i) if i >= size => Err(internal(format!(
                "requirement failed: Index {i} out of bounds for vector of size {size}"
            ))
            .into()),
            _ => Ok(()),
        }
    }

    /// The `features` column as Spark's `VectorUDT` struct.
    fn features(&self, points: &[Point], target: &ArrowType) -> FormatResult<ArrayRef> {
        let ArrowType::Struct(fields) = target else {
            return Err(internal("libsvm features is not a struct".to_owned()).into());
        };
        let [type_field, size_field, indices_field, values_field] = &fields[..] else {
            return Err(internal("libsvm features is not a vector".to_owned()).into());
        };
        let (ArrowType::List(index_item), ArrowType::List(value_item)) =
            (indices_field.data_type(), values_field.data_type())
        else {
            return Err(internal("libsvm vector arrays are not lists".to_owned()).into());
        };
        let mut kinds = Int8Builder::new();
        let mut sizes = Int32Builder::new();
        let mut indices = ListBuilder::new(Int32Builder::new()).with_field(Arc::clone(index_item));
        let mut values = ListBuilder::new(Float64Builder::new()).with_field(Arc::clone(value_item));
        for p in points {
            if self.dense {
                let mut all = vec![0.0; usize::try_from(self.num_features).unwrap_or(0)];
                for (i, v) in p.indices.iter().zip(&p.values) {
                    if let Some(slot) = usize::try_from(*i).ok().and_then(|i| all.get_mut(i)) {
                        *slot = *v;
                    }
                }
                kinds.append_value(1);
                sizes.append_null();
                indices.append_null();
                values.values().append_slice(&all);
                values.append(true);
            } else {
                kinds.append_value(0);
                sizes.append_value(self.num_features);
                indices.values().append_slice(&p.indices);
                indices.append(true);
                values.values().append_slice(&p.values);
                values.append(true);
            }
        }
        let children: Vec<ArrayRef> = vec![
            Arc::new(kinds.finish()),
            Arc::new(sizes.finish()),
            Arc::new(indices.finish()),
            Arc::new(values.finish()),
        ];
        debug_assert_eq!(type_field.data_type(), children[0].data_type());
        debug_assert_eq!(size_field.data_type(), children[1].data_type());
        let array = StructArray::try_new(fields.clone(), children, None::<NullBuffer>)
            .map_err(|e| FormatError::Corrupt(e.to_string()))?;
        debug_assert_eq!(array.len(), points.len());
        Ok(Arc::new(array))
    }

    fn batch(&mut self, points: &[Point], first: i64) -> FormatResult<RecordBatch> {
        let mut arrays = Vec::with_capacity(self.schema.fields().len());
        for field in self.schema.fields() {
            let array: ArrayRef = match field.name().as_str() {
                "label" => Arc::new(Float64Array::from_iter_values(
                    points.iter().map(|p| p.label),
                )),
                "features" => self.features(points, field.data_type())?,
                ROW_INDEX_COLUMN => {
                    Arc::new(Int64Array::from((first..self.row_no).collect::<Vec<_>>()))
                }
                other => return Err(internal(format!("unknown libsvm column {other}")).into()),
            };
            arrays.push(array);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(points.len()));
        let batch = RecordBatch::try_new_with_options(Arc::clone(&self.schema), arrays, &options)
            .map_err(|e| FormatError::Corrupt(e.to_string()))?;
        self.metrics.rows += points.len() as u64;
        Ok(batch)
    }
}

impl Decoder for LibSvmDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        if let Some(e) = self.failed.take() {
            self.done = true;
            return Err(e);
        }
        if self.done {
            return Ok(Step::Done);
        }
        // Rows of the file before this split, for the row index.
        while let Some(prefix) = &mut self.prefix {
            match prefix.next_line()? {
                ReadChunk::Line(line, offset) => {
                    let text = line_text(&line, offset);
                    let text = text.trim_matches(|c: char| c <= ' ');
                    if !text.is_empty() && !text.starts_with('#') {
                        self.row_no += 1;
                    }
                }
                ReadChunk::NeedData(r) => return Ok(Step::NeedData(vec![r])),
                ReadChunk::End => self.prefix = None,
            }
        }
        let first = self.row_no;
        let mut points = Vec::new();
        let mut need = None;
        while points.len() < BATCH_ROWS {
            let parsed = match self.source.next_line() {
                Ok(ReadChunk::Line(line, offset)) => parse_line(&line_text(&line, offset)),
                Ok(ReadChunk::NeedData(r)) => {
                    need = Some(r);
                    break;
                }
                Ok(ReadChunk::End) => {
                    self.done = true;
                    break;
                }
                Err(e) => Err(e),
            };
            match parsed.and_then(|p| {
                if let Some(p) = &p {
                    self.check_bounds(p)?;
                }
                Ok(p)
            }) {
                Ok(Some(p)) => {
                    points.push(p);
                    self.row_no += 1;
                }
                Ok(None) => {}
                Err(e) if points.is_empty() => {
                    self.done = true;
                    return Err(e);
                }
                Err(e) => {
                    self.failed = Some(e);
                    break;
                }
            }
        }
        if !points.is_empty() {
            return Ok(Step::Batch(self.batch(&points, first)?));
        }
        Ok(need.map_or(Step::Done, |r| Step::NeedData(vec![r])))
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        for (range, bytes) in data {
            self.metrics.bytes_pushed += bytes.len() as u64;
            match &mut self.prefix {
                Some(prefix) => prefix.push(&range, &bytes)?,
                None => self.source.push(&range, &bytes)?,
            }
        }
        Ok(())
    }

    fn upcoming(&self, max_bytes: u64) -> Vec<Range<u64>> {
        self.prefix
            .as_ref()
            .unwrap_or(&self.source)
            .upcoming(max_bytes)
    }

    fn buffered_bytes(&self) -> usize {
        self.source.buffered_bytes() + self.prefix.as_ref().map_or(0, LineReader::buffered_bytes)
    }

    fn metrics(&self) -> ScanUnitMetrics {
        self.metrics
    }
}
