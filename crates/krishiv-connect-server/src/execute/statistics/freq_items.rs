// SPDX-License-Identifier: Apache-2.0
//! `df.stat.freqItems` (Spark's `FrequentItems.singlePassFreqItems`, a Spark 4.2.0 run): the
//! columns' batches are streamed and each column runs through Spark's `CollectFrequentItems`
//! buffer, so memory is bounded by the buffer and not by the rows; the answer is one row holding, for each column, the keys left in
//! the buffer.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, UInt32Array, new_empty_array};
use arrow_buffer::OffsetBuffer;
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::concat::concat;
use arrow_select::take::take;
use futures::StreamExt;
use krishiv_common::error::{InternalError, InvalidUsageOfStarOrRegex, KrishivError};
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::expression;

use super::{
    Run, alias, attribute, function, grouped, java_text, literal, project, requirement, unsupported,
};

/// What identifies a value in Spark's buffer (a Scala map over the boxed value).
#[derive(Clone, PartialEq, Eq, Hash)]
enum Key {
    /// NULL, a key like any other.
    Null,
    /// The row-encoded value.
    Bytes(Box<[u8]>),
    /// A NaN, which equals nothing, itself included.
    Unique(usize),
}

/// Spark's `CollectFrequentItems` buffer: at most `size` keys, each with its count and the value
/// it first came from (a copy of one element, so no batch stays alive).
struct Sketch {
    size: usize,
    map: HashMap<Key, Entry>,
    next: usize,
}

struct Entry {
    count: i64,
    value: ArrayRef,
    seq: usize,
}

impl Sketch {
    fn new(size: usize) -> Self {
        Self {
            size,
            map: HashMap::new(),
            next: 0,
        }
    }

    /// `add(key, 1)` for row `row` of `values`.
    fn add(&mut self, key: Key, values: &ArrayRef, row: usize) -> Result<(), KrishivError> {
        if let Some(entry) = self.map.get_mut(&key) {
            entry.count += 1;
            return Ok(());
        }
        if self.map.len() < self.size {
            self.insert(key, values, row)?;
            return Ok(());
        }
        let min = self.map.values().map(|e| e.count).min().unwrap_or(0);
        if 1 - min >= 0 {
            self.insert(key, values, row)?;
            self.map.retain(|_, e| e.count > min);
            for e in self.map.values_mut() {
                e.count -= min;
            }
        } else {
            for e in self.map.values_mut() {
                e.count -= 1;
            }
        }
        Ok(())
    }

    fn insert(&mut self, key: Key, values: &ArrayRef, row: usize) -> Result<(), KrishivError> {
        let index = UInt32Array::from(vec![u32::try_from(row).unwrap_or(u32::MAX)]);
        let value = take(values.as_ref(), &index, None)
            .map_err(|e| internal(format!("freqItems values: {e}")))?;
        self.next += 1;
        self.map.insert(
            key,
            Entry {
                count: 1,
                value,
                seq: self.next,
            },
        );
        Ok(())
    }

    /// The values of the keys kept, in the order they entered.
    fn values(&self) -> Vec<&dyn Array> {
        let mut kept: Vec<&Entry> = self.map.values().collect();
        kept.sort_by_key(|e| e.seq);
        kept.into_iter().map(|e| e.value.as_ref()).collect()
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// The keys of `array`, one for each row; `base` is the number of rows before it (a NaN's key is
/// its position in the column). `converter` is one for the whole column, so a dictionary's values
/// encode the same in every batch.
fn keys(
    array: &ArrayRef,
    base: usize,
    converter: &mut Option<RowConverter>,
) -> Result<Vec<Key>, KrishivError> {
    let rows = array.len();
    match array.data_type() {
        DataType::Null => Ok(vec![Key::Null; rows]),
        // Spark's map holds these by reference: a value equals only itself.
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_)
        | DataType::Map(..) => Ok((0..rows)
            .map(|i| {
                if array.is_null(i) {
                    Key::Null
                } else {
                    Key::Unique(base + i)
                }
            })
            .collect()),
        // Spark's map compares boxed floats: NaN is never found again, and -0.0 is 0.0.
        DataType::Float64 => {
            let values = array.as_primitive::<arrow_array::types::Float64Type>();
            Ok((0..rows)
                .map(|i| {
                    if values.is_null(i) {
                        Key::Null
                    } else if values.value(i).is_nan() {
                        Key::Unique(base + i)
                    } else {
                        Key::Bytes((values.value(i) + 0.0).to_bits().to_le_bytes().into())
                    }
                })
                .collect())
        }
        DataType::Float32 => {
            let values = array.as_primitive::<arrow_array::types::Float32Type>();
            Ok((0..rows)
                .map(|i| {
                    if values.is_null(i) {
                        Key::Null
                    } else if values.value(i).is_nan() {
                        Key::Unique(base + i)
                    } else {
                        Key::Bytes((values.value(i) + 0.0).to_bits().to_le_bytes().into())
                    }
                })
                .collect())
        }
        t => {
            if converter.is_none() {
                *converter = Some(
                    RowConverter::new(vec![SortField::new(t.clone())])
                        .map_err(|e| unsupported(&format!("freqItems over {t}: {e}")))?,
                );
            }
            let Some(converter) = converter.as_ref() else {
                return Err(internal("a freqItems row converter".to_owned()));
            };
            let converted = converter
                .convert_columns(&[Arc::clone(array)])
                .map_err(|e| unsupported(&format!("freqItems over {t}: {e}")))?;
            Ok(converted
                .iter()
                .enumerate()
                .map(|(i, row)| {
                    if array.is_null(i) {
                        Key::Null
                    } else {
                        Key::Bytes(row.as_ref().into())
                    }
                })
                .collect())
        }
    }
}

/// `df.stat.freqItems(columns, support)`.
pub(super) async fn freq_items(
    run: &mut Run<'_>,
    input: &pb::Relation,
    columns: &[String],
    support: f64,
) -> Result<RecordBatch, KrishivError> {
    // Spark's `require`, before the columns are resolved.
    if !(1e-4..=1.0).contains(&support) {
        return Err(requirement(format!(
            "Support must be in [1e-4, 1], but got {}.",
            java_text(support)
        )));
    }
    if columns.is_empty() {
        // `select()`: the input's rows, no columns.
        let mut rows = 0_usize;
        if !run.memo.schema_only {
            let count = function(
                "count",
                vec![literal(expression::literal::LiteralType::Integer(1))],
                false,
            );
            let batches = run
                .frame(|| grouped(input.clone(), Vec::new(), vec![count]))
                .await?
                .collect_boxed()
                .await?;
            let n = batches
                .iter()
                .find(|b| b.num_rows() > 0)
                .and_then(|b| {
                    b.column(0)
                        .as_primitive_opt::<arrow_array::types::Int64Type>()
                })
                .map(|a| a.value(0));
            rows = usize::try_from(n.unwrap_or(0)).unwrap_or(0);
        }
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows));
        return RecordBatch::try_new_with_options(Arc::new(Schema::empty()), Vec::new(), &options)
            .map_err(|e| internal(format!("a freqItems result: {e}")));
    }
    // The size of Spark's buffer: `(1 / support).toInt`.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "support is in [1e-4, 1], so 1 / support is in [1, 10000]"
    )]
    let size = (1.0 / support) as usize;
    if columns.iter().any(|c| c == "*") {
        return Err(InvalidUsageOfStarOrRegex {
            elem: "'*'".to_owned(),
            pretty_name: "expression `collect_frequent_items`".to_owned(),
        }
        .into());
    }
    let selected = || {
        project(
            input.clone(),
            columns
                .iter()
                .enumerate()
                .map(|(i, c)| alias(attribute(c), &format!("c{i}")))
                .collect(),
        )
    };
    let frame = run.frame(selected).await?;
    let schema = frame.schema_boxed().await?;
    let mut sketches: Vec<Sketch> = columns.iter().map(|_| Sketch::new(size)).collect();
    let mut converters: Vec<Option<RowConverter>> = columns.iter().map(|_| None).collect();
    if !run.memo.schema_only {
        let mut stream = frame.execute_stream_boxed().await?;
        let mut base = 0_usize;
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            for (i, (sketch, converter)) in
                sketches.iter_mut().zip(converters.iter_mut()).enumerate()
            {
                let values = batch.column(i);
                for (row, key) in keys(values, base, converter)?.into_iter().enumerate() {
                    sketch.add(key, values, row)?;
                }
            }
            base += batch.num_rows();
        }
    }
    let mut fields = Vec::with_capacity(columns.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(columns.len());
    for ((i, name), sketch) in columns.iter().enumerate().zip(&sketches) {
        let field = schema.field(i);
        let kept: ArrayRef = match sketch.values().as_slice() {
            [] => new_empty_array(field.data_type()),
            parts => concat(parts).map_err(|e| internal(format!("freqItems values: {e}")))?,
        };
        let element = Arc::new(Field::new(
            "element",
            kept.data_type().clone(),
            field.is_nullable(),
        ));
        let list = ListArray::try_new(
            element,
            OffsetBuffer::from_lengths([kept.len()]),
            kept,
            None,
        )
        .map_err(|e| internal(format!("a freqItems list: {e}")))?;
        fields.push(Field::new(
            format!("{name}_freqItems"),
            list.data_type().clone(),
            false,
        ));
        arrays.push(Arc::new(list));
    }
    super::batch_of(fields, arrays)
}
