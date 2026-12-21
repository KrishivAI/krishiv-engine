// SPDX-License-Identifier: Apache-2.0
//! `count`, `min` and `max` of an Iceberg snapshot without a delete file, from its manifest entries
//! (F5-MD, `krishiv.optimizer.metadataAnswers`), as Iceberg's Spark scan pushes these aggregates down.
//! Unlike `stats.rs` (estimates) a value is used only when it is exact: `None` means "scan".
//!
//! - **Identity partition columns** (constant in every file, `provider.rs`'s `constants`): the value of the
//!   manifest, which is what a scan reads too. A filter may read only these. Iceberg's Spark scan asks the
//!   statistics of every column, so under [`AnswerMode::Spark`] a file must have them for these too.
//! - **Other top-level columns**: `count` from the null counts, `min`/`max` from the bounds. A file
//!   without the count or a bound, a date or timestamp from before the calendars agree (a file written
//!   by Spark in the legacy calendar is rebased on read), and a bound stored in another type than the
//!   column's scan. The one exception is an `int` bound of a column that is `bigint` now: it is the same
//!   value. A column that only some files are partitioned by scans.
//! - Never: `float` and `double` bounds (`-0.0`, `NaN`); string and binary bounds of data columns, which
//!   a writer may truncate. Those of a partition column are answered under
//!   [`AnswerMode::All`] only, since Spark scans for them.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_schema::FieldRef;
use krishiv_exec::planner::{AnswerMode, MetadataAggregate, MetadataAnswer, MetadataQuestion};
use krishiv_io::calendar_switch::reads_as_stored;
use krishiv_io::{FileConstants, FileRef, ScalarValue, scalar_column};
use krishiv_plan::Literal;
use krishiv_types::DataType;

use crate::plan::bounds::compare;
use crate::plan::{ContentFile, DataFileEntry, IcebergType, SchemaField, decode};

/// The live data files of a snapshot that has no delete file, and what their manifests say.
pub(super) struct Manifests<'a> {
    pub(super) entries: &'a [Arc<DataFileEntry>],
    /// Aligned with `entries`.
    pub(super) files: &'a [FileRef],
    pub(super) fields: &'a [SchemaField],
    /// The identity partition columns constant in every file, and each file's values.
    pub(super) partitions: &'a [FieldRef],
    pub(super) constants: &'a FileConstants,
    /// The columns only some files are partitioned by.
    pub(super) mixed: &'a [SchemaField],
}

/// Where the values of a column come from.
enum Column<'a> {
    /// The index of a partition column, and the column when a file needs its statistics all the same.
    Partition(usize, Option<&'a SchemaField>),
    Data(&'a SchemaField),
}

/// An aggregate and what it has seen so far.
enum Fold<'a> {
    Count(Option<Column<'a>>, i64),
    Bound(Column<'a>, &'a DataType, Ordering, Option<ScalarValue>),
}

impl Manifests<'_> {
    /// The answer to `question`, or `None`: scan.
    pub(super) fn answer(&self, question: &MetadataQuestion) -> Option<MetadataAnswer> {
        if !self.entries.is_empty() && !question.filters_files(|c| self.partition(c).is_some()) {
            return None;
        }
        let mut folds = question
            .aggregates
            .iter()
            .map(|a| self.fold(a, question.mode))
            .collect::<Option<Vec<_>>>()?;
        let mut files = 0;
        for (entry, file) in self.entries.iter().zip(self.files) {
            let values = if self.partitions.is_empty() {
                &[]
            } else {
                self.constants.get(&file.store, &file.path)?
            };
            let value = |name: &str| {
                let i = self.partition(name)?;
                scalar_column(self.partitions.get(i)?, values.get(i)?, 1).ok()
            };
            if !question.keeps(value)? {
                continue;
            }
            files += 1;
            if entry.file.record_count > 0 {
                for f in &mut folds {
                    f.add(&entry.file, values)?;
                }
            }
        }
        let values = folds.into_iter().map(Fold::finish).collect::<Option<_>>()?;
        Some(MetadataAnswer { values, files })
    }

    fn partition(&self, name: &str) -> Option<usize> {
        self.partitions.iter().position(|f| f.name() == name)
    }

    fn column(&self, name: &str, mode: AnswerMode) -> Option<Column<'_>> {
        let named = |f: &&SchemaField| f.path.0.len() == 1 && f.path.root() == name;
        if let Some(i) = self.partition(name) {
            return Some(match mode {
                AnswerMode::All => Column::Partition(i, None),
                AnswerMode::Spark => Column::Partition(i, Some(self.fields.iter().find(named)?)),
            });
        }
        if self.mixed.iter().any(|f| named(&f)) {
            return None;
        }
        self.fields.iter().find(named).map(Column::Data)
    }

    fn fold<'a>(&'a self, a: &'a MetadataAggregate, mode: AnswerMode) -> Option<Fold<'a>> {
        let (name, t, wanted) = match a {
            MetadataAggregate::Rows => return Some(Fold::Count(None, 0)),
            MetadataAggregate::Count(c) => {
                return Some(Fold::Count(Some(self.column(c, mode)?), 0));
            }
            MetadataAggregate::Min(c, t) => (c, t, Ordering::Less),
            MetadataAggregate::Max(c, t) => (c, t, Ordering::Greater),
        };
        let column = self.column(name, mode)?;
        let exact = match t {
            DataType::Boolean
            | DataType::Integer
            | DataType::Long
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::Decimal(_) => true,
            DataType::String | DataType::Binary => {
                mode == AnswerMode::All && matches!(column, Column::Partition(..))
            }
            _ => false,
        };
        exact.then_some(Fold::Bound(column, t, wanted, None))
    }
}

impl Fold<'_> {
    /// Adds a file with rows, whose partition columns hold `values`.
    fn add(&mut self, file: &ContentFile, values: &[ScalarValue]) -> Option<()> {
        match self {
            Self::Count(column, count) => {
                let nulls = match column {
                    None => 0,
                    Some(Column::Partition(i, needed)) => {
                        if let Some(f) = needed {
                            nulls(file, f)?;
                        }
                        match values.get(*i)? {
                            ScalarValue::Null => file.record_count,
                            _ => 0,
                        }
                    }
                    Some(Column::Data(f)) => nulls(file, f)?,
                };
                let live = i64::try_from(file.record_count.checked_sub(nulls)?).ok()?;
                *count = count.checked_add(live)?;
            }
            Self::Bound(column, _, wanted, best) => {
                let bounds = match wanted {
                    Ordering::Less => &file.lower_bounds,
                    _ => &file.upper_bounds,
                };
                let value = match column {
                    Column::Partition(i, needed) => {
                        if let Some(f) = needed
                            && nulls(file, f)? != file.record_count
                        {
                            bounds.get(&f.id)?;
                        }
                        values.get(*i)?.clone()
                    }
                    Column::Data(f) if nulls(file, f)? == file.record_count => ScalarValue::Null,
                    Column::Data(f) => bound(bounds.get(&f.id)?, &f.ty)?,
                };
                if value == ScalarValue::Null {
                    return Some(());
                }
                let replace = match &*best {
                    None => true,
                    Some(b) => compare(&value, b)? == *wanted,
                };
                if replace {
                    *best = Some(value);
                }
            }
        }
        Some(())
    }

    fn finish(self) -> Option<Literal> {
        match self {
            Self::Count(_, n) => Some(Literal::Long(n)),
            Self::Bound(_, t, _, None) => Some(Literal::Null(Some(t.clone()))),
            Self::Bound(_, t, _, Some(v)) => literal(v, t),
        }
    }
}

/// The nulls of the top-level column `f` in `file`, unless its counts contradict its rows.
fn nulls(file: &ContentFile, f: &SchemaField) -> Option<u64> {
    let nulls = *file.null_counts.get(&f.id)?;
    let values = *file.value_counts.get(&f.id)?;
    (nulls <= values && values == file.record_count).then_some(nulls)
}

/// A bound that is a value of the column (see the module docs).
fn bound(bytes: &[u8], ty: &IcebergType) -> Option<ScalarValue> {
    // Four bytes are a `date` from before the column was a timestamp.
    if matches!(ty, IcebergType::Timestamp | IcebergType::Timestamptz) && bytes.len() != 8 {
        return None;
    }
    decode(bytes, ty).filter(reads_as_stored)
}

fn literal(v: ScalarValue, t: &DataType) -> Option<Literal> {
    Some(match (v, t) {
        (ScalarValue::Boolean(x), DataType::Boolean) => Literal::Boolean(x),
        (ScalarValue::Int32(x), DataType::Integer) => Literal::Integer(x),
        (ScalarValue::Int64(x), DataType::Long) => Literal::Long(x),
        (ScalarValue::Date32(x), DataType::Date) => Literal::Date(x),
        (ScalarValue::TimestampMicros(x), DataType::Timestamp) => Literal::Timestamp(x),
        (ScalarValue::TimestampMicros(x), DataType::TimestampNtz) => Literal::TimestampNtz(x),
        (
            ScalarValue::Decimal128 {
                unscaled, scale, ..
            },
            DataType::Decimal(d),
        ) if i16::from(scale) == i16::from(d.scale()) => Literal::Decimal {
            unscaled,
            data_type: *d,
        },
        (ScalarValue::Utf8(x), DataType::String) => Literal::String(x),
        (ScalarValue::Binary(x), DataType::Binary) => Literal::Binary(x),
        _ => return None,
    })
}
