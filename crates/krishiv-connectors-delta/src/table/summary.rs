// SPDX-License-Identifier: Apache-2.0
//! [`Summary`]: exact counts and bounds of a snapshot's data columns, merged over its files from the
//! log's `stats` while they are listed (0.4 F5-MD, `krishiv.optimizer.metadataAnswers`).
//!
//! It is not the optimizer's [`TableStats`](krishiv_optimizer::TableStats), which may be an
//! estimate: every number here is what a scan of the snapshot would compute, and a column the log
//! does not prove it for has none. What makes a column unprovable:
//! - a file without statistics, or without this column's (another writer's, a column added later,
//!   one outside the table's statistics columns), and statistics said not to be tight;
//! - for the bounds, any file with a deletion vector, a column whose type was widened, and a bound
//!   that is not a plain integer of the column's type or a `yyyy-MM-dd` date;
//! - for the count, a deletion vector over a file where some but not all values are NULL.
//!
//! Columns are found by physical name, as partition values are: under column mapping a file's `a`
//! may be a column since renamed. Nothing is kept per file.

use std::collections::HashMap;
use std::fmt;
use std::sync::LazyLock;

use delta_kernel::engine_data::{FilteredRowVisitor, GetData, RowIndexIterator};
use delta_kernel::expressions::ColumnName;
use delta_kernel::scan::ScanMetadata;
use delta_kernel::schema::{ColumnMetadataKey, DataType, MetadataValue, PrimitiveType};
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::{KernelError, SnapshotRef};
use krishiv_plan::Literal;
use serde::de::{DeserializeSeed, Deserializer, Error, IgnoredAny, MapAccess, SeqAccess, Visitor};

use super::ScanUnit;

/// The types whose bounds are answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Bound {
    Byte,
    Short,
    Integer,
    Long,
    Date,
}

impl Bound {
    fn of(t: &DataType) -> Option<Self> {
        Some(match t.as_primitive_opt()? {
            PrimitiveType::Byte => Self::Byte,
            PrimitiveType::Short => Self::Short,
            PrimitiveType::Integer => Self::Integer,
            PrimitiveType::Long => Self::Long,
            PrimitiveType::Date => Self::Date,
            _ => return None,
        })
    }

    /// `v` in this type; `None` when the type does not hold it.
    fn literal(self, v: i64) -> Option<Literal> {
        Some(match self {
            Self::Byte => Literal::Byte(v.try_into().ok()?),
            Self::Short => Literal::Short(v.try_into().ok()?),
            Self::Integer => Literal::Integer(v.try_into().ok()?),
            Self::Long => Literal::Long(v),
            Self::Date => Literal::Date(v.try_into().ok()?),
        })
    }
}

/// The values of a column over the files so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Range {
    Unknown,
    /// No value that is not NULL.
    Empty,
    Of(i64, i64),
}

#[derive(Debug, Clone)]
struct Column {
    /// `None`: a type whose bounds are not answered.
    bound: Option<Bound>,
    /// Its live values that are not NULL; `None`: not known.
    values: Option<u64>,
    range: Range,
}

/// The exact counts and bounds of a snapshot's data columns (see the module docs).
#[derive(Debug, Clone, Default)]
pub(crate) struct Summary {
    /// By logical name.
    columns: HashMap<String, Column>,
}

impl Summary {
    /// `count(name)`.
    pub(crate) fn count(&self, name: &str) -> Option<Literal> {
        let values = self.columns.get(name)?.values?;
        Some(Literal::Long(i64::try_from(values).ok()?))
    }

    /// `min(name)` and `max(name)`, both NULL for a column without a value.
    pub(crate) fn bounds(&self, name: &str) -> Option<(Literal, Literal)> {
        let c = self.columns.get(name)?;
        let bound = c.bound?;
        match c.range {
            Range::Unknown => None,
            Range::Empty => {
                let null = Literal::Null(Some(match bound {
                    Bound::Byte => krishiv_types::DataType::Byte,
                    Bound::Short => krishiv_types::DataType::Short,
                    Bound::Integer => krishiv_types::DataType::Integer,
                    Bound::Long => krishiv_types::DataType::Long,
                    Bound::Date => krishiv_types::DataType::Date,
                }));
                Some((null.clone(), null))
            }
            Range::Of(min, max) => Some((bound.literal(min)?, bound.literal(max)?)),
        }
    }

    /// Its estimated bytes.
    pub(crate) fn bytes(&self) -> u64 {
        let entry = std::mem::size_of::<(String, Column)>() + 1;
        let bytes: usize = self.columns.keys().map(|n| entry + n.len()).sum();
        u64::try_from(bytes).unwrap_or(u64::MAX)
    }
}

/// One statistic of one file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Stat {
    #[default]
    Missing,
    /// Present, in a form that proves nothing.
    Other,
    /// A JSON integer.
    Is(i64),
    /// A strict `yyyy-MM-dd` string, as days since the epoch: a bound of a
    /// date column only.
    Date(i64),
}

#[derive(Debug, Clone, Copy, Default)]
struct FileColumn {
    nulls: Stat,
    min: Stat,
    max: Stat,
}

/// Merges the files of one listing into a [`Summary`].
#[derive(Debug)]
pub(crate) struct Summarizer {
    /// The logical names, in the order of `columns`.
    names: Vec<String>,
    columns: Vec<Column>,
    keys: Keys,
    /// The statistics of the file being read, in the order of `columns`.
    file: Vec<FileColumn>,
    /// Whether a later file can still change an answer.
    open: bool,
}

/// Where each physical name is in the columns.
#[derive(Debug)]
struct Keys {
    physical: Vec<String>,
    index: HashMap<String, usize>,
}

impl Keys {
    /// The column `key` names. `next` is where the one before it was found plus one: writers list
    /// the columns in the table's order, so it is tried before the map.
    fn find(&self, key: &str, next: &mut usize) -> Option<usize> {
        let at = match self.physical.get(*next) {
            Some(p) if p == key => *next,
            _ => *self.index.get(key)?,
        };
        *next = at + 1;
        Some(at)
    }
}

impl Summarizer {
    /// One for the data columns of `snapshot`: top level, of a primitive type.
    pub(crate) fn of(snapshot: &SnapshotRef) -> Self {
        let tc = snapshot.table_configuration();
        let mode: ColumnMappingMode = tc.column_mapping_mode();
        let partitions = tc.metadata().partition_columns();
        let schema = snapshot.schema();
        let (mut names, mut physical, mut columns) = (Vec::new(), Vec::new(), Vec::new());
        for f in schema.fields() {
            // A CHAR column's values are padded when read.
            let char = matches!(
                f.metadata.get("__CHAR_VARCHAR_TYPE_STRING"),
                Some(MetadataValue::String(t)) if t.trim_start().to_ascii_lowercase().starts_with("char")
            );
            if f.data_type().as_primitive_opt().is_none() || char || partitions.contains(f.name()) {
                continue;
            }
            let widened = f
                .get_config_value(&ColumnMetadataKey::TypeChanges)
                .is_some();
            names.push(f.name().clone());
            physical.push(f.physical_name(mode).to_owned());
            columns.push(Column {
                bound: Bound::of(f.data_type()),
                values: Some(0),
                range: if widened {
                    Range::Unknown
                } else {
                    Range::Empty
                },
            });
        }
        Self::new(names, physical, columns)
    }

    fn new(names: Vec<String>, physical: Vec<String>, columns: Vec<Column>) -> Self {
        let index = physical
            .iter()
            .enumerate()
            .map(|(i, p)| (p.clone(), i))
            .collect();
        Self {
            file: vec![FileColumn::default(); columns.len()],
            open: !columns.is_empty(),
            names,
            columns,
            keys: Keys { physical, index },
        }
    }

    /// Adds the files of one batch of the listing: `units` are those the kernel's
    /// `visit_scan_files` gave for it, in order.
    pub(crate) fn batch(
        &mut self,
        metadata: &ScanMetadata,
        units: &[ScanUnit],
    ) -> Result<(), KernelError> {
        if !self.open {
            return Ok(());
        }
        let mut visitor = StatsVisitor {
            summary: self,
            units: units.iter(),
        };
        visitor.visit_rows_of(&metadata.scan_files)?;
        if visitor.units.next().is_some() {
            // The two visits disagree on the files, so no statistic belongs to a known one.
            self.give_up();
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Summary {
        Summary {
            columns: self.names.into_iter().zip(self.columns).collect(),
        }
    }

    fn give_up(&mut self) {
        for c in &mut self.columns {
            c.values = None;
            c.range = Range::Unknown;
        }
        self.open = false;
    }

    /// Adds one file of `records` rows, `deleted` of them in its deletion vector if it has one
    /// (`None`: without one), and the statistics `stats`.
    fn file(&mut self, records: Option<u64>, deleted: Option<u64>, stats: Option<&str>) {
        if !self.open {
            return;
        }
        let live = records.and_then(|r| r.checked_sub(deleted.unwrap_or(0)));
        let (Some(records), Some(live)) = (records, live) else {
            return self.give_up();
        };
        if records == 0 {
            return;
        }
        self.file.fill(FileColumn::default());
        let tight = stats.and_then(|s| read(s, &self.keys, &mut self.file));
        if tight != Some(true) {
            return self.give_up();
        }
        let mut open = false;
        for (c, f) in self.columns.iter_mut().zip(&self.file) {
            let nulls = match f.nulls {
                Stat::Is(n) => u64::try_from(n).ok().filter(|n| *n <= records),
                _ => None,
            };
            // With a deletion vector the NULLs counted are those of all its rows, deleted ones too.
            let values = match (nulls, deleted) {
                (Some(n), None) => Some(records - n),
                (_, Some(_)) if live == 0 => Some(0),
                (Some(0), Some(_)) => Some(live),
                (Some(n), Some(_)) if n == records => Some(0),
                _ => None,
            };
            c.values = c
                .values
                .zip(values)
                .and_then(|(all, here)| all.checked_add(here));
            c.range = match (c.bound, deleted, nulls) {
                (Some(_), None, Some(n)) if n == records => c.range,
                (Some(bound), None, Some(_)) => extend(c.range, bound, f),
                _ => Range::Unknown,
            };
            open |= c.values.is_some() || c.range != Range::Unknown;
        }
        self.open = open;
    }
}

/// `range` with the bounds of one more file.
fn extend(range: Range, bound: Bound, file: &FileColumn) -> Range {
    // A date column's bounds are date strings and the others' are integers:
    // a bound in the other form proves nothing.
    let (min, max) = match (file.min, file.max) {
        (Stat::Date(min), Stat::Date(max)) if bound == Bound::Date => (min, max),
        (Stat::Is(min), Stat::Is(max)) if bound != Bound::Date => (min, max),
        _ => return Range::Unknown,
    };
    if min > max || bound.literal(min).is_none() || bound.literal(max).is_none() {
        return Range::Unknown;
    }
    match range {
        Range::Unknown => Range::Unknown,
        Range::Empty => Range::Of(min, max),
        Range::Of(a, b) => Range::Of(a.min(min), b.max(max)),
    }
}

/// Gives each selected file's statistics text to the summary, beside its [`ScanUnit`].
struct StatsVisitor<'a> {
    summary: &'a mut Summarizer,
    units: std::slice::Iter<'a, ScanUnit>,
}

impl FilteredRowVisitor for StatsVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES: LazyLock<[ColumnName; 2]> =
            LazyLock::new(|| [ColumnName::new(["path"]), ColumnName::new(["stats"])]);
        (&*NAMES, &[DataType::STRING, DataType::STRING])
    }

    fn visit_filtered<'a>(
        &mut self,
        getters: &[&'a dyn GetData<'a>],
        rows: RowIndexIterator<'_>,
    ) -> Result<(), KernelError> {
        let [path, stats] = getters else {
            return Err(KernelError::generic("two columns of the scan files"));
        };
        for row in rows {
            let Some(path) = path.get_str(row, "path")? else {
                continue;
            };
            match self.units.next() {
                Some(u) if u.path == path => {
                    // A cardinality that cannot be read: the rows are not known.
                    let (records, deleted) = match u.dv.cardinality() {
                        Ok(deleted) => (u.records, deleted),
                        Err(_) => (None, None),
                    };
                    self.summary
                        .file(records, deleted, stats.get_str(row, "stats")?);
                }
                _ => self.summary.give_up(),
            }
        }
        Ok(())
    }
}

/// Reads the statistics `text` of one file into `file`. `Some(tight)`: whether its bounds and counts
/// are those of its rows (`tightBounds`, true when absent). `None`: not the JSON it should be.
fn read(text: &str, keys: &Keys, file: &mut [FileColumn]) -> Option<bool> {
    let mut json = serde_json::Deserializer::from_str(text);
    let tight = StatsSeed { keys, file }.deserialize(&mut json).ok()?;
    json.end().ok()?;
    Some(tight)
}

struct StatsSeed<'a> {
    keys: &'a Keys,
    file: &'a mut [FileColumn],
}

impl<'de> DeserializeSeed<'de> for StatsSeed<'_> {
    type Value = bool;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<bool, D::Error> {
        d.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for StatsSeed<'_> {
    type Value = bool;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a file's statistics")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<bool, A::Error> {
        let mut tight = true;
        while let Some(part) = map.next_key_seed(PartSeed)? {
            let part = match part {
                Part::Tight => {
                    tight = map.next_value::<Option<bool>>()?.unwrap_or(true);
                    continue;
                }
                Part::Skipped => {
                    map.next_value::<IgnoredAny>()?;
                    continue;
                }
                part => part,
            };
            map.next_value_seed(ColumnsSeed {
                part,
                keys: self.keys,
                file: self.file,
            })?;
        }
        Ok(tight)
    }
}

/// The members of a file's statistics.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Part {
    Nulls,
    Min,
    Max,
    Tight,
    Skipped,
}

struct PartSeed;

impl<'de> DeserializeSeed<'de> for PartSeed {
    type Value = Part;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Part, D::Error> {
        d.deserialize_str(self)
    }
}

impl Visitor<'_> for PartSeed {
    type Value = Part;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a member's name")
    }

    fn visit_str<E: Error>(self, name: &str) -> Result<Part, E> {
        Ok(match name {
            "nullCount" => Part::Nulls,
            "minValues" => Part::Min,
            "maxValues" => Part::Max,
            "tightBounds" => Part::Tight,
            _ => Part::Skipped,
        })
    }
}

/// `nullCount`, `minValues` or `maxValues`: one value per column.
struct ColumnsSeed<'a> {
    part: Part,
    keys: &'a Keys,
    file: &'a mut [FileColumn],
}

impl<'de> DeserializeSeed<'de> for ColumnsSeed<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for ColumnsSeed<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a statistic per column")
    }

    /// `null`: no column has it.
    fn visit_unit<E: Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut next = 0;
        while let Some(at) = map.next_key_seed(KeySeed {
            keys: self.keys,
            next: &mut next,
        })? {
            let Some(column) = at.and_then(|i| self.file.get_mut(i)) else {
                map.next_value::<IgnoredAny>()?;
                continue;
            };
            let value = map.next_value_seed(StatSeed)?;
            match self.part {
                Part::Nulls => column.nulls = value,
                Part::Min => column.min = value,
                _ => column.max = value,
            }
        }
        Ok(())
    }
}

/// The column a member names, if it is one of the summary's.
struct KeySeed<'a> {
    keys: &'a Keys,
    next: &'a mut usize,
}

impl<'de> DeserializeSeed<'de> for KeySeed<'_> {
    type Value = Option<usize>;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_str(self)
    }
}

impl Visitor<'_> for KeySeed<'_> {
    type Value = Option<usize>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a column's physical name")
    }

    fn visit_str<E: Error>(self, name: &str) -> Result<Self::Value, E> {
        Ok(self.keys.find(name, self.next))
    }
}

/// One statistic: an integer read as 64 bits, never through a double, or a date's days since the
/// epoch, kept apart: [`extend`] takes a date only as a date column's bound and an integer only as
/// another's, and a null count is an integer only.
struct StatSeed;

impl<'de> DeserializeSeed<'de> for StatSeed {
    type Value = Stat;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Stat, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for StatSeed {
    type Value = Stat;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a statistic")
    }

    fn visit_i64<E: Error>(self, v: i64) -> Result<Stat, E> {
        Ok(Stat::Is(v))
    }

    fn visit_u64<E: Error>(self, v: u64) -> Result<Stat, E> {
        Ok(i64::try_from(v).map_or(Stat::Other, Stat::Is))
    }

    fn visit_f64<E: Error>(self, _: f64) -> Result<Stat, E> {
        Ok(Stat::Other)
    }

    fn visit_bool<E: Error>(self, _: bool) -> Result<Stat, E> {
        Ok(Stat::Other)
    }

    fn visit_unit<E: Error>(self) -> Result<Stat, E> {
        Ok(Stat::Missing)
    }

    fn visit_str<E: Error>(self, v: &str) -> Result<Stat, E> {
        Ok(days(v).map_or(Stat::Other, Stat::Date))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Stat, A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(Stat::Other)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Stat, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(Stat::Other)
    }
}

/// The days since the epoch of a date written as exactly `yyyy-MM-dd`.
fn days(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let number = |digits: &[u8]| {
        digits.iter().try_fold(0_u32, |n, d| {
            d.is_ascii_digit().then(|| n * 10 + u32::from(d - b'0'))
        })
    };
    let year = i32::try_from(number(&b[..4])?).ok()?;
    let date = chrono::NaiveDate::from_ymd_opt(year, number(&b[5..7])?, number(&b[8..])?)?;
    Some((date - chrono::NaiveDate::default()).num_days())
}

#[cfg(test)]
mod tests;
