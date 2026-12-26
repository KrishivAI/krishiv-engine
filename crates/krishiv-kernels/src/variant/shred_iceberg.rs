// SPDX-License-Identifier: Apache-2.0
//! Iceberg's shredding inference (apache-iceberg 1.12.0,
//! `VariantShreddingAnalyzer`): a path is typed only when every value at it
//! that is not a variant null is of one type, integers and decimals widening
//! within their family. A field is kept when its count reaches a tenth of the
//! rows that hold a value (array elements count one each), at most 300 per
//! object. A time, UUID or nanosecond timestamp path, which Iceberg types,
//! stays in `value` here ([`ShreddedType`] has no such types).

use std::cmp::Ordering;
use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;
use krishiv_types::variant::{VariantKind, VariantRef};

use super::ShreddedType;

const MIN_FIELD_FREQUENCY: f64 = 0.10;
const MAX_SHREDDED_FIELDS: usize = 300;
const MAX_DEPTH: u32 = 50;
/// Fields tracked at one path; later names are not counted.
const MAX_TRACKED_FIELDS: usize = 1000;

/// The type family of the values seen at a path, widest first where it widens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Family {
    Object,
    Array,
    Boolean,
    /// Bits: 8, 16, 32 or 64.
    Int(u8),
    Decimal,
    Float,
    Double,
    String,
    Binary,
    Date,
    Timestamp,
    TimestampNtz,
    /// Types with no shredded form here, and mixtures.
    Mixed,
}

#[derive(Debug, Default)]
struct Node {
    count: u64,
    family: Option<Family>,
    /// Decimals: the most digits before the point, and the largest scale.
    integer_digits: u8,
    scale: u8,
    /// Keyed by the name's UTF-16 units, the order Java sorts strings in.
    fields: BTreeMap<Vec<u16>, (String, Node)>,
    element: Option<Box<Node>>,
}

impl Node {
    fn see(&mut self, v: &VariantRef<'_>, depth: u32) -> Result<(), KrishivError> {
        let family = match v.kind() {
            VariantKind::Null => return Ok(()),
            VariantKind::Object => Family::Object,
            VariantKind::Array => Family::Array,
            VariantKind::Bool => Family::Boolean,
            VariantKind::Int8 => Family::Int(8),
            VariantKind::Int16 => Family::Int(16),
            VariantKind::Int32 => Family::Int(32),
            VariantKind::Int64 => Family::Int(64),
            VariantKind::Decimal { precision, scale } => {
                self.integer_digits = self.integer_digits.max(precision.saturating_sub(scale));
                self.scale = self.scale.max(scale);
                Family::Decimal
            }
            VariantKind::Float => Family::Float,
            VariantKind::Double => Family::Double,
            VariantKind::String => Family::String,
            VariantKind::Binary => Family::Binary,
            VariantKind::Date => Family::Date,
            VariantKind::Timestamp => Family::Timestamp,
            VariantKind::TimestampNtz => Family::TimestampNtz,
            _ => Family::Mixed,
        };
        self.count = self.count.saturating_add(1);
        self.family = Some(match (self.family, family) {
            (None, f) => f,
            (Some(Family::Int(a)), Family::Int(b)) => Family::Int(a.max(b)),
            (Some(a), b) if a == b => a,
            _ => Family::Mixed,
        });
        if depth >= MAX_DEPTH {
            return Ok(());
        }
        match v.kind() {
            VariantKind::Object => {
                for i in 0..v.len()? {
                    let name = v.field_key_at(i)?;
                    let key: Vec<u16> = name.encode_utf16().collect();
                    if self.fields.len() >= MAX_TRACKED_FIELDS && !self.fields.contains_key(&key) {
                        continue;
                    }
                    let (_, child) = self
                        .fields
                        .entry(key)
                        .or_insert_with(|| (name.to_owned(), Node::default()));
                    child.see(&v.field_at(i)?, depth.saturating_add(1))?;
                }
            }
            VariantKind::Array => {
                let element = self.element.get_or_insert_default();
                for i in 0..v.len()? {
                    element.see(&v.get_index(i)?, depth.saturating_add(1))?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// The shredded form of this path, `None` when it stays in `value`.
    /// `rows` is the number of sampled values, inside an array too: Iceberg's
    /// `pruneInfrequentFields` hands its row count down unchanged while elements
    /// count one each, so a field rare among many elements is kept.
    fn typed(&self, rows: u64) -> Option<ShreddedType> {
        Some(match self.family? {
            Family::Object => return self.object(rows),
            Family::Array => ShreddedType::Array(Box::new(self.element.as_ref()?.typed(rows)?)),
            Family::Boolean => ShreddedType::Boolean,
            Family::Int(8) => ShreddedType::Byte,
            Family::Int(16) => ShreddedType::Short,
            Family::Int(32) => ShreddedType::Int,
            Family::Int(_) => ShreddedType::Long,
            Family::Decimal => ShreddedType::Decimal {
                precision: self.integer_digits.saturating_add(self.scale).min(38),
                scale: self.scale.min(38u8.saturating_sub(self.integer_digits)),
            },
            Family::Float => ShreddedType::Float,
            Family::Double => ShreddedType::Double,
            Family::String => ShreddedType::String,
            Family::Binary => ShreddedType::Binary,
            Family::Date => ShreddedType::Date,
            Family::Timestamp => ShreddedType::Timestamp,
            Family::TimestampNtz => ShreddedType::TimestampNtz,
            Family::Mixed => return None,
        })
    }

    fn object(&self, rows: u64) -> Option<ShreddedType> {
        // Counts are of a sample, far below f64's integer range.
        #[expect(clippy::cast_precision_loss, reason = "a sample's counts")]
        let frequent = |n: &Node| n.count as f64 / rows as f64 >= MIN_FIELD_FREQUENCY;
        let mut kept: Vec<_> = self.fields.values().filter(|(_, n)| frequent(n)).collect();
        if kept.len() > MAX_SHREDDED_FIELDS {
            // The most frequent, ties by name; then back to name order.
            kept.sort_by(|a, b| match b.1.count.cmp(&a.1.count) {
                Ordering::Equal => a.0.encode_utf16().cmp(b.0.encode_utf16()),
                other => other,
            });
            kept.truncate(MAX_SHREDDED_FIELDS);
            kept.sort_by(|a, b| a.0.encode_utf16().cmp(b.0.encode_utf16()));
        }
        let fields: Vec<_> = kept
            .into_iter()
            .filter_map(|(name, n)| Some((name.clone(), n.typed(rows)?)))
            .collect();
        (!fields.is_empty()).then_some(ShreddedType::Object(fields))
    }
}

/// The shredding schema of one variant column from its sampled values.
pub(super) fn infer<'a>(
    values: impl IntoIterator<Item = VariantRef<'a>>,
) -> Result<ShreddedType, KrishivError> {
    let mut root = Node::default();
    for v in values {
        root.see(&v, 0)?;
    }
    Ok(root.typed(root.count).unwrap_or(ShreddedType::Variant))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::variant::VariantColumn;

    fn inferred(json: &[&str]) -> String {
        let json: Vec<_> = json.iter().copied().map(Some).collect();
        let column = crate::variant::tests::column(&json);
        let column = VariantColumn::new(column.as_ref()).unwrap();
        let rows: Vec<_> = (0..column.len())
            .filter_map(|i| column.get(i).unwrap())
            .collect();
        infer(rows).unwrap().to_string()
    }

    #[test]
    fn one_family_is_typed_and_widens() {
        assert_eq!(inferred(&["1", "1000", "null"]), "smallint");
        assert_eq!(inferred(&["true", "false"]), "boolean");
        // Two digits before the point and three after.
        assert_eq!(inferred(&["12.5", "0.001"]), "decimal(5,3)");
        assert_eq!(inferred(&[r#""a""#]), "string");
        assert_eq!(inferred(&["1e0"]), "double");
        // Integers and decimals are two families, as are a number and text.
        assert_eq!(inferred(&["1", "1.5"]), "variant");
        assert_eq!(inferred(&["1", r#""a""#]), "variant");
        assert_eq!(inferred(&["null"]), "variant");
        assert_eq!(inferred(&["[]"]), "variant");
        assert_eq!(inferred(&["{}"]), "variant");
    }

    #[test]
    fn mixed_fields_stay_behind_and_rare_ones_are_dropped() {
        let mut rows = vec![r#"{"b": 1, "a": "x", "m": 1}"#; 10];
        rows.push(r#"{"b": 2, "m": "one", "rare": true}"#);
        assert_eq!(inferred(&rows), "{a: string, b: tinyint}");
        // One row in ten keeps the field.
        let mut rows = vec![r#"{"b": 1}"#; 9];
        rows.push(r#"{"c": 2}"#);
        assert_eq!(inferred(&rows), "{b: tinyint, c: tinyint}");
        assert_eq!(inferred(&[r#"{"m": 1}"#, r#"{"m": "a"}"#]), "variant");
    }

    #[test]
    fn arrays_count_fields_per_element() {
        assert_eq!(inferred(&["[1, 2]", "[300]"]), "[smallint]");
        assert_eq!(inferred(&[r#"[{"a": 1}, {"a": 2}]"#]), "[{a: tinyint}]");
        assert_eq!(inferred(&[r#"[1, "a"]"#]), "variant");
    }

    #[test]
    fn a_field_in_an_array_is_weighed_against_rows_not_elements() {
        // One element in a hundred holds `rare`, in one row of one: kept.
        let mut elements = vec![r#"{"a": 1}"#; 99];
        elements.push(r#"{"a": 1, "rare": true}"#);
        let long = format!("[{}]", elements.join(","));
        assert_eq!(inferred(&[&long]), "[{a: tinyint, rare: boolean}]");
        // One element in twenty rows of one element each: dropped.
        let mut rows = vec![r#"[{"a": 1}]"#; 19];
        rows.push(r#"[{"a": 1, "rare": true}]"#);
        assert_eq!(inferred(&rows), "[{a: tinyint}]");
    }

    #[test]
    fn at_most_three_hundred_fields_the_most_frequent_first() {
        let many: Vec<String> = (0..301).map(|i| format!("\"f{i:03}\": 1")).collect();
        let all = format!("{{{}}}", many.join(","));
        let last = r#"{"f300": 1}"#;
        let out = inferred(&[&all, last]);
        assert_eq!(out.matches("tinyint").count(), 300);
        assert!(out.contains("f300:") && !out.contains("f299:"), "{out}");
    }
}
