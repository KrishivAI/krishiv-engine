// SPDX-License-Identifier: Apache-2.0
//! Krishiv's own view of an Iceberg table's schema and partition specs: the
//! primitive types (as the table format defines them, not as Spark shows them),
//! the primitive columns pruning can see, and the partition fields with their
//! transforms. Built from iceberg-rust's types in `iceberg_v0`; nothing here
//! names `iceberg`.

use std::collections::BTreeMap;

use krishiv_io::ColumnPath;

/// An Iceberg primitive type (table spec "Primitive Types").
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum IcebergType {
    /// `boolean`.
    Boolean,
    /// `int` (32-bit).
    Int,
    /// `long` (64-bit).
    Long,
    /// `float` (32-bit IEEE 754).
    Float,
    /// `double` (64-bit IEEE 754).
    Double,
    /// `decimal(P, S)`.
    Decimal {
        /// Precision.
        precision: u8,
        /// Scale.
        scale: u8,
    },
    /// `date` (days since the epoch).
    Date,
    /// `time` (microseconds since midnight; Spark refuses it).
    Time,
    /// `timestamp` (microseconds, no zone; Spark's `TIMESTAMP_NTZ`).
    Timestamp,
    /// `timestamptz` (microseconds, UTC; Spark's `TIMESTAMP`).
    Timestamptz,
    /// `timestamp_ns` (Spark refuses it).
    TimestampNs,
    /// `timestamptz_ns` (Spark refuses it).
    TimestamptzNs,
    /// `string` (UTF-8).
    String,
    /// `uuid` (Spark shows it as a string).
    Uuid,
    /// `fixed(L)`.
    Fixed(u64),
    /// `binary`.
    Binary,
    /// `unknown`: every value is null (Spark's `VOID`).
    Unknown,
    /// `geometry(C)`, values as WKB: never compared, so it has no bounds in SQL order.
    Geometry,
    /// `geography(C, A)`, values as WKB: never compared.
    Geography,
}

/// A field of a table's schema with its id, nested fields included ([`crate::IcebergMetadata::fields`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IcebergField {
    /// The field id.
    pub id: i32,
    /// The name (`element`, `key` or `value` in a list or a map).
    pub name: String,
    /// Whether the field takes no NULL.
    pub required: bool,
    /// The type.
    pub ty: IcebergFieldType,
}

/// The type of an [`IcebergField`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IcebergFieldType {
    /// A primitive type.
    Primitive(IcebergType),
    /// A struct's fields.
    Struct(Vec<IcebergField>),
    /// A list's element.
    List(Box<IcebergField>),
    /// A map.
    Map {
        /// The key.
        key: Box<IcebergField>,
        /// The value.
        value: Box<IcebergField>,
    },
    /// A variant.
    Variant,
}

impl IcebergType {
    /// Whether values of the type are IEEE floats (bounds exclude NaN).
    #[must_use]
    pub fn is_float(&self) -> bool {
        matches!(self, Self::Float | Self::Double)
    }

    /// The type the spec names `name` (`"long"`, `"decimal(10,2)"`, `"fixed[16]"`); `None` for a
    /// name this reader does not know.
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "boolean" => Self::Boolean,
            "int" => Self::Int,
            "long" => Self::Long,
            "float" => Self::Float,
            "double" => Self::Double,
            "date" => Self::Date,
            "time" => Self::Time,
            "timestamp" => Self::Timestamp,
            "timestamptz" => Self::Timestamptz,
            "timestamp_ns" => Self::TimestampNs,
            "timestamptz_ns" => Self::TimestamptzNs,
            "string" => Self::String,
            "uuid" => Self::Uuid,
            "binary" => Self::Binary,
            _ => {
                if let Some(len) = name.strip_prefix("fixed[") {
                    return Some(Self::Fixed(len.strip_suffix(']')?.trim().parse().ok()?));
                }
                // Java writes a space after the comma.
                let args = name.strip_prefix("decimal(")?.strip_suffix(')')?;
                let (precision, scale) = args.split_once(',')?;
                Self::Decimal {
                    precision: precision.trim().parse().ok()?,
                    scale: scale.trim().parse().ok()?,
                }
            }
        })
    }

    /// Whether a value of the type may be a partition's source or take bounds in SQL order.
    #[must_use]
    pub(crate) fn is_ordered(&self) -> bool {
        !matches!(self, Self::Unknown | Self::Geometry | Self::Geography)
    }
}

/// A primitive column of the schema reachable through structs only (columns
/// inside lists and maps have element-level metrics, not row-level ones, and
/// are left out).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaField {
    /// The Iceberg field id.
    pub id: i32,
    /// The column's path, in the schema's names.
    pub path: ColumnPath,
    /// The field's type in this schema.
    pub ty: IcebergType,
}

/// A partition transform (table spec "Partition Transforms").
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Transform {
    /// The source value.
    Identity,
    /// `bucket[N]`: Murmur3 (x86, 32-bit, seed 0) of the value, modulo `N`.
    Bucket(u32),
    /// `truncate[W]`.
    Truncate(u32),
    /// Years since 1970.
    Year,
    /// Months since 1970-01.
    Month,
    /// Days since the epoch (a `date`).
    Day,
    /// Hours since the epoch.
    Hour,
    /// Always null.
    Void,
    /// A transform this reader does not know: never used for pruning.
    Unknown,
}

/// A partition field of a spec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionFieldInfo {
    /// The partition field id.
    pub field_id: i32,
    /// The source column's field id.
    pub source_id: i32,
    /// The partition field's name.
    pub name: String,
    /// The transform.
    pub transform: Transform,
    /// The source column's type, when a schema of the table still has it.
    pub source_type: Option<IcebergType>,
    /// The type of the partition value (`None`: unknown, never pruned on).
    pub result_type: Option<IcebergType>,
}

impl PartitionFieldInfo {
    /// The field with its result type derived from `transform` and `source_type`
    /// (table spec: `bucket`, `year`, `month` and `hour` give `int`, `day` a
    /// `date`, the others the source type).
    #[must_use]
    pub fn new(
        field_id: i32,
        source_id: i32,
        name: String,
        transform: Transform,
        source_type: Option<IcebergType>,
    ) -> Self {
        let result_type = match transform {
            Transform::Bucket(_) | Transform::Year | Transform::Month | Transform::Hour => {
                Some(IcebergType::Int)
            }
            Transform::Day => Some(IcebergType::Date),
            Transform::Identity | Transform::Truncate(_) | Transform::Void => source_type.clone(),
            Transform::Unknown => None,
        };
        Self {
            field_id,
            source_id,
            name,
            transform,
            source_type,
            result_type,
        }
    }
}

/// A partition spec: its id and fields in order (the order of a data file's
/// partition tuple).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PartitionSpecInfo {
    /// The spec id.
    pub spec_id: i32,
    /// The fields, in the spec's order.
    pub fields: Vec<PartitionFieldInfo>,
}

impl PartitionSpecInfo {
    /// Whether the spec has no field (or only `void` fields): its files are
    /// unpartitioned.
    #[must_use]
    pub fn is_unpartitioned(&self) -> bool {
        self.fields
            .iter()
            .all(|f| matches!(f.transform, Transform::Void))
    }
}

/// The partition specs of a table, by id.
pub type PartitionSpecs = BTreeMap<i32, PartitionSpecInfo>;

#[cfg(test)]
mod tests {
    use super::IcebergType as T;

    #[test]
    fn a_type_is_read_from_the_specs_name() {
        let decimal = T::Decimal {
            precision: 10,
            scale: 2,
        };
        for (name, ty) in [
            ("long", Some(T::Long)),
            ("timestamptz", Some(T::Timestamptz)),
            ("fixed[16]", Some(T::Fixed(16))),
            ("decimal(10,2)", Some(decimal.clone())),
            ("decimal(10, 2)", Some(decimal)),
            ("decimal(10)", None),
            ("decimal(10,-2)", None),
            ("fixed[16", None),
            ("bigint", None),
            ("", None),
        ] {
            assert_eq!(T::from_name(name), ty, "{name}");
        }
    }
}
