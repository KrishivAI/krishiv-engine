// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./schema.rs), Apache-2.0; see NOTICE.

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! ORC type tree from the file footer, checked for shape, and its mapping to Arrow types.

use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::sync::Arc;

use crate::orc::error::{OptionExt, ensure};

use crate::orc::error::{NoTypesSnafu, Result, UnexpectedSnafu};
use crate::orc::projection::ProjectionMask;
use crate::orc::proto;

use arrow_schema::DataType as ArrowDataType;

use arrow_schema::Field;

use arrow_schema::Schema;

use arrow_schema::TimeUnit;

use arrow_schema::UnionMode;

/// Configuration for timestamp precision when converting ORC timestamps to Arrow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum TimestampPrecision {
    /// Convert timestamps to microseconds (lower precision).
    Microsecond,
    /// Convert timestamps to nanoseconds (default, higher precision).
    #[default]
    Nanosecond,
}

/// Builder for configuring Arrow schema conversion options.
#[derive(Debug, Clone)]
pub(crate) struct ArrowSchemaOptions {
    timestamp_precision: TimestampPrecision,
    /// Krishiv: Spark's `spark.sql.catalyst.type` attribute by column index, put on each
    /// field's metadata under [`CATALYST_TYPE`].
    catalyst: Arc<HashMap<usize, String>>,
    /// Krishiv: whether fields carry what an Iceberg table's file says of its columns.
    iceberg: bool,
    /// Krishiv: [`RootDataType::iceberg`] of the file, when `iceberg` is set.
    iceberg_columns: Arc<HashMap<usize, IcebergColumn>>,
}

/// Krishiv: the attributes Iceberg writes on a column's ORC type (table spec, appendix A).
#[derive(Debug, Clone, Default)]
struct IcebergColumn {
    /// `iceberg.id`, the column's field id.
    id: Option<String>,
    /// Whether `iceberg.binary-type` is `UUID`.
    uuid: bool,
}

/// The ORC attribute of a column's Iceberg field id.
pub(crate) const ICEBERG_ID: &str = "iceberg.id";

/// The ORC attribute (and Arrow field metadata key until the Spark schema is made) naming the
/// Iceberg type a BINARY holds.
pub(crate) const ICEBERG_BINARY_TYPE: &str = "iceberg.binary-type";

/// The ORC type attribute (and Arrow field metadata key) Spark writes the Catalyst type in:
/// `OrcUtils.CATALYST_TYPE_ATTRIBUTE_NAME`.
pub(crate) const CATALYST_TYPE: &str = "spark.sql.catalyst.type";

impl Default for ArrowSchemaOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl ArrowSchemaOptions {
    /// Create a new options builder with default values.
    /// - Timestamp precision is [`TimestampPrecision::Nanosecond`]
    pub(crate) fn new() -> Self {
        Self {
            timestamp_precision: TimestampPrecision::default(),
            catalyst: Arc::default(),
            iceberg: false,
            iceberg_columns: Arc::default(),
        }
    }

    /// Krishiv: put each column's Iceberg field id on its field under
    /// [`FIELD_ID_KEY`](crate::FIELD_ID_KEY), and mark its uuids with [`ICEBERG_BINARY_TYPE`].
    pub(crate) fn with_iceberg(mut self, iceberg: bool) -> Self {
        self.iceberg = iceberg;
        self
    }

    /// Set the timestamp precision for converting ORC timestamps to Arrow.
    ///
    /// ORC timestamps have nanosecond precision, but you may want to convert
    /// them to microseconds for compatibility with systems that don't support
    /// nanosecond precision.
    ///
    /// Default: [`TimestampPrecision::Nanosecond`]
    pub(crate) fn with_timestamp_precision(mut self, precision: TimestampPrecision) -> Self {
        self.timestamp_precision = precision;
        self
    }

    /// Get the timestamp precision
    fn timestamp_precision(&self) -> TimestampPrecision {
        self.timestamp_precision
    }

    /// The Arrow field of the ORC column `col`, with its Catalyst type attribute (and Iceberg's
    /// attributes, for a file of an Iceberg table) as metadata.
    fn field(&self, name: impl Into<String>, col: &DataType, nullable: bool) -> Field {
        let field = Field::new(name, col.to_arrow_data_type_with_options(self), nullable);
        let mut metadata = HashMap::new();
        if let Some(t) = self.catalyst.get(&col.column_index()) {
            metadata.insert(CATALYST_TYPE.to_owned(), t.clone());
        }
        if let Some(c) = self.iceberg_columns.get(&col.column_index()) {
            if let Some(id) = &c.id {
                metadata.insert(crate::FIELD_ID_KEY.to_owned(), id.clone());
            }
            if c.uuid {
                metadata.insert(ICEBERG_BINARY_TYPE.to_owned(), "UUID".to_owned());
            }
        }
        field.with_metadata(metadata)
    }
}

/// Represents the root data type of the ORC file. Contains multiple named child types
/// which map to the columns available. Allows projecting only specific columns from
/// the base schema.
///
/// This is essentially a Struct type, but with special handling such as for projection
/// and transforming into an Arrow schema.
///
/// Note that the ORC spec states the root type does not necessarily have to be a Struct.
/// Currently we only support having a Struct as the root data type.
///
/// See: <https://orc.apache.org/docs/types.html>
#[derive(Debug, Clone)]
pub(crate) struct RootDataType {
    children: Vec<NamedColumn>,
    all_children: HashSet<usize>,
    /// Krishiv: the `spark.sql.catalyst.type` attribute of each column that has one.
    catalyst: Arc<HashMap<usize, String>>,
    /// Krishiv: Iceberg's attributes of each column that has any.
    iceberg: Arc<HashMap<usize, IcebergColumn>>,
}

impl RootDataType {
    /// Root column index is always 0.
    pub(crate) fn column_index(&self) -> usize {
        0
    }

    /// Base columns of the file.
    pub(crate) fn children(&self) -> &[NamedColumn] {
        &self.children
    }

    /// If specified column index is one of the projected columns in this root data type,
    /// considering transitive children of compound types.
    pub(crate) fn contains_column_index(&self, index: usize) -> bool {
        self.all_children.contains(&index)
    }

    /// Convert into an Arrow schema.
    pub(crate) fn create_arrow_schema(&self, user_metadata: &HashMap<String, String>) -> Schema {
        self.create_arrow_schema_with_options(user_metadata, &ArrowSchemaOptions::new())
    }

    /// Convert into an Arrow schema with custom options.
    pub(crate) fn create_arrow_schema_with_options(
        &self,
        user_metadata: &HashMap<String, String>,
        options: &ArrowSchemaOptions,
    ) -> Schema {
        let options = ArrowSchemaOptions {
            catalyst: Arc::clone(&self.catalyst),
            iceberg_columns: if options.iceberg {
                Arc::clone(&self.iceberg)
            } else {
                Arc::default()
            },
            ..options.clone()
        };
        let fields = self
            .children
            .iter()
            .map(|col| options.field(col.name(), col.data_type(), true))
            .collect::<Vec<_>>();
        Schema::new_with_metadata(fields, user_metadata.clone())
    }

    /// Create new root data type based on mask of columns to project.
    pub(crate) fn project(&self, mask: &ProjectionMask) -> Self {
        // TODO: fix logic here to account for nested projection
        let children = self
            .children
            .iter()
            .filter(|col| mask.is_index_projected(col.data_type().column_index()))
            .map(std::borrow::ToOwned::to_owned)
            .collect::<Vec<_>>();
        let all_children = get_all_children_indices_set(&children);
        Self {
            children,
            all_children,
            catalyst: Arc::clone(&self.catalyst),
            iceberg: Arc::clone(&self.iceberg),
        }
    }

    /// Construct from protobuf types.
    pub(crate) fn from_proto(types: &[proto::Type]) -> Result<Self> {
        ensure!(!types.is_empty(), NoTypesSnafu {});
        // Krishiv: a non-struct root (older Hive files) is an error here, not a panic.
        ensure!(
            types[0].kind() == proto::r#type::Kind::Struct,
            UnexpectedSnafu {
                msg: format!("the root type is {:?}, not a struct", types[0].kind())
            }
        );
        let mut walk = TypeWalk::new(types);
        let children = parse_struct_children_from_proto(&mut walk, 0, 0)?;
        let all_children = get_all_children_indices_set(&children);
        let attribute = |t: &proto::Type, key: &str| {
            t.attributes
                .iter()
                .find(|a| a.key.as_deref() == Some(key))
                .and_then(|a| a.value.clone())
        };
        let catalyst = types
            .iter()
            .enumerate()
            .filter_map(|(i, t)| attribute(t, CATALYST_TYPE).map(|v| (i, v)))
            .collect();
        let iceberg = types
            .iter()
            .enumerate()
            .map(|(i, t)| {
                let uuid = t.kind() == proto::r#type::Kind::Binary
                    && attribute(t, ICEBERG_BINARY_TYPE).as_deref() == Some("UUID");
                let id = attribute(t, ICEBERG_ID);
                (i, IcebergColumn { id, uuid })
            })
            .filter(|(_, c)| c.uuid || c.id.is_some())
            .collect();
        Ok(Self {
            children,
            all_children,
            catalyst: Arc::new(catalyst),
            iceberg: Arc::new(iceberg),
        })
    }
}

impl Display for RootDataType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ROOT")?;
        for child in &self.children {
            write!(f, "\n  {child}")?;
        }
        Ok(())
    }
}

fn get_all_children_indices_set(columns: &[NamedColumn]) -> HashSet<usize> {
    let mut set = HashSet::new();
    set.insert(0);
    set.extend(columns.iter().flat_map(|c| c.data_type().all_indices()));
    set
}

#[derive(Debug, Clone)]
pub(crate) struct NamedColumn {
    name: String,
    data_type: DataType,
}

impl NamedColumn {
    pub(crate) fn name(&self) -> &str {
        self.name.as_str()
    }

    pub(crate) fn data_type(&self) -> &DataType {
        &self.data_type
    }
}

impl Display for NamedColumn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.name(), self.data_type())
    }
}

/// ORC Java's `TypeDescription.DEFAULT_PRECISION`, used when the footer gives none.
const DEFAULT_DECIMAL_PRECISION: u32 = 38;
/// ORC Java's `TypeDescription.DEFAULT_SCALE`, used when the footer gives none.
const DEFAULT_DECIMAL_SCALE: u32 = 10;

/// Krishiv: the most levels of nested types read (as `protobuf::MAX_NESTING`); deeper is an
/// error, never a stack overflow here or in the decoders that recurse over the schema.
const MAX_TYPE_DEPTH: usize = 100;

/// Krishiv: the footer's type list as it is walked from the root. The list is file input, so a
/// child must come after its parent and be the child of one type only: a cycle, or a type shared
/// by several parents (a tree exponentially larger than the list), is an error.
struct TypeWalk<'a> {
    types: &'a [proto::Type],
    claimed: Vec<bool>,
}

impl<'a> TypeWalk<'a> {
    fn new(types: &'a [proto::Type]) -> Self {
        Self {
            types,
            claimed: vec![false; types.len()],
        }
    }

    /// The index of `parent`'s child `sub`, claimed for that parent.
    fn child(&mut self, parent: usize, sub: u32) -> Result<usize> {
        let index = sub as usize;
        ensure!(
            index > parent && index < self.types.len() && !self.claimed[index],
            UnexpectedSnafu {
                msg: format!("type {parent} has an invalid child type index {index}")
            }
        );
        self.claimed[index] = true;
        Ok(index)
    }
}

/// Helper function since this is duplicated for [`RootDataType`] and [`DataType::Struct`]
/// parsing from proto.
fn parse_struct_children_from_proto(
    walk: &mut TypeWalk<'_>,
    column_index: usize,
    depth: usize,
) -> Result<Vec<NamedColumn>> {
    let types = walk.types;
    let ty = types.get(column_index).context(UnexpectedSnafu {
        msg: format!("Column index out of bounds: {column_index}"),
    })?;
    ensure!(
        ty.subtypes.len() == ty.field_names.len(),
        UnexpectedSnafu {
            msg: format!(
                "Struct type for column index {column_index} must have matching lengths for subtypes and field names lists"
            )
        }
    );
    let children = ty
        .subtypes
        .iter()
        .zip(ty.field_names.iter())
        .map(|(&index, name)| {
            let index = walk.child(column_index, index)?;
            let name = name.to_owned();
            let data_type = DataType::from_proto(walk, index, depth + 1)?;
            Ok(NamedColumn { name, data_type })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(children)
}

/// Represents the exact data types supported by ORC.
///
/// Each variant holds the column index in order to associate the type
/// with the specific column data present in the stripes.
#[derive(Debug, Clone)]
pub(crate) enum DataType {
    /// 1 bit packed data.
    Boolean { column_index: usize },
    /// 8 bit integer, also called TinyInt.
    Byte { column_index: usize },
    /// 16 bit integer, also called SmallInt.
    Short { column_index: usize },
    /// 32 bit integer.
    Int { column_index: usize },
    /// 64 bit integer, also called BigInt.
    Long { column_index: usize },
    /// 32 bit floating-point number.
    Float { column_index: usize },
    /// 64 bit floating-point number.
    Double { column_index: usize },
    /// UTF-8 encoded strings.
    String { column_index: usize },
    /// UTF-8 encoded strings, with an upper length limit on values.
    Varchar {
        column_index: usize,
        max_length: u32,
    },
    /// UTF-8 encoded strings, with an upper length limit on values.
    Char {
        column_index: usize,
        max_length: u32,
    },
    /// Arbitrary byte array values.
    Binary { column_index: usize },
    /// Decimal numbers with a fixed precision and scale.
    Decimal {
        column_index: usize,
        /// 1..=38 (Krishiv: checked when the footer is read).
        precision: u8,
        /// 0..=precision.
        scale: i8,
    },
    /// Represents specific date and time, down to the nanosecond, as offset
    /// since 1st January 2015, with no timezone.
    ///
    /// The date and time represented by values of this column does not change
    /// based on the reader's timezone.
    Timestamp { column_index: usize },
    /// Represents specific date and time, down to the nanosecond, as offset
    /// since 1st January 2015, with timezone.
    ///
    /// The date and time represented by values of this column changes based
    /// on the reader's timezone (is a fixed instant in time).
    TimestampWithLocalTimezone { column_index: usize },
    /// Represents specific date (without time) as days since the UNIX epoch
    /// (1st January 1970 UTC).
    Date { column_index: usize },
    /// Compound type with named child subtypes, representing a structured
    /// collection of children types.
    Struct {
        column_index: usize,
        children: Vec<NamedColumn>,
    },
    /// Compound type where each value in the column is a list of values
    /// of another type, specified by the child type.
    List {
        column_index: usize,
        child: Box<DataType>,
    },
    /// Compound type with two children subtypes, key and value, representing
    /// key-value pairs for column values.
    Map {
        column_index: usize,
        key: Box<DataType>,
        value: Box<DataType>,
    },
    /// Compound type which can represent multiple types of data within
    /// the same column.
    ///
    /// It's variants represent which types it can be (where each value in
    /// the column can only be one of these types).
    Union {
        column_index: usize,
        variants: Vec<DataType>,
    },
}

impl DataType {
    /// Retrieve the column index of this data type, used for getting the specific column
    /// streams/statistics in the file.
    pub(crate) fn column_index(&self) -> usize {
        match self {
            DataType::Boolean { column_index }
            | DataType::Byte { column_index }
            | DataType::Short { column_index }
            | DataType::Int { column_index }
            | DataType::Long { column_index }
            | DataType::Float { column_index }
            | DataType::Double { column_index }
            | DataType::String { column_index }
            | DataType::Varchar { column_index, .. }
            | DataType::Char { column_index, .. }
            | DataType::Binary { column_index }
            | DataType::Decimal { column_index, .. }
            | DataType::Timestamp { column_index }
            | DataType::TimestampWithLocalTimezone { column_index }
            | DataType::Date { column_index }
            | DataType::Struct { column_index, .. }
            | DataType::List { column_index, .. }
            | DataType::Map { column_index, .. }
            | DataType::Union { column_index, .. } => *column_index,
        }
    }

    /// All children column indices.
    pub(crate) fn children_indices(&self) -> Vec<usize> {
        match self {
            DataType::Boolean { .. }
            | DataType::Byte { .. }
            | DataType::Short { .. }
            | DataType::Int { .. }
            | DataType::Long { .. }
            | DataType::Float { .. }
            | DataType::Double { .. }
            | DataType::String { .. }
            | DataType::Varchar { .. }
            | DataType::Char { .. }
            | DataType::Binary { .. }
            | DataType::Decimal { .. }
            | DataType::Timestamp { .. }
            | DataType::TimestampWithLocalTimezone { .. }
            | DataType::Date { .. } => vec![],
            DataType::Struct { children, .. } => children
                .iter()
                .flat_map(|col| col.data_type().all_indices())
                .collect(),
            DataType::List { child, .. } => child.all_indices(),
            DataType::Map { key, value, .. } => {
                let mut indices = key.all_indices();
                indices.extend(value.all_indices());
                indices
            }
            DataType::Union { variants, .. } => {
                variants.iter().flat_map(DataType::all_indices).collect()
            }
        }
    }

    /// Includes self index and all children column indices.
    pub(crate) fn all_indices(&self) -> Vec<usize> {
        let mut indices = vec![self.column_index()];
        indices.extend(self.children_indices());
        indices
    }

    fn from_proto(walk: &mut TypeWalk<'_>, column_index: usize, depth: usize) -> Result<Self> {
        use proto::r#type::Kind;

        ensure!(
            depth <= MAX_TYPE_DEPTH,
            UnexpectedSnafu {
                msg: format!("types nest deeper than {MAX_TYPE_DEPTH} levels")
            }
        );
        let types = walk.types;
        let ty = types.get(column_index).context(UnexpectedSnafu {
            msg: format!("Column index out of bounds: {column_index}"),
        })?;
        let dt = match ty.kind() {
            Kind::Boolean => Self::Boolean { column_index },
            Kind::Byte => Self::Byte { column_index },
            Kind::Short => Self::Short { column_index },
            Kind::Int => Self::Int { column_index },
            Kind::Long => Self::Long { column_index },
            Kind::Float => Self::Float { column_index },
            Kind::Double => Self::Double { column_index },
            Kind::String => Self::String { column_index },
            Kind::Binary => Self::Binary { column_index },
            Kind::Timestamp => Self::Timestamp { column_index },
            Kind::List => {
                ensure!(
                    ty.subtypes.len() == 1,
                    UnexpectedSnafu {
                        msg: format!(
                            "List type for column index {} must have 1 sub type, found {}",
                            column_index,
                            ty.subtypes.len()
                        )
                    }
                );
                let child = walk.child(column_index, ty.subtypes[0])?;
                let child = Box::new(Self::from_proto(walk, child, depth + 1)?);
                Self::List {
                    column_index,
                    child,
                }
            }
            Kind::Map => {
                ensure!(
                    ty.subtypes.len() == 2,
                    UnexpectedSnafu {
                        msg: format!(
                            "Map type for column index {} must have 2 sub types, found {}",
                            column_index,
                            ty.subtypes.len()
                        )
                    }
                );
                let key = walk.child(column_index, ty.subtypes[0])?;
                let key = Box::new(Self::from_proto(walk, key, depth + 1)?);
                let value = walk.child(column_index, ty.subtypes[1])?;
                let value = Box::new(Self::from_proto(walk, value, depth + 1)?);
                Self::Map {
                    column_index,
                    key,
                    value,
                }
            }
            Kind::Struct => {
                let children = parse_struct_children_from_proto(walk, column_index, depth)?;
                Self::Struct {
                    column_index,
                    children,
                }
            }
            Kind::Union => {
                // Krishiv: a union without variants has no child to carry its nulls (review of
                // b59ea8cc3, P2: it panicked at the first batch).
                ensure!(
                    !ty.subtypes.is_empty(),
                    UnexpectedSnafu {
                        msg: format!("Union type for column index {column_index} has no variants")
                    }
                );
                // TODO: bump this limit up to 256
                ensure!(
                    ty.subtypes.len() <= 127,
                    UnexpectedSnafu {
                        msg: format!(
                            "Union type for column index {} cannot exceed 127 variants, found {}",
                            column_index,
                            ty.subtypes.len()
                        )
                    }
                );
                let variants = ty
                    .subtypes
                    .iter()
                    .map(|&index| {
                        let index = walk.child(column_index, index)?;
                        Self::from_proto(walk, index, depth + 1)
                    })
                    .collect::<Result<Vec<_>>>()?;
                Self::Union {
                    column_index,
                    variants,
                }
            }
            Kind::Decimal => {
                // Krishiv: ORC Java's `TypeDescription` defaults when the footer has none, and a
                // precision/scale Arrow cannot hold is an error rather than a wrapped cast.
                let precision = ty.precision.unwrap_or(DEFAULT_DECIMAL_PRECISION);
                let scale = ty.scale.unwrap_or(DEFAULT_DECIMAL_SCALE);
                let valid = (1..=38).contains(&precision) && scale <= precision;
                ensure!(
                    valid,
                    UnexpectedSnafu {
                        msg: format!(
                            "decimal column {column_index} has precision {precision} and scale {scale}"
                        )
                    }
                );
                Self::Decimal {
                    column_index,
                    precision: u8::try_from(precision).unwrap_or(38),
                    scale: i8::try_from(scale).unwrap_or(0),
                }
            }
            Kind::Date => Self::Date { column_index },
            Kind::Varchar => Self::Varchar {
                column_index,
                max_length: ty.maximum_length(),
            },
            Kind::Char => Self::Char {
                column_index,
                max_length: ty.maximum_length(),
            },
            Kind::TimestampInstant => Self::TimestampWithLocalTimezone { column_index },
        };
        Ok(dt)
    }

    /// Convert this ORC data type to an Arrow data type with default options.
    pub(crate) fn to_arrow_data_type(&self) -> ArrowDataType {
        self.to_arrow_data_type_with_options(&ArrowSchemaOptions::new())
    }

    /// Convert this ORC data type to an Arrow data type with custom options.
    pub(crate) fn to_arrow_data_type_with_options(
        &self,
        options: &ArrowSchemaOptions,
    ) -> ArrowDataType {
        let timestamp_precision = options.timestamp_precision();
        let time_unit = match timestamp_precision {
            TimestampPrecision::Microsecond => TimeUnit::Microsecond,
            TimestampPrecision::Nanosecond => TimeUnit::Nanosecond,
        };

        match self {
            DataType::Boolean { .. } => ArrowDataType::Boolean,
            DataType::Byte { .. } => ArrowDataType::Int8,
            DataType::Short { .. } => ArrowDataType::Int16,
            DataType::Int { .. } => ArrowDataType::Int32,
            DataType::Long { .. } => ArrowDataType::Int64,
            DataType::Float { .. } => ArrowDataType::Float32,
            DataType::Double { .. } => ArrowDataType::Float64,
            DataType::String { .. } | DataType::Varchar { .. } | DataType::Char { .. } => {
                ArrowDataType::Utf8
            }
            DataType::Binary { .. } => ArrowDataType::Binary,
            DataType::Decimal {
                precision, scale, ..
            } => ArrowDataType::Decimal128(*precision, *scale),
            DataType::Timestamp { .. } => ArrowDataType::Timestamp(time_unit, None),
            DataType::TimestampWithLocalTimezone { .. } => {
                ArrowDataType::Timestamp(time_unit, Some("UTC".into()))
            }
            DataType::Date { .. } => ArrowDataType::Date32,
            DataType::Struct { children, .. } => {
                let children = children
                    .iter()
                    .map(|col| options.field(col.name(), col.data_type(), true))
                    .collect();
                ArrowDataType::Struct(children)
            }
            DataType::List { child, .. } => {
                ArrowDataType::List(Arc::new(options.field("item", child, true)))
            }
            DataType::Map { key, value, .. } => {
                // TODO: this needs to be kept in sync with MapArrayDecoder
                //       move to common location?
                // TODO: should it be "keys" and "values" (like arrow-rs)
                //       or "key" and "value" like PyArrow and in Schema.fbs?
                let key = options.field("keys", key, false);
                let value = options.field("values", value, true);

                let dt = ArrowDataType::Struct(vec![key, value].into());
                let dt = Arc::new(Field::new("entries", dt, false));
                ArrowDataType::Map(dt, false)
            }
            DataType::Union { variants, .. } => {
                let fields = variants
                    .iter()
                    .enumerate()
                    .map(|(index, variant)| {
                        // Limited to 127 variants max (in from_proto)
                        // TODO: Support up to including 256
                        //       Need to do Union within Union
                        // At most 127 variants (checked when the schema was read).
                        let index = i8::try_from(index).unwrap_or(i8::MAX);
                        let arrow_dt = variant.to_arrow_data_type_with_options(options);
                        // Name shouldn't matter here (only ORC struct types give names to subtypes anyway)
                        // Using naming convention following PyArrow for easier comparison
                        let field = Arc::new(Field::new(format!("_union_{index}"), arrow_dt, true));
                        (index, field)
                    })
                    .collect();
                ArrowDataType::Union(fields, UnionMode::Sparse)
            }
        }
    }
}

impl Display for DataType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DataType::Boolean { column_index: _ } => write!(f, "BOOLEAN"),
            DataType::Byte { column_index: _ } => write!(f, "BYTE"),
            DataType::Short { column_index: _ } => write!(f, "SHORT"),
            DataType::Int { column_index: _ } => write!(f, "INTEGER"),
            DataType::Long { column_index: _ } => write!(f, "LONG"),
            DataType::Float { column_index: _ } => write!(f, "FLOAT"),
            DataType::Double { column_index: _ } => write!(f, "DOUBLE"),
            DataType::String { column_index: _ } => write!(f, "STRING"),
            DataType::Varchar {
                column_index: _,
                max_length,
            } => write!(f, "VARCHAR({max_length})"),
            DataType::Char {
                column_index: _,
                max_length,
            } => write!(f, "CHAR({max_length})"),
            DataType::Binary { column_index: _ } => write!(f, "BINARY"),
            DataType::Decimal {
                column_index: _,
                precision,
                scale,
            } => write!(f, "DECIMAL({precision}, {scale})"),
            DataType::Timestamp { column_index: _ } => write!(f, "TIMESTAMP"),
            DataType::TimestampWithLocalTimezone { column_index: _ } => {
                write!(f, "TIMESTAMP INSTANT")
            }
            DataType::Date { column_index: _ } => write!(f, "DATE"),
            DataType::Struct {
                column_index: _,
                children,
            } => {
                write!(f, "STRUCT")?;
                for child in children {
                    write!(f, "\n  {child}")?;
                }
                Ok(())
            }
            DataType::List {
                column_index: _,
                child,
            } => write!(f, "LIST\n  {child}"),
            DataType::Map {
                column_index: _,
                key,
                value,
            } => write!(f, "MAP\n  {key}\n  {value}"),
            DataType::Union {
                column_index: _,
                variants,
            } => {
                write!(f, "UNION")?;
                for variant in variants {
                    write!(f, "\n  {variant}")?;
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::r#type::Kind;

    fn ty(kind: Kind, subtypes: &[u32]) -> proto::Type {
        let mut t = proto::Type {
            subtypes: subtypes.to_vec(),
            field_names: subtypes.iter().map(|i| format!("c{i}")).collect(),
            ..Default::default()
        };
        t.set_kind(kind);
        t
    }

    fn err(types: &[proto::Type]) -> String {
        match RootDataType::from_proto(types) {
            Ok(root) => panic!("expected an error, got {root}"),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn struct_root_with_children_parses() {
        let types = [
            ty(Kind::Struct, &[1, 2]),
            ty(Kind::Int, &[]),
            ty(Kind::List, &[3]),
            ty(Kind::String, &[]),
        ];
        let root = RootDataType::from_proto(&types).unwrap();
        assert_eq!(root.children().len(), 2);
    }

    fn decimal(precision: Option<u32>, scale: Option<u32>) -> proto::Type {
        let mut t = ty(Kind::Decimal, &[]);
        t.precision = precision;
        t.scale = scale;
        t
    }

    #[test]
    fn decimal_precision_and_scale_are_checked_with_java_defaults() {
        let types = [ty(Kind::Struct, &[1]), decimal(None, None)];
        let root = RootDataType::from_proto(&types).unwrap();
        assert!(matches!(
            root.children()[0].data_type(),
            DataType::Decimal {
                precision: 38,
                scale: 10,
                ..
            }
        ));
        for (p, s) in [
            (Some(0), Some(0)),
            (Some(39), Some(0)),
            (Some(5), Some(6)),
            (Some(300), None),
        ] {
            let types = [ty(Kind::Struct, &[1]), decimal(p, s)];
            assert!(err(&types).contains("precision"), "{p:?} {s:?}");
        }
    }

    #[test]
    fn non_struct_root_is_an_error() {
        assert!(err(&[ty(Kind::Timestamp, &[])]).contains("not a struct"));
    }

    #[test]
    fn cycles_shared_children_and_bad_indices_are_errors() {
        // A struct that lists itself, a list pointing back at the root, a shared child, an
        // index past the list.
        assert!(err(&[ty(Kind::Struct, &[0])]).contains("invalid child"));
        assert!(err(&[ty(Kind::Struct, &[1]), ty(Kind::List, &[0])]).contains("invalid child"));
        assert!(err(&[ty(Kind::Struct, &[1, 1]), ty(Kind::Int, &[])]).contains("invalid child"));
        assert!(
            err(&[
                ty(Kind::Struct, &[1]),
                ty(Kind::Map, &[2, 2]),
                ty(Kind::Int, &[])
            ])
            .contains("invalid child")
        );
        assert!(err(&[ty(Kind::Struct, &[7])]).contains("invalid child"));
    }

    #[test]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "test arithmetic on small values"
    )]
    fn nesting_past_the_limit_is_an_error() {
        let n = MAX_TYPE_DEPTH as u32 + 5;
        let mut types = vec![ty(Kind::Struct, &[1])];
        types.extend((1..n).map(|i| ty(Kind::List, &[i + 1])));
        types.push(ty(Kind::Int, &[]));
        assert!(err(&types).contains("nest deeper"));
    }
}

#[cfg(test)]
mod every_kind_tests {
    use super::*;
    use proto::r#type::Kind;

    fn ty(kind: Kind, subtypes: &[u32]) -> proto::Type {
        let mut t = proto::Type {
            subtypes: subtypes.to_vec(),
            field_names: subtypes.iter().map(|i| format!("c{i}")).collect(),
            ..Default::default()
        };
        t.set_kind(kind);
        t
    }

    /// A root with one column of every kind.
    fn root() -> RootDataType {
        let mut decimal = ty(Kind::Decimal, &[]);
        (decimal.precision, decimal.scale) = (Some(10), Some(2));
        let mut varchar = ty(Kind::Varchar, &[]);
        varchar.maximum_length = Some(5);
        let mut char = ty(Kind::Char, &[]);
        char.maximum_length = Some(3);
        let mut types = vec![ty(Kind::Struct, &(1..=19).collect::<Vec<_>>())];
        types.extend([
            ty(Kind::Boolean, &[]),
            ty(Kind::Byte, &[]),
            ty(Kind::Short, &[]),
            ty(Kind::Int, &[]),
            ty(Kind::Long, &[]),
            ty(Kind::Float, &[]),
            ty(Kind::Double, &[]),
            ty(Kind::String, &[]),
            ty(Kind::Binary, &[]),
            ty(Kind::Timestamp, &[]),
            ty(Kind::TimestampInstant, &[]),
            ty(Kind::Date, &[]),
            decimal,
            varchar,
            char,
            ty(Kind::List, &[20]),
            ty(Kind::Map, &[21, 22]),
            ty(Kind::Struct, &[23]),
            ty(Kind::Union, &[24, 25]),
        ]);
        types.extend([
            ty(Kind::Int, &[]),
            ty(Kind::String, &[]),
            ty(Kind::Long, &[]),
            ty(Kind::Int, &[]),
            ty(Kind::Int, &[]),
            ty(Kind::String, &[]),
        ]);
        RootDataType::from_proto(&types).unwrap()
    }

    #[test]
    fn every_kind_has_a_name_an_arrow_type_and_its_indices() {
        let root = root();
        let shown = root.to_string();
        for name in [
            "BOOLEAN",
            "BYTE",
            "SHORT",
            "INTEGER",
            "LONG",
            "FLOAT",
            "DOUBLE",
            "STRING",
            "BINARY",
            "TIMESTAMP",
            "TIMESTAMP INSTANT",
            "DATE",
            "DECIMAL(10, 2)",
            "VARCHAR(5)",
            "CHAR(3)",
            "LIST",
            "MAP",
            "STRUCT",
            "UNION",
        ] {
            assert!(shown.contains(name), "{name} in {shown}");
        }
        for index in 0..=25 {
            assert!(root.contains_column_index(index), "{index}");
        }
        assert!(!root.contains_column_index(26));

        let schema = root.create_arrow_schema(&HashMap::new());
        assert_eq!(schema.fields().len(), 19);
        for (child, field) in root.children().iter().zip(schema.fields()) {
            assert_eq!(&child.data_type().to_arrow_data_type(), field.data_type());
        }
        let micros =
            ArrowSchemaOptions::default().with_timestamp_precision(TimestampPrecision::Microsecond);
        let schema = root.create_arrow_schema_with_options(&HashMap::new(), &micros);
        assert_eq!(
            schema.field(9).data_type(),
            &ArrowDataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(
            schema.field(10).data_type(),
            &ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
    }

    #[test]
    fn a_compound_type_with_the_wrong_number_of_children_is_an_error() {
        let int = || ty(Kind::Int, &[]);
        let mut unnamed = ty(Kind::Struct, &[1]);
        unnamed.field_names.clear();
        for types in [
            vec![unnamed, int()],
            vec![
                ty(Kind::Struct, &[1]),
                ty(Kind::List, &[2, 3]),
                int(),
                int(),
            ],
            vec![ty(Kind::Struct, &[1]), ty(Kind::Map, &[2]), int()],
            vec![ty(Kind::Struct, &[1]), ty(Kind::Union, &[])],
            vec![ty(Kind::Struct, &[1])],
            vec![],
        ] {
            assert!(RootDataType::from_proto(&types).is_err(), "{types:?}");
        }
    }
}
