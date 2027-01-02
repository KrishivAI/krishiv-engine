// SPDX-License-Identifier: Apache-2.0
//! A new, empty Iceberg table in a metastore catalog (design note `0.4-hms-glue.md` §3-5): the
//! first metadata file is built from Spark columns as Java's `SparkTypeToType` and
//! `TableMetadata.newTableMetadata` build it, written, and handed to the catalog's
//! [`TableCreator`], which registers the table.

use std::collections::BTreeMap;
use std::sync::Arc;

use iceberg::spec::{
    FormatVersion, ListType, MapType, NestedField, PrimitiveType, Schema, StructType as IceStruct,
    TableMetadata, TableMetadataBuilder, TableProperties, Transform, Type, UnboundPartitionSpec,
};
use iceberg::{MetadataLocation, TableCreation};
use krishiv_common::error::{
    ColumnNotDefinedInTable, KrishivError, KrishivIcebergCommitStateUnknown,
    UnsupportedFeatureTableOperation,
};
use krishiv_exec::files::PathLocator;
use krishiv_io::IoContext;
use krishiv_types::{DataType, StructField, StructType};

use super::metastore_commit::{delete_metadata, write_metadata};
use super::storage::{Registered, from_iceberg};
use crate::pointer_store::{SwapOutcome, TableCreator};

/// Java's `TableProperties.PARQUET_COMPRESSION` and the value it stores in every new table.
const PARQUET_COMPRESSION: (&str, &str) = ("write.parquet.compression-codec", "zstd");
/// Java's `TableProperties.FORMAT_VERSION`: read at creation, never stored.
const FORMAT_VERSION: &str = "format-version";
/// Java's `TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX`.
const METRICS_COLUMN: &str = "write.metadata.metrics.column.";
/// Java's `TableProperties.WRITE_METADATA_LOCATION`.
const METADATA_PATH: &str = "write.metadata.path";

/// The definition of a table to create.
#[derive(Debug, Clone)]
pub struct TableDefinition<'a> {
    pub(super) location: &'a str,
    columns: &'a StructType,
    partition_columns: &'a [String],
    properties: BTreeMap<String, String>,
}

impl<'a> TableDefinition<'a> {
    /// An unpartitioned table of `columns` (nullability and comments are kept, at every level)
    /// at `location`.
    #[must_use]
    pub fn new(location: &'a str, columns: &'a StructType) -> Self {
        Self {
            location,
            columns,
            partition_columns: &[],
            properties: BTreeMap::new(),
        }
    }

    /// Partitions the table by the values of `columns` (the identity transform).
    #[must_use]
    pub fn partitioned_by(mut self, columns: &'a [String]) -> Self {
        self.partition_columns = columns;
        self
    }

    /// The table properties. `format-version` picks the format (2 when absent); the names
    /// Iceberg reserves are not stored.
    #[must_use]
    pub fn with_properties(mut self, properties: BTreeMap<String, String>) -> Self {
        self.properties = properties;
        self
    }
}

/// What [`create_table`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CreateOutcome {
    /// The table was created.
    Created,
    /// A table of this name exists; nothing was changed.
    Exists,
}

/// Creates `table`: writes its first metadata file through `io` and `paths`, then registers it
/// with `creator`. The file is deleted again when the catalog did not take the table, and kept
/// when the catalog gave no clear answer.
///
/// # Errors
/// A column type or property the table format does not have, a location the catalog's rules or
/// the store refuse, the catalog's refusal, or `KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN` when the
/// catalog gave no clear answer.
pub async fn create_table(
    creator: &dyn TableCreator,
    io: IoContext,
    paths: Arc<dyn PathLocator>,
    table: TableDefinition<'_>,
) -> Result<CreateOutcome, KrishivError> {
    let name = creator.name();
    let metadata = new_metadata(&name, table)?;
    let registered = Registered {
        io,
        paths,
        manifests: Arc::default(),
    };
    match register(creator, &registered, &metadata).await {
        SwapOutcome::Swapped => Ok(CreateOutcome::Created),
        SwapOutcome::Conflict => Ok(CreateOutcome::Exists),
        SwapOutcome::Failed(e) => Err(e),
        SwapOutcome::Unknown(reason) => Err(KrishivIcebergCommitStateUnknown {
            table: name,
            snapshot_id: "none (CREATE TABLE)".to_owned(),
            write_id: "none".to_owned(),
            reason,
        }
        .into()),
    }
}

/// Writes `metadata` as a table's first metadata file and registers it with `creator`. The file is deleted again
/// when the catalog did not take the table, and kept when nobody knows whether it did.
pub(super) async fn register(
    creator: &dyn TableCreator,
    registered: &Registered,
    metadata: &TableMetadata,
) -> SwapOutcome {
    let file = match write_first(creator, registered, metadata).await {
        Ok(f) => f,
        Err(e) => return SwapOutcome::Failed(e),
    };
    let outcome = creator.create(&file, metadata).await;
    if matches!(outcome, SwapOutcome::Conflict | SwapOutcome::Failed(_)) {
        delete_metadata(registered, &creator.name(), &file).await;
    }
    outcome
}

/// Writes a table's first metadata file where the catalog's rules allow it, and returns its location.
async fn write_first(
    creator: &dyn TableCreator,
    registered: &Registered,
    metadata: &TableMetadata,
) -> Result<String, KrishivError> {
    let location = MetadataLocation::try_new_with_metadata(metadata).map_err(from_iceberg)?;
    let file = location.to_string();
    creator.check_location(metadata.location())?;
    if let Some(path) = metadata.properties().get(METADATA_PATH) {
        creator.check_location(path)?;
    }
    creator.check_location(&file)?;
    write_metadata(registered, metadata, &location).await?;
    Ok(file)
}

/// A table definition in iceberg-rust's terms, before the final field ids are known.
pub(super) struct Parts {
    /// The columns, with placeholder field ids.
    pub(super) schema: Schema,
    /// The placeholder ids of the partition columns, in order.
    pub(super) partition_by: Vec<i32>,
    /// The properties to store: the definition's without the reserved ones, and the defaults
    /// Java stores in every table.
    pub(super) properties: BTreeMap<String, String>,
    /// The format version the definition asks for.
    pub(super) version: Option<FormatVersion>,
}

impl Parts {
    /// Checks `table` and converts it.
    pub(super) fn new(name: &str, table: TableDefinition<'_>) -> Result<Self, KrishivError> {
        let TableDefinition {
            location: _,
            columns,
            partition_columns,
            mut properties,
        } = table;
        let version = format_version(name, properties.get(FORMAT_VERSION))?;
        properties.retain(|k, _| !TableProperties::RESERVED_PROPERTIES.contains(&k.as_str()));
        properties
            .entry(PARQUET_COMPRESSION.0.to_owned())
            .or_insert_with(|| PARQUET_COMPRESSION.1.to_owned());

        let mut ids = Ids {
            table: name,
            last: 0,
        };
        let fields = columns
            .fields()
            .iter()
            .map(|f| ids.field(f))
            .collect::<Result<Vec<_>, _>>()?;
        let schema = Schema::builder()
            .with_fields(fields)
            .build()
            .map_err(from_iceberg)?;
        if let Some(column) = properties
            .keys()
            .filter_map(|k| k.strip_prefix(METRICS_COLUMN))
            .find(|c| schema.field_by_name(c).is_none())
        {
            return Err(unsupported(
                name,
                format!(
                    "the property {METRICS_COLUMN}{column}, which names no column of the table"
                ),
            ));
        }

        let mut partition_by = Vec::with_capacity(partition_columns.len());
        for column in partition_columns {
            let field = position(columns, column)
                .and_then(|i| schema.as_struct().fields().get(i))
                .ok_or_else(|| ColumnNotDefinedInTable {
                    col_type: "partition".to_owned(),
                    col_name: column.clone(),
                    table_name: name.to_owned(),
                    table_cols: columns
                        .fields()
                        .iter()
                        .map(StructField::name)
                        .collect::<Vec<_>>()
                        .join(", "),
                })?;
            if !field.field_type.is_primitive() {
                return Err(unsupported(
                    name,
                    format!("partitioning by the nested column {}", field.name),
                ));
            }
            partition_by.push(field.id);
        }
        Ok(Self {
            schema,
            partition_by,
            properties,
            version,
        })
    }
}

/// The metadata of the new table `name`: fresh field ids from 1, no snapshot.
pub(super) fn new_metadata(
    name: &str,
    table: TableDefinition<'_>,
) -> Result<TableMetadata, KrishivError> {
    let location = table.location.to_owned();
    let Parts {
        schema,
        partition_by,
        properties,
        version,
    } = Parts::new(name, table)?;
    let mut spec = UnboundPartitionSpec::builder().with_spec_id(0);
    for field in partition_by.iter().filter_map(|&id| schema.field_by_id(id)) {
        spec = spec
            .add_partition_field(field.id, field.name.clone(), Transform::Identity)
            .map_err(from_iceberg)?;
    }

    let creation = TableCreation::builder()
        .name(name.to_owned())
        .location(location)
        .schema(schema)
        .partition_spec(spec.build())
        .properties(properties)
        .format_version(version.unwrap_or(FormatVersion::V2))
        .build();
    let built = TableMetadataBuilder::from_table_creation(creation)
        .and_then(TableMetadataBuilder::build)
        .map_err(from_iceberg)?;
    Ok(built.metadata)
}

/// The column `name` means: the one of exactly that name, else the only one that differs in
/// case alone.
fn position(columns: &StructType, name: &str) -> Option<usize> {
    let fields = columns.fields();
    fields.iter().position(|f| f.name() == name).or_else(|| {
        let mut close = (0..fields.len()).filter(|&i| {
            fields
                .get(i)
                .is_some_and(|f| f.name().eq_ignore_ascii_case(name))
        });
        close.next().filter(|_| close.next().is_none())
    })
}

fn format_version(
    name: &str,
    value: Option<&String>,
) -> Result<Option<FormatVersion>, KrishivError> {
    match value.map(|v| v.trim()) {
        None => Ok(None),
        Some("1") => Ok(Some(FormatVersion::V1)),
        Some("2") => Ok(Some(FormatVersion::V2)),
        Some("3") => Ok(Some(FormatVersion::V3)),
        Some(other) => Err(unsupported(name, format!("Iceberg format version {other}"))),
    }
}

pub(super) fn unsupported(table: &str, operation: String) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: table.to_owned(),
        operation,
    }
    .into()
}

/// Hands out the placeholder field ids iceberg-rust needs to be unique; the metadata builder
/// assigns the final ones level by level, as Java does.
struct Ids<'a> {
    table: &'a str,
    last: i32,
}

impl Ids<'_> {
    fn next(&mut self) -> i32 {
        self.last += 1;
        self.last
    }

    fn field(&mut self, f: &StructField) -> Result<Arc<NestedField>, KrishivError> {
        let id = self.next();
        let ty = self.convert(f.data_type())?;
        let field = NestedField::new(id, f.name(), ty, !f.nullable());
        Ok(Arc::new(match f.metadata().comment() {
            Some(c) => field.with_doc(c),
            None => field,
        }))
    }

    /// Java's `SparkTypeToType`; a type Iceberg (or iceberg-rust) lacks is refused by name.
    fn convert(&mut self, ty: &DataType) -> Result<Type, KrishivError> {
        let primitive = match ty {
            DataType::Boolean => PrimitiveType::Boolean,
            DataType::Byte | DataType::Short | DataType::Integer => PrimitiveType::Int,
            DataType::Long => PrimitiveType::Long,
            DataType::Float => PrimitiveType::Float,
            DataType::Double => PrimitiveType::Double,
            DataType::String => PrimitiveType::String,
            DataType::Binary => PrimitiveType::Binary,
            DataType::Date => PrimitiveType::Date,
            DataType::Timestamp => PrimitiveType::Timestamptz,
            DataType::TimestampNtz => PrimitiveType::Timestamp,
            DataType::Decimal(d) => PrimitiveType::Decimal {
                precision: u32::from(d.precision()),
                scale: u32::from(d.scale()),
            },
            DataType::Array(a) => {
                let id = self.next();
                let element = self.convert(a.element_type())?;
                let element = NestedField::list_element(id, element, !a.contains_null());
                return Ok(Type::List(ListType::new(element.into())));
            }
            DataType::Map(m) => {
                let (key_id, value_id) = (self.next(), self.next());
                let key = self.convert(m.key_type())?;
                let value = self.convert(m.value_type())?;
                return Ok(Type::Map(MapType::new(
                    NestedField::map_key_element(key_id, key).into(),
                    NestedField::map_value_element(value_id, value, !m.value_contains_null())
                        .into(),
                )));
            }
            DataType::Struct(s) => {
                let fields = s
                    .fields()
                    .iter()
                    .map(|f| self.field(f))
                    .collect::<Result<Vec<_>, _>>()?;
                return Ok(Type::Struct(IceStruct::new(fields)));
            }
            other => {
                return Err(unsupported(
                    self.table,
                    format!(
                        "a column of type {} (Iceberg has no such type)",
                        other.simple_string()
                    ),
                ));
            }
        };
        Ok(Type::Primitive(primitive))
    }
}
