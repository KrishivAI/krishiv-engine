// SPDX-License-Identifier: Apache-2.0
//! Schema evolution of a write (delta-spark's `mergeSchema`, `autoMerge` and
//! `WITH SCHEMA EVOLUTION`): the columns and nested fields the written data has and the table has
//! not, as the [`SchemaOp`]s of the write's own commit.
//!
//! The session decides what may be merged (`table_commands/delta_options.rs`) and hands the sink
//! rows of the merged schema; this module only finds what is new. Names are matched without
//! regard to case and the table's spelling is kept; a new field is appended to its struct, is
//! nullable at every level and keeps no metadata but its comment, as delta-spark's
//! `SchemaMergingUtils.mergeSchemas` does. A changed type is not found here: the writer
//! refuses rows that do not have the table's types.
//!
//! On a column-mapped table the new fields get their ids and physical names once, before the
//! files are planned: the plan's transaction and the commit's transaction would otherwise each
//! make up physical names of their own, and the files would hold columns the table does not know.

use std::collections::HashMap;
use std::sync::Arc;

use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::{
    ArrayType, DataType, MapType, MetadataValue, PrimitiveType, StructField, StructType,
};
use delta_kernel::snapshot::SnapshotRef;
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::transaction::builder::update_table::UpdateTableTransactionBuilder;
use delta_kernel::{KernelError, KernelResult};
use krishiv_common::error::{KrishivError, UnsupportedFeatureTableOperation};

use crate::commit::actions::SchemaOp;
use crate::error::from_kernel;
use crate::features::WriteProtocol;

/// The field metadata a new column keeps.
const COMMENT: &str = "comment";

/// What a write adds to the table's schema.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Evolution {
    /// The kernel's additions, in the order they are applied.
    pub(crate) ops: Vec<SchemaOp>,
    /// The table's schema after them.
    pub(crate) schema: Arc<StructType>,
}

impl Evolution {
    /// The additions `data`, the schema of the written rows, makes to the table at `snapshot`,
    /// or `None` when it has no field the table lacks.
    ///
    /// # Errors
    /// A column type Delta does not have; an addition the table's protocol or the kernel does
    /// not allow (`UNSUPPORTED_FEATURE.TABLE_OPERATION`).
    pub(crate) fn of(
        snapshot: &SnapshotRef,
        table: &str,
        data: &arrow_schema::Schema,
    ) -> Result<Option<Arc<Self>>, KrishivError> {
        let kernel = |e: &KernelError| from_kernel(e, table);
        let current = snapshot.schema();
        let data = crate::engine::schema::to_kernel_schema(data).map_err(|e| kernel(&e))?;
        let Some(mut merged) = merge_struct(&current, &data).map_err(|e| kernel(&e))? else {
            return Ok(None);
        };
        let config = snapshot.table_configuration();
        if config.column_mapping_mode() != ColumnMappingMode::None {
            let mut configuration = config.metadata().configuration().clone();
            merged = crate::commit::column_mapping::assign_new_fields(merged, &mut configuration)
                .map_err(|e| kernel(&KernelError::generic(e.to_string())))?;
        }
        let mut ops = Vec::new();
        additions(&current, &merged, &mut Vec::new(), &mut ops);
        check_supported(snapshot, table, &ops)?;
        Ok(Some(Arc::new(Self {
            ops,
            schema: Arc::new(merged),
        })))
    }
}

/// `builder` with `ops` applied in order.
pub(crate) fn apply_ops(
    mut builder: UpdateTableTransactionBuilder,
    ops: &[SchemaOp],
) -> UpdateTableTransactionBuilder {
    for op in ops {
        builder = match op {
            SchemaOp::AddColumn(field) => builder.add_column(field.clone()),
            SchemaOp::AddColumnAt { parent, field } => {
                builder.add_column_at(parent.clone(), field.clone())
            }
            SchemaOp::SetNullable(column) => builder.set_nullable(column.clone()),
        };
    }
    builder
}

/// Refuses by name what the kernel would refuse with a generic error, and a new column whose
/// type needs a table feature the table does not have.
fn check_supported(
    snapshot: &SnapshotRef,
    table: &str,
    ops: &[SchemaOp],
) -> Result<(), KrishivError> {
    let refuse = |operation: String| -> KrishivError {
        UnsupportedFeatureTableOperation {
            table_name: table.to_owned(),
            operation,
        }
        .into()
    };
    let features = WriteProtocol::of(snapshot)
        .read
        .writer_features
        .unwrap_or_default();
    let configuration = snapshot.table_configuration().metadata().configuration();
    let has = |feature: &str| features.iter().any(|f| f == feature);
    if has("allowColumnDefaults") {
        return Err(refuse(
            "schema evolution in a write to a Delta table with column defaults".to_owned(),
        ));
    }
    if let Some(key) = ["delta.enableIcebergCompatV2", "delta.enableIcebergCompatV3"]
        .into_iter()
        .find(|k| {
            configuration
                .get(*k)
                .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        })
    {
        return Err(refuse(format!(
            "schema evolution in a write to a Delta table with {key}"
        )));
    }
    for op in ops {
        let (SchemaOp::AddColumn(field) | SchemaOp::AddColumnAt { field, .. }) = op else {
            continue;
        };
        if let Some(feature) = needed_features(&field.data_type)
            .into_iter()
            .find(|f| !has(f))
        {
            return Err(refuse(format!(
                "adding the column `{}` that needs the table feature {feature}, which this table \
                 does not have",
                field.name
            )));
        }
    }
    Ok(())
}

/// The table features a column of type `ty` needs.
fn needed_features(ty: &DataType) -> Vec<&'static str> {
    match ty {
        DataType::Primitive(PrimitiveType::TimestampNtz) => vec!["timestampNtz"],
        DataType::Variant(_) => vec!["variantType"],
        DataType::Primitive(_) => Vec::new(),
        DataType::Struct(s) => s
            .fields()
            .flat_map(|f| needed_features(&f.data_type))
            .collect(),
        DataType::Array(a) => needed_features(&a.element_type),
        DataType::Map(m) => {
            let mut out = needed_features(&m.key_type);
            out.extend(needed_features(&m.value_type));
            out
        }
    }
}

/// `current` with the fields only `data` has appended, or `None` when there are none.
fn merge_struct(current: &StructType, data: &StructType) -> KernelResult<Option<StructType>> {
    let by_name: HashMap<String, &StructField> =
        data.fields().map(|f| (f.name.to_lowercase(), f)).collect();
    let mut known = std::collections::HashSet::with_capacity(current.num_fields());
    let mut fields = Vec::with_capacity(current.num_fields().max(data.num_fields()));
    let mut changed = false;
    for field in current.fields() {
        let key = field.name.to_lowercase();
        let merged = match by_name.get(&key) {
            Some(d) => merge_type(&field.data_type, &d.data_type)?,
            None => None,
        };
        known.insert(key);
        fields.push(match merged {
            Some(data_type) => {
                changed = true;
                StructField {
                    data_type,
                    ..field.clone()
                }
            }
            None => field.clone(),
        });
    }
    for field in data.fields() {
        if !known.contains(&field.name.to_lowercase()) {
            changed = true;
            fields.push(as_new(field)?);
        }
    }
    if !changed {
        return Ok(None);
    }
    StructType::try_new(fields).map(Some)
}

/// `current` with the nested fields only `data` has, or `None` when there are none.
fn merge_type(current: &DataType, data: &DataType) -> KernelResult<Option<DataType>> {
    Ok(match (current, data) {
        (DataType::Struct(c), DataType::Struct(d)) => {
            merge_struct(c, d)?.map(|s| DataType::Struct(Box::new(s)))
        }
        (DataType::Array(c), DataType::Array(d)) => merge_type(&c.element_type, &d.element_type)?
            .map(|e| DataType::Array(Box::new(ArrayType::new(e, c.contains_null)))),
        (DataType::Map(c), DataType::Map(d)) => {
            let key = merge_type(&c.key_type, &d.key_type)?;
            let value = merge_type(&c.value_type, &d.value_type)?;
            if key.is_none() && value.is_none() {
                return Ok(None);
            }
            Some(DataType::Map(Box::new(MapType::new(
                key.unwrap_or_else(|| c.key_type.clone()),
                value.unwrap_or_else(|| c.value_type.clone()),
                c.value_contains_null,
            ))))
        }
        _ => None,
    })
}

/// `field` as a new column: nullable at every level, with no metadata but its comment.
fn as_new(field: &StructField) -> KernelResult<StructField> {
    let metadata: Vec<(String, MetadataValue)> = field
        .metadata
        .iter()
        .filter(|(k, _)| k.as_str() == COMMENT)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    Ok(
        StructField::nullable(field.name.clone(), nullable_type(&field.data_type)?)
            .with_metadata(metadata),
    )
}

fn nullable_type(ty: &DataType) -> KernelResult<DataType> {
    Ok(match ty {
        DataType::Struct(s) => DataType::Struct(Box::new(StructType::try_new(
            s.fields().map(as_new).collect::<KernelResult<Vec<_>>>()?,
        )?)),
        DataType::Array(a) => DataType::Array(Box::new(ArrayType::new(
            nullable_type(&a.element_type)?,
            true,
        ))),
        DataType::Map(m) => DataType::Map(Box::new(MapType::new(
            nullable_type(&m.key_type)?,
            nullable_type(&m.value_type)?,
            true,
        ))),
        other => other.clone(),
    })
}

/// The ops that make `merged` of `current`; `merged` has `current`'s fields under their own
/// names. `path` is the struct's place: `element`, `key` and `value` step into arrays and maps.
fn additions(
    current: &StructType,
    merged: &StructType,
    path: &mut Vec<String>,
    ops: &mut Vec<SchemaOp>,
) {
    for field in merged.fields() {
        match current.field(&field.name) {
            Some(old) => {
                path.push(field.name.clone());
                type_additions(&old.data_type, &field.data_type, path, ops);
                path.pop();
            }
            None if path.is_empty() => ops.push(SchemaOp::AddColumn(field.clone())),
            None => ops.push(SchemaOp::AddColumnAt {
                parent: ColumnName::new(path.iter()),
                field: field.clone(),
            }),
        }
    }
}

fn type_additions(
    current: &DataType,
    merged: &DataType,
    path: &mut Vec<String>,
    ops: &mut Vec<SchemaOp>,
) {
    let mut step = |name: &str, c: &DataType, m: &DataType, ops: &mut Vec<SchemaOp>| {
        path.push(name.to_owned());
        type_additions(c, m, path, ops);
        path.pop();
    };
    match (current, merged) {
        (DataType::Array(c), DataType::Array(m)) => {
            step("element", &c.element_type, &m.element_type, ops);
        }
        (DataType::Map(c), DataType::Map(m)) => {
            step("key", &c.key_type, &m.key_type, ops);
            step("value", &c.value_type, &m.value_type, ops);
        }
        (DataType::Struct(c), DataType::Struct(m)) => additions(c, m, path, ops),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn st(fields: Vec<StructField>) -> StructType {
        StructType::try_new(fields).unwrap()
    }

    fn ops(current: &StructType, data: &StructType) -> Vec<SchemaOp> {
        let mut out = Vec::new();
        if let Some(merged) = merge_struct(current, data).unwrap() {
            additions(current, &merged, &mut Vec::new(), &mut out);
        }
        out
    }

    #[test]
    fn the_same_fields_in_another_case_and_order_add_nothing() {
        let current = st(vec![
            StructField::not_null("id", DataType::LONG),
            StructField::nullable("Name", DataType::STRING),
        ]);
        let data = st(vec![
            StructField::nullable("NAME", DataType::STRING),
            StructField::nullable("ID", DataType::LONG),
        ]);
        assert_eq!(merge_struct(&current, &data).unwrap(), None);
    }

    #[test]
    fn a_new_column_is_appended_nullable_with_its_comment_only() {
        let current = st(vec![StructField::not_null("id", DataType::LONG)]);
        let inner = st(vec![StructField::not_null("x", DataType::INTEGER)]);
        let data = st(vec![
            StructField::not_null("n", inner).with_metadata([
                (COMMENT, MetadataValue::from("c")),
                ("other", MetadataValue::from("o")),
            ]),
            StructField::nullable("id", DataType::LONG),
        ]);
        let want =
            StructField::nullable("n", st(vec![StructField::nullable("x", DataType::INTEGER)]))
                .with_metadata([(COMMENT, MetadataValue::from("c"))]);
        assert_eq!(ops(&current, &data), vec![SchemaOp::AddColumn(want)]);
    }

    #[test]
    fn nested_fields_are_added_where_they_belong() {
        let x = || StructField::nullable("x", DataType::INTEGER);
        let z = || StructField::nullable("z", DataType::STRING);
        let of = |s: StructType| {
            st(vec![
                StructField::nullable("s", s.clone()),
                StructField::nullable("a", ArrayType::new(s.clone(), true)),
                StructField::nullable("m", MapType::new(DataType::STRING, s, true)),
            ])
        };
        let at = |parent: &[&str]| SchemaOp::AddColumnAt {
            parent: ColumnName::new(parent.iter().copied()),
            field: z(),
        };
        assert_eq!(
            ops(&of(st(vec![x()])), &of(st(vec![x(), z()]))),
            vec![at(&["s"]), at(&["a", "element"]), at(&["m", "value"])]
        );
    }

    #[test]
    fn a_changed_type_is_not_an_addition() {
        let current = st(vec![StructField::nullable("id", DataType::INTEGER)]);
        let data = st(vec![StructField::nullable("id", DataType::STRING)]);
        assert!(ops(&current, &data).is_empty());
    }

    #[test]
    fn features_of_nested_types_are_found() {
        let ntz = DataType::Primitive(PrimitiveType::TimestampNtz);
        let ty = DataType::from(ArrayType::new(
            st(vec![StructField::nullable("t", ntz)]),
            true,
        ));
        assert_eq!(needed_features(&ty), vec!["timestampNtz"]);
        assert!(needed_features(&DataType::STRING).is_empty());
    }
}
