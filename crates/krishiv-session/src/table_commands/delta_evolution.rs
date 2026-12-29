// SPDX-License-Identifier: Apache-2.0
//! Schema evolution of a Delta write (`mergeSchema`, `schema.autoMerge.enabled`): the table's
//! columns merged with the written ones, and the frame aligned to them by name. The connector
//! (`krishiv_connectors_delta`'s `write::evolve`) commits the added columns with the rows.
//!
//! Rules from delta-spark 4.4.1 `schema/ImplicitMetadataOperation.scala:69-165` and
//! `schema/SchemaMergingUtils.scala:193-305`; goldens `SCHEMA-EVOLUTION.json` cases 10-13.

use krishiv_common::error::{
    DeltaMetadataMismatch, DeltaPartitionColumnNotFound, KrishivError, KrishivUnsupportedFeature,
};
use krishiv_plan::analyzer::TableColumn;
use krishiv_types::{ArrayType, DataType, MapType, StructField, StructType};
use std::sync::Arc;

use super::delta_writes::{columns_differ, ident};
use super::{InsertTarget, StoreColumn, TableName};
use crate::Column;
use crate::dataframe::DataFrame;
use crate::functions::{call_function, col, lambda, lit, lit_null};
use crate::session::Session;
use crate::store::CatalogTable;

/// Whether a write evolves the schema: its `mergeSchema` option when it has one, else
/// `spark.databricks.delta.schema.autoMerge.enabled` (`DeltaOptions.canMergeSchema`,
/// `DeltaOptions.scala:110-113`).
pub(super) fn merges_schema(option: Option<&str>, conf: &krishiv_common::config::Config) -> bool {
    match option {
        Some(v) => v.eq_ignore_ascii_case("true"),
        None => crate::conf::get(conf, super::merge::AUTO_MERGE_CONF)
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("true")),
    }
}

/// `table` merged with the columns of `data`: the table's columns in order, with the nested
/// fields only the data has added (nullable) at the end of their struct, then the data's new
/// columns, nullable. The types of the columns both have stay the table's
/// (`merge_schema_check` has refused the others).
///
/// # Errors
/// `DELTA_METADATA_MISMATCH` for a new column without `merge`; `KRISHIV_UNSUPPORTED_FEATURE`
/// when a name of the data repeats, ignoring case.
pub(super) fn merged_columns(
    table: &[TableColumn],
    data: &[(String, DataType)],
    merge: bool,
    quoted: &str,
) -> Result<Vec<TableColumn>, KrishivError> {
    if repeats(data.iter().map(|(n, _)| n.as_str()))
        || data.iter().any(|(_, t)| nested_names_repeat(t))
    {
        return Err(columns_differ(quoted));
    }
    let mut out = table.to_vec();
    for (name, data_type) in data {
        match out.iter_mut().find(|c| c.name.eq_ignore_ascii_case(name)) {
            Some(c) => {
                if merge {
                    c.data_type = with_new_fields(&c.data_type, data_type);
                }
            }
            None if merge => out.push(TableColumn::new(
                name.clone(),
                data_type.as_nullable(),
                true,
            )),
            None => return Err(DeltaMetadataMismatch {}.into()),
        }
    }
    Ok(out)
}

/// `df` as the rows of the table after the merge: every column of [`merged_columns`] by name
/// (ASCII case-insensitively) in the table's type, a column or nested field the data lacks as
/// NULL (delta-spark accepts such a write with or without `mergeSchema`).
///
/// # Errors
/// As [`merged_columns`]; `DELTA_PARTITION_COLUMN_NOT_FOUND` for a partition column the data
/// lacks; `KRISHIV_UNSUPPORTED_FEATURE` when the data lacks a column with a default (`logged`).
pub(super) async fn aligned(
    df: &DataFrame,
    table: &[TableColumn],
    logged: &[StoreColumn],
    partitions: &[String],
    merge: bool,
    quoted: &str,
) -> Result<DataFrame, KrishivError> {
    let schema = df.schema().await?;
    let mut data = Vec::with_capacity(schema.fields().len());
    for f in schema.fields() {
        data.push((f.name().clone(), DataType::from_arrow_field(f)?));
    }
    let find = |name: &str| data.iter().find(|(n, _)| n.eq_ignore_ascii_case(name));
    let columns = merged_columns(table, &data, merge, quoted)?;
    if let Some(p) = partitions.iter().find(|p| find(p).is_none()) {
        let names: Vec<&str> = data.iter().map(|(n, _)| n.as_str()).collect();
        return Err(DeltaPartitionColumnNotFound {
            column_name: ident(p),
            schema_map: names.join(", "),
        }
        .into());
    }
    let mut select = Vec::with_capacity(columns.len());
    for c in &columns {
        // Nested fields cast as nullable: the writer checks the table's NOT NULL fields.
        let to = c.data_type.as_nullable();
        let value = match find(&c.name) {
            Some((name, from)) => by_name(col(&ident(name)), from, &to, 0),
            None => {
                if logged
                    .iter()
                    .any(|l| l.default.is_some() && l.name.eq_ignore_ascii_case(&c.name))
                {
                    return Err(KrishivUnsupportedFeature {
                        feature: format!(
                            "a Delta DataFrame write to {quoted} without column {}, which has a \
                             default",
                            c.name
                        ),
                    }
                    .into());
                }
                lit_null().cast(to)
            }
        };
        select.push(value.alias(&c.name));
    }
    Ok(df.select(select))
}

/// Asks for the schema evolution of `INSERT WITH SCHEMA EVOLUTION`: the clause wins over a
/// `mergeSchema` of the statement's own options.
pub(super) fn request(options: &mut Vec<(String, String)>) {
    options.retain(|(k, _)| !k.eq_ignore_ascii_case("mergeSchema"));
    options.push(("mergeSchema".to_owned(), "true".to_owned()));
}

/// [`merges_schema`] of an insert: the statement's options, then those of a writer whose options
/// are Delta's (`insertInto` has none of them read), then the configuration.
pub(super) fn insert_evolves(
    target: &InsertTarget<'_>,
    conf: &krishiv_common::config::Config,
) -> bool {
    let is_merge = |k: &str| k.eq_ignore_ascii_case("mergeSchema");
    let writer = target
        .options
        .filter(|_| target.delta_writer_options)
        .and_then(|o| o.iter().find(|(k, _)| is_merge(k))?.1.as_plain());
    let sql = target.sql_options.iter().find(|(k, _)| is_merge(k));
    merges_schema(writer.or(sql.map(|(_, v)| v.as_str())), conf)
}

/// `table` with the columns and nested fields the query of an insert adds, or `None` when it adds
/// none. By position the first columns are the table's whatever their names, and those after them
/// are new under their own (`DeltaInsertCastSupport.scala`); by name every column keeps its own.
///
/// # Errors
/// As [`merged_columns`]. A query by name with more columns than the table is left to the arity
/// check when the insert does not evolve.
pub(super) fn insert_columns(
    table: &CatalogTable,
    statics: &[(String, String)],
    by_name: bool,
    merge: bool,
    query: &[TableColumn],
    quoted: &str,
) -> Result<Option<Arc<CatalogTable>>, KrishivError> {
    if !merge && query.len() + statics.len() > table.columns.len() {
        return Ok(None);
    }
    let mut provided = table
        .columns
        .iter()
        .filter(|c| !statics.iter().any(|(k, _)| *k == c.name));
    // The static values are data columns too: one the query repeats is a repeated name.
    let mut data: Vec<(String, DataType)> = table
        .columns
        .iter()
        .filter(|c| statics.iter().any(|(k, _)| *k == c.name))
        .map(|c| (c.name.clone(), c.data_type.clone()))
        .collect();
    data.extend(
        query
            .iter()
            .map(|q| match if by_name { None } else { provided.next() } {
                Some(c) => (c.name.clone(), renamed(&q.data_type, &c.data_type)),
                None => (q.name.clone(), q.data_type.clone()),
            }),
    );
    // Names the query repeats are the assignment's error, as for any table.
    if by_name && repeats(data.iter().map(|(n, _)| n.as_str())) {
        return Ok(None);
    }
    let current: Vec<TableColumn> = table
        .columns
        .iter()
        .map(|c| TableColumn::new(c.name.clone(), c.data_type.clone(), c.nullable))
        .collect();
    let merged = merged_columns(&current, &data, merge, quoted)?;
    if merged == current {
        return Ok(None);
    }
    let mut evolved = table.clone();
    let mut merged = merged.into_iter();
    for (column, m) in evolved.columns.iter_mut().zip(merged.by_ref()) {
        column.data_type = m.data_type;
    }
    evolved
        .columns
        .extend(merged.map(|m| StoreColumn::plain(m.name, m.data_type, m.nullable)));
    Ok(Some(Arc::new(evolved)))
}

/// `from` with its struct fields named as those of `to` at the same position; the fields after
/// them keep their names.
fn renamed(from: &DataType, to: &DataType) -> DataType {
    match (from, to) {
        (DataType::Struct(f), DataType::Struct(t)) => {
            DataType::Struct(StructType::new(f.fields().iter().enumerate().map(
                |(i, field)| match t.fields().get(i) {
                    Some(to) => StructField::new(
                        to.name(),
                        renamed(field.data_type(), to.data_type()),
                        field.nullable(),
                    ),
                    None => field.clone(),
                },
            )))
        }
        (DataType::Array(f), DataType::Array(t)) => DataType::Array(Arc::new(ArrayType::new(
            renamed(f.element_type(), t.element_type()),
            f.contains_null(),
        ))),
        (DataType::Map(f), DataType::Map(t)) => DataType::Map(Arc::new(MapType::new(
            renamed(f.key_type(), t.key_type()),
            renamed(f.value_type(), t.value_type()),
            f.value_contains_null(),
        ))),
        _ => from.clone(),
    }
}

impl Session {
    /// [`Session::follow_logged_columns`] for a write by path: every catalog table at the written
    /// location follows the log.
    pub(super) async fn follow_path_write(&self, qualified: &str) -> Result<(), KrishivError> {
        use crate::store::CatalogStore as _;
        let store = &self.state.catalog.store;
        let written = qualified.trim_end_matches('/');
        for (namespace, _) in store.namespaces() {
            for entry in store.tables_in(&namespace) {
                if !super::delta::is_delta_table(&entry) {
                    continue;
                }
                let location = self.qualify_path(&entry.location.display().to_string())?;
                if location.trim_end_matches('/') != written {
                    continue;
                }
                self.follow_logged_columns(&entry).await?;
                let name = TableName {
                    namespace: entry.namespace.clone(),
                    name: entry.name.clone(),
                    written: entry.name.clone(),
                    bare: false,
                    session_view: false,
                };
                store.bump();
                self.forget_column_stats(&name);
                self.forget_cached(&name);
            }
        }
        Ok(())
    }

    /// Brings the entry of a catalog table to the columns its log has now, after a write that
    /// evolved them. The write is committed: an entry another statement changes meanwhile is read
    /// again, and one that is gone or names another table is left alone.
    pub(super) async fn follow_logged_columns(
        &self,
        written: &Arc<CatalogTable>,
    ) -> Result<(), KrishivError> {
        use crate::store::CatalogStore as _;
        let store = &self.state.catalog.store;
        let source = crate::catalog::table_source(written);
        let label = format!("{}.{}", written.namespace, written.name);
        while let Some(entry) = store.table(&written.namespace, &written.name) {
            if entry.location != written.location || !super::delta::is_delta_table(&entry) {
                break;
            }
            let env = self.query_env();
            let logged = self
                .logged_columns(&source, Some(label.clone()), &env)
                .await?;
            // The overwrite may have changed or removed a column's CHAR/VARCHAR declaration.
            let declared = env
                .catalog
                .delta
                .column_metadata(&source, Some(label.clone()), "__CHAR_VARCHAR_TYPE_STRING")
                .await?;
            let mut changed = (*entry).clone();
            changed.columns = logged
                .into_iter()
                .map(|l| {
                    let char_varchar = declared
                        .iter()
                        .find(|(n, _)| *n == l.name)
                        .and_then(|(_, d)| d.clone());
                    match entry.columns.iter().find(|c| c.name == l.name) {
                        Some(old) => StoreColumn {
                            data_type: l.data_type,
                            nullable: l.nullable,
                            default: l.default,
                            char_varchar,
                            ..old.clone()
                        },
                        None => StoreColumn { char_varchar, ..l },
                    }
                })
                .collect();
            // `overwriteSchema` may partition the table anew.
            let table = env.catalog.delta.open(&source, Some(label.clone())).await?;
            changed.layout.partition_columns = table.partition_columns();
            if store.replace_table(&entry, changed) {
                break;
            }
        }
        Ok(())
    }
}

fn repeats<'a>(names: impl Iterator<Item = &'a str>) -> bool {
    let mut seen = std::collections::HashSet::new();
    names.map(str::to_ascii_lowercase).any(|n| !seen.insert(n))
}

/// Whether two fields of one struct inside `t` have the same name, ignoring case.
fn nested_names_repeat(t: &DataType) -> bool {
    match t {
        DataType::Struct(s) => {
            repeats(s.fields().iter().map(StructField::name))
                || s.fields()
                    .iter()
                    .any(|f| nested_names_repeat(f.data_type()))
        }
        DataType::Array(a) => nested_names_repeat(a.element_type()),
        DataType::Map(m) => {
            nested_names_repeat(m.key_type()) || nested_names_repeat(m.value_type())
        }
        _ => false,
    }
}

pub(super) fn field<'a>(s: &'a StructType, name: &str) -> Option<&'a StructField> {
    s.fields()
        .iter()
        .find(|f| f.name().eq_ignore_ascii_case(name))
}

/// `current` with the nested fields only `update` has, nullable, at the end of their struct.
fn with_new_fields(current: &DataType, update: &DataType) -> DataType {
    match (current, update) {
        (DataType::Struct(c), DataType::Struct(u)) => {
            let kept = c.fields().iter().map(|cf| match field(u, cf.name()) {
                Some(uf) => StructField::new(
                    cf.name(),
                    with_new_fields(cf.data_type(), uf.data_type()),
                    cf.nullable(),
                ),
                None => cf.clone(),
            });
            let added = u
                .fields()
                .iter()
                .filter(|uf| field(c, uf.name()).is_none())
                .map(|uf| StructField::new(uf.name(), uf.data_type().as_nullable(), true));
            DataType::Struct(StructType::new(kept.chain(added)))
        }
        (DataType::Array(c), DataType::Array(u)) => DataType::Array(Arc::new(ArrayType::new(
            with_new_fields(c.element_type(), u.element_type()),
            c.contains_null(),
        ))),
        (DataType::Map(c), DataType::Map(u)) => DataType::Map(Arc::new(MapType::new(
            with_new_fields(c.key_type(), u.key_type()),
            with_new_fields(c.value_type(), u.value_type()),
            c.value_contains_null(),
        ))),
        _ => current.clone(),
    }
}

/// Whether every struct of the two types has the same field names in the same order, ignoring
/// case, so that a cast (which pairs fields by position) pairs them by name too.
fn same_names(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Struct(f), DataType::Struct(t)) => {
            f.fields().len() == t.fields().len()
                && f.fields().iter().zip(t.fields()).all(|(f, t)| {
                    f.name().eq_ignore_ascii_case(t.name())
                        && same_names(f.data_type(), t.data_type())
                })
        }
        (DataType::Array(f), DataType::Array(t)) => same_names(f.element_type(), t.element_type()),
        (DataType::Map(f), DataType::Map(t)) => {
            same_names(f.key_type(), t.key_type()) && same_names(f.value_type(), t.value_type())
        }
        _ => true,
    }
}

/// `value` of type `from` as `to` (every level nullable) with struct fields paired by name; a
/// field `from` lacks is NULL, a NULL struct stays NULL.
pub(super) fn by_name(value: Column, from: &DataType, to: &DataType, depth: usize) -> Column {
    if same_names(from, to) {
        return value.cast_ansi(to.clone());
    }
    let each = |array: Column, from: &DataType, to: &DataType| {
        let name = format!("__krishiv_x{depth}");
        let body = by_name(col(&name), from, to, depth + 1);
        call_function("transform", [array, lambda([name], body)])
    };
    match (from, to) {
        (DataType::Array(f), DataType::Array(t)) => each(value, f.element_type(), t.element_type()),
        (DataType::Map(f), DataType::Map(t)) => {
            let keys = each(
                call_function("map_keys", [value.clone()]),
                f.key_type(),
                t.key_type(),
            );
            let values = each(
                call_function("map_values", [value]),
                f.value_type(),
                t.value_type(),
            );
            call_function("map_from_arrays", [keys, values])
        }
        (DataType::Struct(f), DataType::Struct(t)) => {
            let mut args = Vec::with_capacity(t.fields().len() * 2);
            for t in t.fields() {
                args.push(lit(t.name()));
                args.push(match field(f, t.name()) {
                    Some(f) => by_name(
                        value.clone().get_field(f.name()),
                        f.data_type(),
                        t.data_type(),
                        depth,
                    ),
                    None => lit_null().cast(t.data_type().clone()),
                });
            }
            call_function(
                "if",
                [
                    call_function("isnull", [value]),
                    lit_null().cast(to.clone()),
                    call_function("named_struct", args),
                ],
            )
        }
        _ => value.cast_ansi(to.clone()),
    }
}

/// Whether the struct `old` has a field, at any depth of structs, that the struct `from` lacks.
pub(super) fn has_more_fields(old: &DataType, from: &DataType) -> bool {
    let (DataType::Struct(old), DataType::Struct(from)) = (old, from) else {
        return false;
    };
    old.fields().iter().any(|o| {
        field(from, o.name()).is_none_or(|f| has_more_fields(o.data_type(), f.data_type()))
    })
}

/// [`by_name`] for delta-spark's `UPDATE SET *` under schema evolution: a struct field of `own`
/// (type `old`) that `value` lacks keeps its value, through nested structs but not through arrays
/// or maps. A struct with such a field is NULL only when both sides are NULL; one without is
/// NULL when `value` is.
pub(super) fn by_name_keeping(
    value: Column,
    from: &DataType,
    own: Column,
    old: &DataType,
    to: &DataType,
    depth: usize,
) -> Column {
    let (DataType::Struct(f), DataType::Struct(o), DataType::Struct(t)) = (from, old, to) else {
        return by_name(value, from, to, depth);
    };
    if !has_more_fields(old, from) {
        return by_name(value, from, to, depth);
    }
    let mut args = Vec::with_capacity(t.fields().len() * 2);
    for t in t.fields() {
        let (name, to) = (t.name(), t.data_type());
        let source = field(f, name).map(|f| (value.clone().get_field(f.name()), f.data_type()));
        let target = field(o, name).map(|o| (own.clone().get_field(o.name()), o.data_type()));
        args.push(lit(name));
        args.push(match (source, target) {
            (Some((v, from)), Some((own, old))) => by_name_keeping(v, from, own, old, to, depth),
            (Some((v, from)), None) => by_name(v, from, to, depth),
            (None, Some((own, old))) => by_name(own, old, to, depth),
            (None, None) => lit_null().cast(to.clone()),
        });
    }
    call_function(
        "if",
        [
            call_function("isnull", [value]).and(call_function("isnull", [own])),
            lit_null().cast(to.clone()),
            call_function("named_struct", args),
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn st(fields: &[(&str, DataType)]) -> DataType {
        DataType::Struct(StructType::new(
            fields
                .iter()
                .map(|(n, t)| StructField::new(*n, t.clone(), true)),
        ))
    }

    #[test]
    fn new_columns_and_fields_go_to_the_end() {
        let table = [
            TableColumn::new("id", DataType::Long, false),
            TableColumn::new("s", st(&[("x", DataType::Integer)]), true),
        ];
        let data = [
            ("new".to_owned(), DataType::String),
            (
                "S".to_owned(),
                st(&[("z", DataType::Long), ("X", DataType::Integer)]),
            ),
        ];
        let out = merged_columns(&table, &data, true, "t").unwrap();
        let names: Vec<&str> = out.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "s", "new"]);
        assert_eq!(
            out[1].data_type,
            st(&[("x", DataType::Integer), ("z", DataType::Long)])
        );
        assert!(!out[0].nullable && out[2].nullable);
        let e = merged_columns(&table, &data, false, "t").unwrap_err();
        assert_eq!(e.error_class().name(), "DELTA_METADATA_MISMATCH");
    }

    #[test]
    fn a_repeated_name_is_refused() {
        let twice = [
            ("a".to_owned(), DataType::Long),
            ("A".to_owned(), DataType::Long),
        ];
        assert!(merged_columns(&[], &twice, true, "t").is_err());
        let nested = [(
            "s".to_owned(),
            st(&[("a", DataType::Long), ("A", DataType::Long)]),
        )];
        assert!(merged_columns(&[], &nested, true, "t").is_err());
    }
}
