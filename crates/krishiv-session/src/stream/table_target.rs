// SPDX-License-Identifier: Apache-2.0
//! The table a streaming query writes (`toTable`): checked and opened before the query is analyzed for its run.
//!
//! Only a declared catalog's table that offers a [`StreamTarget`] is written. The query's columns are matched to the
//! table's by name and must have the table's types: nothing is cast, so a value never changes silently in a query
//! that runs for days.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_common::error::{
    IncompatibleDataForTableAmbiguousColumnName, IncompatibleDataForTableCannotFindData,
    IncompatibleDataForTableCannotSafelyCast, IncompatibleDataForTableExtraColumns, KrishivError,
};
use krishiv_common::names::quote_parts;
use krishiv_common::secret::OptionValue;
use krishiv_exec::mv_table::OnLostMark;
use krishiv_plan::analyzer::{SecurableUse, TableColumn};
use krishiv_types::DataType;

use crate::stream_target::StreamTarget;
use crate::streaming::unsupported;
use crate::table_commands::names_match;
use crate::{DataFrame, Session};

/// A table opened as the target of one start.
pub(super) struct TableTarget {
    pub(super) target: Arc<dyn StreamTarget>,
    pub(super) options: TableOptions,
    /// The query's rows in the table's columns.
    pub(super) rows: DataFrame,
    /// What the write needs for as long as the query runs.
    pub(super) uses: Vec<SecurableUse>,
    /// The table's name in SQL.
    pub(super) quoted: String,
}

/// What the writer's options say about a table that changed under the query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TableOptions {
    pub(super) on_lost_mark: OnLostMark,
    pub(super) skip_incompatible: bool,
}

impl TableOptions {
    fn parse(options: &BTreeMap<String, OptionValue>) -> Result<Self, KrishivError> {
        // Iceberg's write option: ignored, the rows would go to `main`.
        if options.keys().any(|k| k.eq_ignore_ascii_case("branch")) {
            return Err(unsupported(
                "the option `branch` of a streaming write (it writes the table's main branch)"
                    .to_owned(),
            ));
        }
        let on_lost_mark = match choice(options, "onLostCommitMark", &["fail", "commit", "skip"])? {
            Some("commit") => OnLostMark::Commit,
            Some("skip") => OnLostMark::Skip,
            _ => OnLostMark::Fail,
        };
        let skip_incompatible =
            choice(options, "onIncompatibleGroup", &["fail", "skip"])? == Some("skip");
        Ok(Self {
            on_lost_mark,
            skip_incompatible,
        })
    }
}

/// The value of the option `key`, which is one of `values` in any case.
fn choice(
    options: &BTreeMap<String, OptionValue>,
    key: &str,
    values: &[&'static str],
) -> Result<Option<&'static str>, KrishivError> {
    let Some((_, value)) = options.iter().find(|(k, _)| k.eq_ignore_ascii_case(key)) else {
        return Ok(None);
    };
    let Some(text) = value.as_plain() else {
        return Err(unsupported(format!(
            "a secret in the streaming option `{key}`"
        )));
    };
    match values.iter().find(|v| v.eq_ignore_ascii_case(text)) {
        Some(found) => Ok(Some(found)),
        None => Err(unsupported(format!(
            "the value `{text}` of the streaming option `{key}` (it takes {})",
            values.join(", ")
        ))),
    }
}

/// Opens the table `name` for the rows of `df`. The right to write it is asked for before any catalog is, so a
/// principal without it learns nothing of which tables exist.
///
/// # Errors
/// `42501` without `MODIFY`, or for rows read through a row filter or a column mask; `TABLE_OR_VIEW_NOT_FOUND`;
/// `KRISHIV_UNSUPPORTED_FEATURE` for a table no streaming query can write; Spark's `INCOMPATIBLE_DATA_FOR_TABLE`
/// for columns that do not fit.
pub(super) async fn open(
    session: &Session,
    df: &DataFrame,
    name: &str,
    options: &BTreeMap<String, OptionValue>,
) -> Result<TableTarget, KrishivError> {
    let options = TableOptions::parse(options)?;
    let env = session.query_env();
    let Some(parts) = session.writer_declared_parts(name, &env)? else {
        return Err(unsupported(format!(
            "running a streaming query into the table `{name}`, which is in no declared catalog"
        )));
    };
    let mut uses = session.authorize_stream_insert(&parts, &env).await?;
    let analysis = df.analysis().await?;
    crate::access::refuse_guarded_write(session, &analysis.analyzed)?;
    let (table, target) = session.declared_stream_target(&parts, &env).await?;
    Session::add_resolved_stream_use(&mut uses, &table, &env);
    let output: Vec<TableColumn> = analysis
        .analyzed
        .output
        .iter()
        .map(|c| {
            let data_type = krishiv_plan::without_generated_marker(&c.data_type);
            TableColumn::new(&*c.name, data_type, c.nullable)
        })
        .collect();
    let quoted = table.quoted();
    let order = match_columns(
        &quoted,
        &table.meta.columns,
        &output,
        env.analysis.conf.case_sensitive,
    )?;
    let in_place = order.iter().enumerate().all(|(at, from)| at == *from)
        && table
            .meta
            .columns
            .iter()
            .zip(&output)
            .all(|(column, data)| column.name == data.name);
    let rows = if in_place {
        df.clone()
    } else {
        df.select(
            table
                .meta
                .columns
                .iter()
                .zip(order)
                .map(|(column, from)| df.col(&quote(&output[from].name)).alias(&column.name)),
        )
    };
    Ok(TableTarget {
        target,
        options,
        rows,
        uses,
        quoted,
    })
}

fn quote(name: &str) -> String {
    quote_parts(&[name.to_owned()])
}

/// The place in `output` of the data of each of the table's `columns`, matched by name. A column without data is
/// refused, nullable or not: the query would write nulls into it for as long as it runs.
fn match_columns(
    table_name: &str,
    columns: &[TableColumn],
    output: &[TableColumn],
    case_sensitive: bool,
) -> Result<Vec<usize>, KrishivError> {
    let table_name = table_name.to_owned();
    let mut order = Vec::with_capacity(columns.len());
    for column in columns {
        let col_name = quote(&column.name);
        let mut found = output
            .iter()
            .enumerate()
            .filter(|(_, data)| names_match(&column.name, &data.name, case_sensitive));
        let Some((from, data)) = found.next() else {
            return Err(IncompatibleDataForTableCannotFindData {
                table_name,
                col_name,
            }
            .into());
        };
        if found.next().is_some() {
            return Err(IncompatibleDataForTableAmbiguousColumnName {
                table_name,
                col_name,
            }
            .into());
        }
        if let Some(declared) = &column.char_varchar {
            return Err(unsupported(format!(
                "running a streaming query into the {} column {col_name} of the table {table_name}",
                declared.to_uppercase()
            )));
        }
        if data.nullable && !column.nullable {
            return Err(unsupported(format!(
                "running a streaming query whose column {} may be null into the NOT NULL column {col_name} of the \
                 table {table_name}",
                quote(&data.name)
            )));
        }
        if !fits(&data.data_type, &column.data_type) {
            let shown = |t: &DataType| format!("\"{}\"", t.catalog_string().to_uppercase());
            return Err(IncompatibleDataForTableCannotSafelyCast {
                table_name,
                col_name,
                src_type: shown(&data.data_type),
                target_type: shown(&column.data_type),
            }
            .into());
        }
        order.push(from);
    }
    let extra: BTreeSet<usize> = (0..output.len()).filter(|i| !order.contains(i)).collect();
    if !extra.is_empty() {
        let names: Vec<String> = extra.iter().map(|i| quote(&output[*i].name)).collect();
        return Err(IncompatibleDataForTableExtraColumns {
            table_name,
            extra_columns: names.join(", "),
        }
        .into());
    }
    Ok(order)
}

/// Whether every value of `from` is one of `to` as it is: the same type, with nulls inside only where `to` takes them.
fn fits(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Array(f), DataType::Array(t)) => {
            (t.contains_null() || !f.contains_null()) && fits(f.element_type(), t.element_type())
        }
        (DataType::Map(f), DataType::Map(t)) => {
            (t.value_contains_null() || !f.value_contains_null())
                && fits(f.key_type(), t.key_type())
                && fits(f.value_type(), t.value_type())
        }
        (DataType::Struct(f), DataType::Struct(t)) => {
            f.fields().len() == t.fields().len()
                && f.fields().iter().zip(t.fields().iter()).all(|(f, t)| {
                    f.name() == t.name()
                        && (t.nullable() || !f.nullable())
                        && fits(f.data_type(), t.data_type())
                })
        }
        _ => from == to,
    }
}

#[cfg(test)]
mod tests;
