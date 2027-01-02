// SPDX-License-Identifier: Apache-2.0
//! `CALL cat.system.create_changelog_view(table => ..)`: a temporary view over the rows of
//! `t.changes`, as Iceberg's `CreateChangelogViewProcedure` makes it. The connector reads the raw
//! changes; what Java's changelog iterators do to them (drop the rows a rewrite only carried over,
//! keep the net changes of a range, pair a `DELETE` and an `INSERT` into an update) is here a chain
//! of window functions and filters, so it spills and runs in parallel like any query.
//!
//! Two rows are "the same" under Java's `Objects.equals` of the values Spark hands the iterator,
//! which is not SQL equality: `0.0` and `-0.0` differ in a column of their own and are equal inside
//! an array, struct or map; a binary value, or a `NaN` or binary inside an array or map, equals
//! nothing, itself included (goldens `tests/fixtures/iceberg-1.12.0/changelog-view-spark-*.json`).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::{Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::{
    DatatypeMismatchInvalidOrderingType, KrishivError, KrishivIcebergProcedureArgument,
};
use krishiv_common::secret::OptionValue;
use krishiv_plan::procedure::{Procedure, ProcedureContext, ProcedureValue};
use krishiv_types::DataType as SparkType;

use crate::call::quote_all;
use crate::dataframe::DataFrame;
use crate::functions::expr;
use crate::session::{Session, internal};

const TYPE: &str = "_change_type";
const ORDINAL: &str = "_change_ordinal";
const SNAPSHOT: &str = "_commit_snapshot_id";

fn refused(message: impl Into<String>) -> KrishivError {
    KrishivIcebergProcedureArgument {
        message: message.into(),
    }
    .into()
}

/// `name` as SQL writes a column's name.
fn quote(name: &str) -> String {
    quote_all(&[name.to_owned()])
}

/// `text` as a SQL string literal.
fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// Java's `String.hashCode`, spread as `java.util.HashMap` does.
fn java_hash(name: &str) -> u32 {
    let hash = name.encode_utf16().fold(0_u32, |hash, unit| {
        hash.wrapping_mul(31).wrapping_add(u32::from(unit))
    });
    hash ^ (hash >> 16)
}

/// The read options Iceberg makes of the call's map: it puts them into a `java.util.HashMap`, and
/// that map, in its own order, into one that ignores case. So of two names that differ only in
/// case, the one later in the hash map's order wins, wherever the call wrote it (goldens
/// `option_twice_*`).
fn read_options(pairs: &[(String, String)]) -> Vec<(&str, &str)> {
    let mut distinct: Vec<(&str, &str)> = Vec::with_capacity(pairs.len());
    for (name, value) in pairs {
        match distinct.iter_mut().find(|(n, _)| n == name) {
            Some(kept) => kept.1 = value,
            None => distinct.push((name, value)),
        }
    }
    let mut buckets = 16_usize;
    while distinct.len() > buckets / 4 * 3 {
        buckets *= 2;
    }
    let mask = u32::try_from(buckets - 1).unwrap_or(u32::MAX);
    distinct.sort_by_key(|(name, _)| java_hash(name) & mask);
    let mut options: Vec<(&str, &str)> = Vec::with_capacity(distinct.len());
    for (name, value) in distinct {
        options.retain(|(n, _)| n.to_lowercase() != name.to_lowercase());
        options.push((name, value));
    }
    options
}

/// The arguments of the call after `table`.
struct Request {
    view: Option<String>,
    options: BTreeMap<String, OptionValue>,
    compute_updates: Option<bool>,
    identifiers: Option<Vec<String>>,
    net: bool,
}

impl Request {
    fn new(args: &[ProcedureValue]) -> Self {
        Self {
            view: match args.get(1) {
                Some(ProcedureValue::String(v)) => Some(v.clone()),
                _ => None,
            },
            options: match args.get(2) {
                Some(ProcedureValue::StringMap(pairs)) => read_options(pairs)
                    .into_iter()
                    .map(|(k, v)| (k.to_owned(), OptionValue::from_user(k, v.to_owned())))
                    .collect(),
                _ => BTreeMap::new(),
            },
            compute_updates: match args.get(3) {
                Some(ProcedureValue::Boolean(b)) => Some(*b),
                _ => None,
            },
            identifiers: match args.get(4) {
                Some(ProcedureValue::StringArray(names)) => Some(names.clone()),
                _ => None,
            },
            net: matches!(args.get(5), Some(ProcedureValue::Boolean(true))),
        }
    }
}

/// Whether Spark can sort by a column of this type (`RowOrdering.isOrderable`).
fn orderable(t: &SparkType) -> bool {
    match t {
        SparkType::Map(_)
        | SparkType::CalendarInterval
        | SparkType::Variant
        | SparkType::Geometry { .. }
        | SparkType::Geography { .. } => false,
        SparkType::Array(a) => orderable(a.element_type()),
        SparkType::Struct(s) => s.fields().iter().all(|f| orderable(f.data_type())),
        _ => true,
    }
}

/// The expression to group `e` by where SQL cannot group by `e` itself; `None` when it can.
/// `depth` names the lambda variables, one per level.
fn key(e: &str, t: &SparkType, depth: usize) -> Option<String> {
    let x = format!("x{depth}");
    match t {
        // A map has no order, so neither do its entries here.
        SparkType::Map(m) => {
            let (k, v) = (format!("{x}.`key`"), format!("{x}.`value`"));
            let k = key(&k, m.key_type(), depth + 1).unwrap_or(k);
            let v = key(&v, m.value_type(), depth + 1).unwrap_or(v);
            Some(format!(
                "array_sort(transform(map_entries({e}), {x} -> named_struct('k', {k}, 'v', {v})))"
            ))
        }
        SparkType::Array(a) => key(&x, a.element_type(), depth + 1)
            .map(|inner| format!("transform({e}, {x} -> {inner})")),
        SparkType::Struct(s) => {
            let keys: Vec<(String, Option<String>)> = s
                .fields()
                .iter()
                .map(|f| {
                    let field = format!("{e}.{}", quote(f.name()));
                    let key = key(&field, f.data_type(), depth);
                    (field, key)
                })
                .collect();
            if keys.iter().all(|(_, k)| k.is_none()) {
                return None;
            }
            let mut fields = String::new();
            for (i, (field, key)) in keys.into_iter().enumerate() {
                let comma = if i == 0 { "" } else { ", " };
                let _ = write!(fields, "{comma}'f{i}', {}", key.unwrap_or(field));
            }
            Some(format!(
                "CASE WHEN {e} IS NULL THEN NULL ELSE named_struct({fields}) END"
            ))
        }
        SparkType::Variant => Some(format!(
            "CASE WHEN {e} IS NULL THEN NULL ELSE \
             named_struct('j', to_json({e}), 's', schema_of_variant({e})) END"
        )),
        _ => None,
    }
}

/// Where a value stands, which decides whether Java finds it equal to itself.
#[derive(Clone, Copy, PartialEq)]
enum Place {
    Column,
    /// In an array, or a map's key or value.
    Element,
    Field,
}

/// When `e` equals no value, itself included; `None` when it always equals itself.
fn unmatchable(e: &str, t: &SparkType, place: Place, depth: usize) -> Option<String> {
    let x = format!("x{depth}");
    let any = |array: String, element: &SparkType| {
        unmatchable(&x, element, Place::Element, depth + 1)
            .map(|c| format!("coalesce(size(filter({array}, {x} -> {c})) > 0, false)"))
    };
    let either = |conditions: Vec<String>| {
        (!conditions.is_empty()).then(|| format!("({})", conditions.join(" OR ")))
    };
    match t {
        SparkType::Binary if place != Place::Field => Some(format!("({e} IS NOT NULL)")),
        SparkType::Float | SparkType::Double if place == Place::Element => {
            Some(format!("coalesce(isnan({e}), false)"))
        }
        SparkType::Array(a) => any(e.to_owned(), a.element_type()),
        SparkType::Map(m) => either(
            [
                any(format!("map_keys({e})"), m.key_type()),
                any(format!("map_values({e})"), m.value_type()),
            ]
            .into_iter()
            .flatten()
            .collect(),
        ),
        SparkType::Struct(s) => either(
            s.fields()
                .iter()
                .filter_map(|f| {
                    let field = format!("{e}.{}", quote(f.name()));
                    unmatchable(&field, f.data_type(), Place::Field, depth)
                })
                .collect(),
        ),
        _ => None,
    }
}

/// The keys two values are the same by, and when `e` is the same as nothing.
fn sameness(e: &str, t: &SparkType) -> (Vec<String>, Option<String>) {
    let mut keys = vec![key(e, t, 0).unwrap_or_else(|| e.to_owned())];
    if matches!(t, SparkType::Float | SparkType::Double) {
        // SQL groups the two zeros together.
        keys.push(format!("coalesce(CAST({e} AS STRING) = '-0.0', false)"));
    }
    (keys, unmatchable(e, t, Place::Column, 0))
}

/// The change rows with the helper columns computed over them so far.
struct Rows {
    df: DataFrame,
    /// The quoted names of the view's columns, in order.
    shown: Vec<String>,
    /// The quoted names of the helper columns.
    helpers: Vec<String>,
    /// What every helper's name starts with; no column's name does.
    prefix: String,
}

impl Rows {
    fn new(df: DataFrame, columns: &[(String, SparkType)]) -> Self {
        let mut prefix = "__krishiv_".to_owned();
        while columns
            .iter()
            .any(|(name, _)| name.to_lowercase().starts_with(&prefix))
        {
            prefix.push('_');
        }
        Self {
            df,
            shown: columns.iter().map(|(name, _)| quote(name)).collect(),
            helpers: Vec::new(),
            prefix,
        }
    }

    /// Adds one helper column per expression and returns their quoted names.
    fn add(&mut self, expressions: &[String]) -> Result<Vec<String>, KrishivError> {
        let mut columns = Vec::new();
        for name in self.shown.iter().chain(&self.helpers) {
            columns.push(expr(name)?);
        }
        let mut added = Vec::with_capacity(expressions.len());
        for e in expressions {
            let name = quote(&format!(
                "{}{}",
                self.prefix,
                self.helpers.len() + added.len()
            ));
            columns.push(expr(&format!("{e} AS {name}"))?);
            added.push(name);
        }
        self.df = self.df.select(columns);
        self.helpers.extend(added.iter().cloned());
        Ok(added)
    }

    /// [`Self::add`] of one expression.
    fn add_one(&mut self, e: String) -> Result<String, KrishivError> {
        self.add(&[e])?
            .pop()
            .ok_or_else(|| internal("a changelog view's helper column is missing".to_owned()))
    }

    fn keep(&mut self, condition: &str) -> Result<(), KrishivError> {
        self.df = self.df.filter(expr(condition)?);
        Ok(())
    }

    /// Drops the helpers and replaces the columns `new` names with their expressions.
    fn replace(&mut self, new: &[(&str, String)]) -> Result<(), KrishivError> {
        let mut columns = Vec::with_capacity(self.shown.len());
        for name in &self.shown {
            let text = new.iter().find(|(n, _)| quote(n) == *name);
            columns.push(match text {
                Some((_, e)) => expr(&format!("{e} AS {name}"))?,
                None => expr(name)?,
            });
        }
        self.df = self.df.select(columns);
        self.helpers.clear();
        Ok(())
    }

    /// Computes the keys of `values` and whether a row is the same as no other: the partition list
    /// and that condition, over columns of these rows.
    fn same_by(
        &mut self,
        values: &[(String, SparkType)],
        extra: Option<String>,
    ) -> Result<(String, String), KrishivError> {
        let mut keys = Vec::new();
        let mut never: Vec<String> = extra.into_iter().collect();
        for (e, t) in values {
            let (k, n) = sameness(e, t);
            keys.extend(k);
            never.extend(n);
        }
        let mut wanted = keys;
        wanted.push(if never.is_empty() {
            "false".to_owned()
        } else {
            never.join(" OR ")
        });
        let mut names = self.add(&wanted)?;
        let never = names
            .pop()
            .ok_or_else(|| internal("a changelog view's match column is missing".to_owned()))?;
        Ok((names.join(", "), never))
    }

    /// Drops the rows a snapshot deleted and inserted unchanged (Java's `RemoveCarryoverIterator`):
    /// of equal rows of one snapshot, as many deletes as inserts.
    fn remove_carryovers(&mut self, data: &[(String, SparkType)]) -> Result<(), KrishivError> {
        let (keys, never) = self.same_by(data, None)?;
        let by = format!("PARTITION BY {keys}, `{ORDINAL}`, `{SNAPSHOT}`");
        let count =
            |kind: &str| format!("count(CASE WHEN `{TYPE}` = '{kind}' THEN 1 END) OVER ({by})");
        let names = self.add(&[
            count("DELETE"),
            count("INSERT"),
            format!("row_number() OVER ({by}, `{TYPE}` ORDER BY `{TYPE}`)"),
        ])?;
        let [deletes, inserts, n] = names.as_slice() else {
            return Err(internal("a changelog view's counts are missing".to_owned()));
        };
        self.keep(&format!(
            "{never} OR (`{TYPE}` = 'DELETE' AND {n} <= {deletes} - {inserts}) \
             OR (`{TYPE}` = 'INSERT' AND {n} <= {inserts} - {deletes})"
        ))?;
        self.replace(&[])
    }

    /// Keeps the net changes of the whole range (Java's `RemoveNetCarryoverIterator`). Equal rows
    /// are walked in commit order; whenever as many were deleted as inserted, all so far are
    /// dropped. What is left are copies of the first row after the last such point.
    fn net_changes(&mut self, data: &[(String, SparkType)]) -> Result<(), KrishivError> {
        let (keys, never) = self.same_by(data, None)?;
        let n = self.add_one(format!(
            "row_number() OVER (PARTITION BY {keys} ORDER BY `{ORDINAL}`, `{TYPE}`)"
        ))?;
        let walk = format!("PARTITION BY {keys} ORDER BY {n}");
        let sign = format!("CASE WHEN `{TYPE}` = 'INSERT' THEN 1 ELSE -1 END");
        let names = self.add(&[
            format!("sum({sign}) OVER ({walk} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"),
            format!("sum({sign}) OVER (PARTITION BY {keys})"),
        ])?;
        let [balance, total] = names.as_slice() else {
            return Err(internal("a changelog view's sums are missing".to_owned()));
        };
        let zero = format!("count(CASE WHEN {balance} = 0 THEN 1 END)");
        let names = self.add(&[
            format!("{zero} OVER ({walk} ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)"),
            format!("{zero} OVER (PARTITION BY {keys})"),
        ])?;
        let [before, zeros] = names.as_slice() else {
            return Err(internal("a changelog view's groups are missing".to_owned()));
        };
        self.keep(&format!(
            "{never} OR ({before} = {zeros} AND `{TYPE}` = \
             CASE WHEN {total} > 0 THEN 'INSERT' WHEN {total} < 0 THEN 'DELETE' ELSE '' END)"
        ))?;
        let names = self.add(&[
            format!("row_number() OVER ({walk})"),
            format!("first_value(`{ORDINAL}`) OVER ({walk})"),
            format!("first_value(`{SNAPSHOT}`) OVER ({walk})"),
        ])?;
        let [copy, ordinal, snapshot] = names.as_slice() else {
            return Err(internal(
                "a changelog view's first rows are missing".to_owned(),
            ));
        };
        self.keep(&format!("{never} OR {copy} <= abs({total})"))?;
        let first =
            |name: &str, first: &str| format!("CASE WHEN {never} THEN `{name}` ELSE {first} END");
        self.replace(&[
            (ORDINAL, first(ORDINAL, ordinal)),
            (SNAPSHOT, first(SNAPSHOT, snapshot)),
        ])
    }

    /// Turns a `DELETE` and an `INSERT` of one identifier in one snapshot into the two images of an
    /// update (Java's `ComputeUpdateIterator`); `named` is how its error lists the identifiers.
    fn update_images(
        &mut self,
        identifiers: &[(String, SparkType)],
        named: &[String],
    ) -> Result<(), KrishivError> {
        let null = identifiers
            .iter()
            .map(|(e, _)| format!("{e} IS NULL"))
            .collect::<Vec<_>>()
            .join(" OR ");
        let (keys, never) = self.same_by(identifiers, Some(null))?;
        // `never` splits the partition too: a row the same as nothing must not count.
        let by = format!("PARTITION BY {keys}, {never}, `{ORDINAL}`");
        let count =
            |kind: &str| format!("count(CASE WHEN `{TYPE}` = '{kind}' THEN 1 END) OVER ({by})");
        let names = self.add(&[
            count("DELETE"),
            count("INSERT"),
            format!("row_number() OVER ({by}, `{TYPE}` ORDER BY `{TYPE}`)"),
        ])?;
        let [deletes, inserts, n] = names.as_slice() else {
            return Err(internal("a changelog view's counts are missing".to_owned()));
        };
        let message = format!(
            "Cannot compute updates because there are multiple rows with the same identifier \
             fields([{},{ORDINAL}]). Please make sure the rows are unique.",
            named.join(",")
        );
        self.keep(&format!(
            "CASE WHEN NOT {never} AND {deletes} > 1 THEN raise_error({}) ELSE true END",
            literal(&message)
        ))?;
        self.replace(&[(
            TYPE,
            format!(
                "CASE WHEN {never} OR {deletes} = 0 OR {inserts} = 0 OR {n} > 1 THEN `{TYPE}` \
                 WHEN `{TYPE}` = 'DELETE' THEN 'UPDATE_BEFORE' ELSE 'UPDATE_AFTER' END"
            ),
        )])
    }
}

/// The names in the first column of the connector's answer.
fn names_of(batch: &RecordBatch) -> Result<Vec<String>, KrishivError> {
    let names = batch
        .columns()
        .first()
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| {
            internal("create_changelog_view: the identifier fields are no strings".to_owned())
        })?;
    Ok(names.iter().flatten().map(str::to_owned).collect())
}

impl Session {
    /// Runs `create_changelog_view` on the table with the name `table` (its parts), which the
    /// caller may read, and returns the view's name as a row.
    ///
    /// # Errors
    /// The read's (`TABLE_OR_VIEW_NOT_FOUND`), then the arguments' in Java's order, then the
    /// view's name's. A bad range is an error of the reads of the view, as in Spark.
    pub(crate) async fn run_create_changelog_view(
        &self,
        table: &[String],
        procedure: &dyn Procedure,
        ctx: &ProcedureContext,
        args: Vec<ProcedureValue>,
    ) -> Result<RecordBatch, KrishivError> {
        let request = Request::new(&args);
        let changes = format!("{}.changes", quote_all(table));
        let df = self.table_with(&changes, request.options);
        let columns: Vec<(String, SparkType)> = df
            .analysis()
            .await?
            .analyzed
            .output
            .iter()
            .map(|c| (c.name.clone(), c.data_type.clone()))
            .collect();
        let data: Vec<(String, SparkType)> = columns
            .iter()
            .filter(|(name, _)| ![TYPE, ORDINAL, SNAPSHOT].contains(&name.as_str()))
            .map(|(name, t)| (quote(name), t.clone()))
            .collect();
        let unorderable: Vec<&(String, SparkType)> =
            columns.iter().filter(|(_, t)| !orderable(t)).collect();
        let images = request
            .compute_updates
            .unwrap_or(request.identifiers.is_some());
        let identifiers = match request.identifiers {
            Some(given) => given,
            // The table's own identifier fields, read only where they matter.
            None if images || !unorderable.is_empty() => {
                names_of(&procedure.call(ctx, args).await?)?
            }
            None => Vec::new(),
        };
        if identifiers.is_empty() && !unorderable.is_empty() {
            let names: Vec<&str> = unorderable.iter().map(|(n, _)| n.as_str()).collect();
            return Err(refused(format!(
                "Identifier field is required as table contains unorderable columns: [{}]",
                names.join(", ")
            )));
        }
        let mut rows = Rows::new(df, &columns);
        if images {
            if request.net {
                return Err(refused("Not support net changes with update images"));
            }
            if identifiers.is_empty() {
                return Err(refused(
                    "Cannot compute the update images because identifier columns are not set",
                ));
            }
            let mut by = Vec::with_capacity(identifiers.len());
            for name in &identifiers {
                // Resolved over the changes alone, for Spark's error and its proposals.
                let id = krishiv_sql::parse_multipart_identifier(name, &self.parser_options())
                    .map_err(|e| e.error)?;
                let parts: Vec<String> = id.parts.into_iter().map(|p| p.value).collect();
                let name = quote_all(&parts);
                let read = rows.df.select([expr(&name)?]).analysis().await?;
                let t = read
                    .analyzed
                    .output
                    .first()
                    .map(|c| c.data_type.clone())
                    .ok_or_else(|| internal("an identifier column has no type".to_owned()))?;
                by.push((name, t));
            }
            rows.remove_carryovers(&data)?;
            rows.update_images(&by, &identifiers)?;
        } else if let Some((name, t)) = unorderable.first() {
            return Err(DatatypeMismatchInvalidOrderingType {
                sql_expr: format!("\"{name} ASC NULLS FIRST\""),
                function_name: "`sortorder`".to_owned(),
                data_type: format!("\"{}\"", t.sql()),
            }
            .into());
        } else if request.net {
            rows.net_changes(&data)?;
        } else {
            rows.remove_carryovers(&data)?;
        }
        let view = request.view.unwrap_or_else(|| {
            let name = table.last().map_or("", String::as_str);
            quote(&format!("{name}_changes"))
        });
        // Spark's view reads the table as it is at each query.
        rows.df.create_or_replace_following_view(&view).await?;
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "changelog_view",
                DataType::Utf8,
                false,
            )])),
            vec![Arc::new(StringArray::from(vec![view]))],
        )
        .map_err(|e| internal(format!("the create_changelog_view result: {e}")))
    }
}
