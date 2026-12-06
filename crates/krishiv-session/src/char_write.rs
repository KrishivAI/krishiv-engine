// SPDX-License-Identifier: Apache-2.0
//! The write side of `CHAR(n)` / `VARCHAR(n)` columns (Spark's `CharVarcharUtils.stringLengthCheck`):
//! a stored value longer than `n` code points loses trailing spaces down to `n`; if it is still
//! longer the write fails with `EXCEED_LIMIT_LENGTH`. A top-level `CHAR` is not padded on write (the
//! read side pads, `krishiv-plan`'s `char_varchar`); inside arrays, maps and structs it is, as Spark. The check is an `if(...)` over the value whose failing
//! branch is a tagged `raise_error`, which [`map_error`] turns into the error class once the write
//! has failed, so the check needs no kernel of its own.
//!
//! A column that is not nullable gets the same shape of check for `NULL` (Spark's `TableOutputResolver.checkNullability`
//! wraps the value in `AssertNotNull(value, colPath)`; its failure is `NOT_NULL_ASSERT_VIOLATION` with
//! `walkedTypePath = colPath.mkString("\n", "\n", "\n")`, Spark 4.2.0 bytecode of `AssertNotNull` and
//! `QueryExecutionErrors.notNullAssertViolation`). The file-source tables of the session catalog are always nullable
//! (Spark makes them so), so only a catalog that keeps NOT NULL (SQLite, Delta, Iceberg) reaches it. Top-level columns
//! only: a nested field's nullability is not checked on write yet.

use krishiv_common::error::{
    ErrorClass, ExceedLimitLength, KrishivError, KrishivUnsupportedFeature, NotNullAssertViolation,
};
use std::sync::Arc;

use krishiv_plan::analyzer::{AnalyzedPlan, DeclaredType, ResolutionConf};
use krishiv_plan::{Expr, ExprNode};
use krishiv_types::{Collation, DataType};

use crate::column::Column;
use crate::functions::{call_function, col, lit};
use crate::store::StoreColumn;

/// Marks the `raise_error` message of a failed check; the limit follows.
const TAG: &str = "\u{1}krishiv.exceed_limit_length:";
/// Marks the `raise_error` message of a failed NOT NULL check; the column name follows, closed by `\u{2}`.
const NOT_NULL_TAG: &str = "\u{1}krishiv.not_null_assert:";

/// `value` as stored in a column declared `declared` (`CharVarcharUtils.stringLengthCheck`): trimmed to the limit or
/// failing the write. A `CHAR` inside an array, map or struct is padded too (`charTypeWriteSideCheck`); a top-level
/// one is left to the read side, which pads it. `null_checks` is false under `spark.sql.storeAssignmentPolicy=LEGACY`
/// (`TableOutputResolver.requiresNullChecks`): a NOT NULL column is then not checked.
pub(crate) fn checked(
    value: Column,
    column: &StoreColumn,
    conf: &ResolutionConf,
    null_checks: bool,
) -> Result<Column, KrishivError> {
    let value = if column.nullable || !null_checks {
        value
    } else {
        // A NULL never reaches the stored column; the length check below sees a value that is there.
        call_function(
            "if",
            [
                call_function("isnull", [value.clone()]),
                call_function(
                    "raise_error",
                    [lit(format!("{NOT_NULL_TAG}{}\u{2}", column.name))],
                ),
                value,
            ],
        )
    };
    length_checked(value, column, conf)
}

/// The `CHAR(n)` / `VARCHAR(n)` half of [`checked`].
fn length_checked(
    value: Column,
    column: &StoreColumn,
    conf: &ResolutionConf,
) -> Result<Column, KrishivError> {
    let Some(declared) = column
        .char_varchar
        .as_deref()
        .filter(|_| !conf.char_varchar_as_string)
    else {
        return Ok(value);
    };
    Ok(match DeclaredType::parse(declared) {
        DeclaredType::Char(n) | DeclaredType::Varchar(n) => {
            leaf(value, n, false, &column.data_type)
        }
        DeclaredType::Other => value,
        nested => match nested_check(value, &nested, &column.data_type, 0) {
            Some(c) => c,
            None => {
                return Err(KrishivUnsupportedFeature {
                    feature: format!("writes to a column declared {declared}"),
                }
                .into());
            }
        },
    })
}

/// The check of one string of type `ty` (the value is already cast to the column's type): past the limit only
/// trailing spaces may be cut, else the write fails.
fn leaf(value: Column, n: i32, pad: bool, ty: &DataType) -> Column {
    // At the largest length no string can be longer (a value holds fewer than 2^31 characters).
    let Some(past) = n.checked_add(1) else {
        return value;
    };
    // The test runs on the value in `UTF8_BINARY`: only spaces may be cut, whatever the column's collation, and the
    // cut value below keeps the column's own. A value without a collation (always so below the 4.2 profile, which
    // refuses `COLLATE`) already compares as `UTF8_BINARY`, so only a collated one gets the explicit collation
    // (free at run time).
    let binary = if ty.contains_collation() {
        Column::new(Expr::new(ExprNode::Collate {
            expr: Arc::new(value.expr.clone()),
            collation: Collation::UTF8_BINARY,
            name: "UTF8_BINARY".to_owned(),
        }))
    } else {
        value.clone()
    };
    let tail = || call_function("substring", [binary.clone(), lit(past)]);
    let over = call_function("length", [tail()])
        .gt(lit(0))
        .and(call_function("trim", [tail()]).not_eq(lit("")));
    let cut = call_function("substring", [value, lit(1), lit(n)]);
    let stored = if pad {
        call_function("rpad", [cut, lit(n), lit(" ")])
    } else {
        cut
    };
    call_function(
        "if",
        [
            over,
            call_function("raise_error", [lit(format!("{TAG}{n}"))]),
            stored,
        ],
    )
}

/// `value` of type `ty` checked as `declared` says, recursively; `None` when `declared` does not follow `ty`.
/// `depth` names the lambda variables apart.
fn nested_check(
    value: Column,
    declared: &DeclaredType,
    ty: &DataType,
    depth: usize,
) -> Option<Column> {
    if !declared.is_limited() {
        return Some(value);
    }
    match (declared, ty) {
        (DeclaredType::Char(n), t) if t.is_string_type() => Some(leaf(value, *n, true, t)),
        (DeclaredType::Varchar(n), t) if t.is_string_type() => Some(leaf(value, *n, false, t)),
        (DeclaredType::Struct(fields), DataType::Struct(st))
            if fields.len() == st.fields().len() =>
        {
            let mut args = Vec::with_capacity(fields.len() * 2);
            for (d, f) in fields.iter().zip(st.fields().iter()) {
                args.push(lit(f.name()));
                args.push(nested_check(
                    value.clone().get_field(f.name()),
                    d,
                    f.data_type(),
                    depth,
                )?);
            }
            let is_null = call_function("isnull", [value]);
            let built = call_function("named_struct", args);
            Some(call_function(
                "if",
                [
                    is_null,
                    Column::new(Expr::literal(krishiv_plan::Literal::Null(Some(ty.clone())))),
                    built,
                ],
            ))
        }
        (DeclaredType::Array(e), DataType::Array(a)) => {
            array_check(value, e, a.element_type(), depth)
        }
        (DeclaredType::Map(k, v), DataType::Map(m)) => {
            let keys = array_check(
                call_function("map_keys", [value.clone()]),
                k,
                m.key_type(),
                depth,
            )?;
            let values = array_check(
                call_function("map_values", [value]),
                v,
                m.value_type(),
                depth,
            )?;
            Some(call_function("map_from_arrays", [keys, values]))
        }
        _ => None,
    }
}

/// `transform(arr, x -> <x checked>)`; `arr` itself when no element is limited.
fn array_check(
    arr: Column,
    declared: &DeclaredType,
    element: &DataType,
    depth: usize,
) -> Option<Column> {
    if !declared.is_limited() {
        return Some(arr);
    }
    let name = format!("__krishiv_x{depth}");
    let body = nested_check(col(&name), declared, element, depth + 1)?;
    let lambda = Column::new(Expr::lambda(vec![name], body.expr));
    Some(call_function("transform", [arr, lambda]))
}

/// The stored columns of a table or view made from a query: its output columns, each keeping the
/// `CHAR(n)` / `VARCHAR(n)` it was declared with and its comment (Spark carries both on the attribute); `nullable`
/// overrides the query's nullability (CTAS columns are nullable).
pub(crate) fn output_columns(a: &AnalyzedPlan, nullable: Option<bool>) -> Vec<StoreColumn> {
    a.output
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let mut column = StoreColumn::plain(
                c.name.clone(),
                krishiv_plan::without_generated_marker(&c.data_type),
                nullable.unwrap_or(c.nullable),
            );
            column.char_varchar = a.output_declared.get(i).cloned().flatten();
            column.comment = a.output_comments.get(i).cloned().flatten();
            column
        })
        .collect()
}

/// A table or view schema may not hold Spark's indeterminate string type
/// (`INDETERMINATE_COLLATION_IN_SCHEMA`).
///
/// # Errors
/// The class above, naming the columns. `a` itself when the schema is fine.
pub(crate) fn refuse_indeterminate_schema(a: &AnalyzedPlan) -> Result<&AnalyzedPlan, KrishivError> {
    // A map key of the indeterminate type is the map-key error, not the schema one (Spark's order).
    if a.output.iter().any(|c| {
        c.data_type.any_type(&|x| {
            matches!(x, krishiv_types::DataType::Map(m)
                if matches!(m.key_type(), krishiv_types::DataType::CollatedString(k) if k.is_indeterminate()))
        })
    }) {
        return Err(krishiv_common::error::UnsupportedFeatureCollationsInMapKeys {}.into());
    }
    let bad: Vec<String> = a
        .output
        .iter()
        .filter(|c| {
            c.data_type.any_type(
                &|x| matches!(x, krishiv_types::DataType::CollatedString(k) if k.is_indeterminate()),
            )
        })
        .map(|c| format!("`{}`", c.name))
        .collect();
    if bad.is_empty() {
        return Ok(a);
    }
    Err(krishiv_common::error::IndeterminateCollationInSchema {
        column_paths: bad.join(", "),
    }
    .into())
}

/// A failed check as `EXCEED_LIMIT_LENGTH` or `NOT_NULL_ASSERT_VIOLATION`; any other error as it is.
pub(crate) fn map_error(e: KrishivError) -> KrishivError {
    if e.error_class() != ErrorClass::UserRaisedException {
        return e;
    }
    let text = e.to_string();
    if let Some((_, rest)) = text.split_once(NOT_NULL_TAG) {
        // The name runs to the closing mark.
        let name = rest.split('\u{2}').next().unwrap_or(rest);
        return NotNullAssertViolation {
            walked_type_path: format!("\n{name}\n"),
        }
        .into();
    }
    match text.split_once(TAG).map(|(_, rest)| {
        rest.chars()
            .take_while(char::is_ascii_digit)
            .collect::<String>()
    }) {
        Some(limit) if !limit.is_empty() => ExceedLimitLength { limit }.into(),
        _ => e,
    }
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;

    use crate::Session;
    use crate::store::CatalogStore;

    fn run(s: &Session, sql: &str) -> Result<(), krishiv_common::error::KrishivError> {
        block_on(async { s.sql(sql).await?.collect().await }).map(|_| ())
    }

    /// A table whose `a` column is `NOT NULL` (the file-source tables the session makes are always nullable, so
    /// the flag is set on the stored entry, as a catalog that keeps it would).
    fn not_null_table(s: &Session) {
        run(s, "create table nn(a int, b varchar(2)) using parquet").unwrap();
        let store = &s.state.catalog.store;
        let current = store.table("default", "nn").unwrap();
        let mut changed = (*current).clone();
        changed.columns[0].nullable = false;
        store.replace_table_entry(&current, changed).unwrap();
    }

    /// The length check of a `CHAR` / `VARCHAR` write needs no `COLLATE` for a column without a collation, so a
    /// write runs on the profiles before 4.2, which refuse `COLLATE` (Spark 3.5.9 / 4.0.5 / 4.1.4 `charvarchar.sql`:
    /// `insert into char_tbl4 select c, c, v, c from str_view`); the over-long value still fails there.
    #[test]
    fn a_char_write_runs_on_a_profile_without_collations() {
        for profile in [
            krishiv_plan::analyzer::SparkProfile::V3_5,
            krishiv_plan::analyzer::SparkProfile::V4_0,
            krishiv_plan::analyzer::SparkProfile::V4_1,
        ] {
            let s = Session::builder().profile(profile).build().unwrap();
            run(
                &s,
                "create table c4(c7 char(7), v varchar(6), s string) using parquet",
            )
            .unwrap();
            run(
                &s,
                "insert into c4 values ('Net  ', 'Spa  ', 'x'), ('NetEase', 'Spark-', 'y')",
            )
            .unwrap();
            let rows = block_on(async { s.sql("select count(*) from c4").await?.collect().await })
                .unwrap();
            let n = rows[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .value(0);
            assert_eq!(n, 2, "{profile:?}");
            let e = run(&s, "insert into c4 values ('NetEase!', 'x', 'z')").unwrap_err();
            assert_eq!(e.error_class().name(), "EXCEED_LIMIT_LENGTH", "{profile:?}");
        }
        // A collated column keeps the explicit `UTF8_BINARY` test: under `UTF8_LCASE` only spaces may still be cut.
        let s = Session::new().unwrap();
        run(
            &s,
            "create table cl(v varchar(3) collate UTF8_LCASE) using parquet",
        )
        .unwrap();
        run(&s, "insert into cl values ('AbC  ')").unwrap();
        let e = run(&s, "insert into cl values ('abcd')").unwrap_err();
        assert_eq!(e.error_class().name(), "EXCEED_LIMIT_LENGTH");
    }

    /// Spark 4.2.0 `TableOutputResolver.checkNullability` wraps the value in `AssertNotNull(value, colPath)`, whose
    /// failure is `NOT_NULL_ASSERT_VIOLATION` with `walkedTypePath = colPath.mkString("\n", "\n", "\n")`
    /// (`AssertNotNull` and `QueryExecutionErrors.notNullAssertViolation` in `spark-catalyst_2.13-4.2.0.jar`).
    #[test]
    fn a_null_in_a_not_null_column_is_not_null_assert_violation() {
        let s = Session::new().unwrap();
        not_null_table(&s);
        for sql in [
            "insert into nn values (null, 'x')",
            "insert into nn select cast(null as int), 'x'",
        ] {
            let e = run(&s, sql).unwrap_err();
            assert_eq!(e.error_class().name(), "NOT_NULL_ASSERT_VIOLATION", "{sql}");
            assert_eq!(
                e.message_parameters()
                    .iter()
                    .find(|(k, _)| *k == "walkedTypePath")
                    .map(|(_, v)| v.clone()),
                Some("\na\n".to_owned()),
                "{sql}"
            );
        }
        // Nothing was written, and a value that is there passes (and the length check still runs on `b`).
        run(&s, "insert into nn values (1, 'x')").unwrap();
        let e = run(&s, "insert into nn values (2, 'xyz')").unwrap_err();
        assert_eq!(e.error_class().name(), "EXCEED_LIMIT_LENGTH");
    }

    /// `requiresNullChecks` is false under `spark.sql.storeAssignmentPolicy=LEGACY` (Spark 4.2.0
    /// `TableOutputResolver`), so no `AssertNotNull` is added and the NULL is written.
    #[test]
    fn the_not_null_check_is_skipped_under_the_legacy_store_assignment_policy() {
        let s = Session::new().unwrap();
        not_null_table(&s);
        run(&s, "set spark.sql.storeAssignmentPolicy=LEGACY").unwrap();
        run(&s, "insert into nn values (null, 'x')").unwrap();
        run(&s, "set spark.sql.storeAssignmentPolicy=ANSI").unwrap();
        let e = run(&s, "insert into nn values (null, 'x')").unwrap_err();
        assert_eq!(e.error_class().name(), "NOT_NULL_ASSERT_VIOLATION");
    }

    use krishiv_plan::analyzer::DeclaredType as D;

    #[test]
    fn declared_types_parse() {
        assert_eq!(D::parse("char(5)"), D::Char(5));
        assert_eq!(D::parse("VARCHAR(10)"), D::Varchar(10));
        assert_eq!(D::parse("string"), D::Other);
        assert_eq!(
            D::parse("array<varchar(2)>"),
            D::Array(Box::new(D::Varchar(2)))
        );
        assert_eq!(
            D::parse("map<char(1),struct<a:int,b:array<varchar(3)>,c:decimal(10,2)>>"),
            D::Map(
                Box::new(D::Char(1)),
                Box::new(D::Struct(vec![
                    D::Other,
                    D::Array(Box::new(D::Varchar(3))),
                    D::Other
                ]))
            )
        );
        assert!(!D::parse("array<int>").is_limited());
        assert!(D::parse("array<char(1)>").is_limited());
    }
}
