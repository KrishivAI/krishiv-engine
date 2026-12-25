// SPDX-License-Identifier: Apache-2.0
//! Column builders, as PySpark's `pyspark.sql.functions`. Functions resolve
//! by name in the session's function registry when a query is analyzed.

use krishiv_plan::{Expr, ExprNode, Literal, Star};

use crate::Column;

mod args;
#[cfg(test)]
mod conformance;
mod generated;
mod lambda;

pub use args::{BoolOrColumn, IntOrColumn, NumberOrColumn};
pub use generated::*;
pub use lambda::*;

/// The column named `name` (`a`, `t.a`, `` `a.b` ``, `*`, `t.*`).
///
/// ```
/// use krishiv_session::functions::col;
/// let a = col("a");
/// let all = col("*");
/// ```
#[must_use]
pub fn col(name: &str) -> Column {
    Column::named(name, None)
}

/// Parses `text` as a SQL expression (`F.expr`) with the default parser
/// options and lowers it as `Session::sql` lowers `SELECT` items, so it
/// resolves against a DataFrame's columns in the analyzer (`*` stays a
/// star, as in a `SELECT` list; an alias stays, as in Spark's
/// `parseExpression`).
///
/// ```
/// use krishiv_session::functions::expr;
/// let total = expr("price * qty").unwrap();
/// let cheap = expr("price < 10").unwrap();
/// ```
///
/// # Errors
/// Spark's parse errors (`PARSE_SYNTAX_ERROR`, ...); lowering errors for
/// constructs the IR lacks (`KRISHIV_UNSUPPORTED_FEATURE`).
pub fn expr(text: &str) -> Result<Column, krishiv_common::error::KrishivError> {
    let lowered = krishiv_sql::parse_and_lower_named_expression(
        text,
        &krishiv_sql::ParserOptions::default(),
        krishiv_plan::SourceId(0),
    )
    .map_err(|e| e.error)?;
    Ok(Column::new((*lowered).clone()))
}

/// [`expr`] under a statement's parser options, for text a statement wrote (a `MERGE` clause or
/// `ON` condition read again): `"x"` stays an identifier under `doubleQuotedIdentifiers`.
/// The text is a piece of the statement, so its offsets are not the statement's: it is read
/// under [`DF_SOURCE`](crate::run_site::DF_SOURCE), as a DataFrame expression string is, and an
/// error in it carries no query-context fragment cut from the statement at the wrong place.
pub(crate) fn expr_with(
    text: &str,
    options: &krishiv_sql::ParserOptions,
) -> Result<Column, krishiv_common::error::KrishivError> {
    let lowered =
        krishiv_sql::parse_and_lower_named_expression(text, options, crate::run_site::DF_SOURCE)
            .map_err(|e| e.error)?;
    Ok(Column::new((*lowered).clone()))
}

/// A literal value.
///
/// ```
/// use krishiv_session::functions::lit;
/// let (one, pi, yes, text) = (lit(1), lit(3.14), lit(true), lit("x"));
/// ```
#[must_use]
pub fn lit(value: impl IntoLiteral) -> Column {
    Column::new(Expr::literal(value.into_literal()))
}

/// A `MAP<STRING, STRING>` literal, from its entries in order: the JSON
/// options of one call, as the Python wrappers build them.
///
/// ```
/// use krishiv_session::functions::map_literal;
/// let options = map_literal(vec![("mode".to_owned(), "FAILFAST".to_owned())]);
/// let shown = format!("{options:?}");
/// assert!(shown.contains("Map"), "{shown}");
/// assert!(shown.contains("mode"), "{shown}");
/// assert!(shown.contains("FAILFAST"), "{shown}");
/// ```
#[must_use]
pub fn map_literal(pairs: Vec<(String, String)>) -> Column {
    Column::new(Expr::literal(Literal::Map(pairs)))
}

/// The lambda `params -> body` of a higher-order function call (`transform`, `filter`,
/// `aggregate`, ...). The body refers to a parameter through `col(name)`, as the SQL form
/// `x -> x + 1` does; the analyzer binds the names when the call is resolved.
///
/// ```
/// use krishiv_session::functions::{call_function, col, lambda, lit};
/// let plus_one = lambda(["x"], col("x") + lit(1));
/// let call = call_function("transform", [col("xs"), plus_one]);
/// ```
#[must_use]
pub fn lambda<S: Into<String>>(params: impl IntoIterator<Item = S>, body: Column) -> Column {
    Column::new(Expr::lambda(
        params.into_iter().map(Into::into).collect(),
        body.expr,
    ))
}

/// Starts a `CASE WHEN`: `value` where `condition` is true, as PySpark's `functions.when`.
/// More branches come from [`Column::when`], the default from [`Column::otherwise`].
///
/// ```
/// use krishiv_session::functions::{col, lit, when};
/// let size = when(col("a").gt(lit(10)), lit("big")).otherwise(lit("small"))?;
/// # Ok::<(), krishiv_common::error::KrishivError>(())
/// ```
#[must_use]
pub fn when(condition: Column, value: Column) -> Column {
    Column::function("when", vec![condition, value], false)
}

/// The untyped `NULL` literal (`lit(None)` in PySpark; Spark's `void` type).
///
/// ```
/// use krishiv_session::functions::lit_null;
/// let nothing = lit_null();
/// ```
#[must_use]
pub fn lit_null() -> Column {
    Column::new(Expr::literal(Literal::Null(None)))
}

/// Values [`lit`] accepts, with the Spark type each becomes.
pub trait IntoLiteral {
    /// The literal.
    fn into_literal(self) -> Literal;
}

macro_rules! into_literal {
    ($($t:ty => $variant:ident),* $(,)?) => {
        $(impl IntoLiteral for $t {
            fn into_literal(self) -> Literal {
                Literal::$variant(self)
            }
        })*
    };
}

into_literal!(
    bool => Boolean,
    i8 => Byte,
    i16 => Short,
    i32 => Integer,
    i64 => Long,
    f32 => Float,
    f64 => Double,
    String => String,
);

/// A literal already built: a `DATE`, `TIMESTAMP`, `DECIMAL`, `BINARY` or interval
/// value, as the Python `lit` builds them from `datetime`, `Decimal`, `bytes` and
/// `timedelta`.
///
/// ```
/// use krishiv_plan::Literal;
/// use krishiv_session::functions::lit;
/// let new_year = lit(Literal::Date(19_723));
/// ```
impl IntoLiteral for Literal {
    fn into_literal(self) -> Literal {
        self
    }
}

impl IntoLiteral for &str {
    fn into_literal(self) -> Literal {
        Literal::String(self.to_owned())
    }
}

/// Numbers and booleans convert into a [`Column`] directly
/// (`col("a") + 1`); a `&str` converts into a column name instead.
macro_rules! into_column {
    ($($t:ty),*) => {
        $(impl From<$t> for Column {
            fn from(value: $t) -> Self {
                lit(value)
            }
        })*
    };
}

into_column!(bool, i8, i16, i32, i64, f32, f64);

/// A call of the function `name` (Spark's `call_function`).
///
/// ```
/// use krishiv_session::functions::{call_function, col};
/// let c = call_function("upper", [col("name")]);
/// ```
#[must_use]
pub fn call_function(name: &str, args: impl IntoIterator<Item = Column>) -> Column {
    Column::function(name, args.into_iter().collect(), false)
}

/// A call of the UDF `name` registered on the session (Spark's `call_udf`).
///
/// It resolves through the same search path as [`call_function`] and SQL:
/// a built-in of the same name wins, and `system.session.<name>` reaches
/// the UDF only (see `Session::register_udf`).
///
/// ```
/// use krishiv_session::functions::{call_udf, col};
/// let c = call_udf("add_one", [col("id")]);
/// ```
#[must_use]
pub fn call_udf(name: &str, args: impl IntoIterator<Item = Column>) -> Column {
    call_function(name, args)
}

/// A call of an unregistered Python UDF (a DataFrame-side `udf(...)`):
/// `def` at `version` (top bit set), shown as
/// `def.name(args)` and resolvable only through this call, never by name
/// from SQL. The runtime the session holds must know `(def.name, version)`.
///
/// ```
/// use krishiv_plan::PythonEvalType;
/// use krishiv_session::PythonUdfDef;
/// use krishiv_session::functions::{col, python_udf_call};
/// let def = PythonUdfDef {
///     name: "<lambda>".to_owned(),
///     eval_type: PythonEvalType::ArrowBatched,
///     return_type: krishiv_types::DataType::Long,
///     deterministic: true,
///     thread_safe: true,
/// };
/// let c = python_udf_call(&def, 0x8000_0001, [col("id")])?;
/// # Ok::<(), krishiv_common::error::KrishivError>(())
/// ```
///
/// # Errors
/// `KRISHIV_INTERNAL_ERROR` when `version` lacks the top bit or the name
/// holds a NUL.
pub fn python_udf_call(
    def: &crate::PythonUdfDef,
    version: u32,
    args: impl IntoIterator<Item = Column>,
) -> Result<Column, krishiv_common::error::KrishivError> {
    python_udf_call_named(def, version, args.into_iter().map(|c| (None, c)))
}

/// [`python_udf_call`] with an optional name per argument, as Python's
/// `f(col("a"), b=col("b"))`: positional arguments (`None`) come first.
///
/// ```
/// use krishiv_plan::PythonEvalType;
/// use krishiv_session::PythonUdfDef;
/// use krishiv_session::functions::{col, python_udf_call_named};
/// let def = PythonUdfDef {
///     name: "f".to_owned(),
///     eval_type: PythonEvalType::ArrowBatched,
///     return_type: krishiv_types::DataType::Long,
///     deterministic: true,
///     thread_safe: true,
/// };
/// let args = [(None, col("a")), (Some("b".to_owned()), col("b"))];
/// let c = python_udf_call_named(&def, 0x8000_0001, args)?;
/// # Ok::<(), krishiv_common::error::KrishivError>(())
/// ```
///
/// # Errors
/// As [`python_udf_call`]. Analysis refuses names the UDF kind or the Spark
/// version does not take.
pub fn python_udf_call_named(
    def: &crate::PythonUdfDef,
    version: u32,
    args: impl IntoIterator<Item = (Option<String>, Column)>,
) -> Result<Column, krishiv_common::error::KrishivError> {
    let name = crate::python_udfs::anonymous_call_name(def, version)?;
    let (names, args): (Vec<_>, Vec<_>) = args.into_iter().unzip();
    let names = if names.iter().any(Option::is_some) {
        names
    } else {
        Vec::new()
    };
    Ok(Column::qualified_function(
        vec!["session".to_owned()],
        name,
        names,
        args,
    ))
}

/// `sum(c)`.
///
/// ```
/// use krishiv_session::functions::{col, sum};
/// let c = sum(col("x"));
/// ```
#[must_use]
pub fn sum(c: Column) -> Column {
    call_function("sum", [c])
}

/// `avg(c)`.
///
/// ```
/// use krishiv_session::functions::{avg, col};
/// let c = avg(col("x"));
/// ```
#[must_use]
pub fn avg(c: Column) -> Column {
    call_function("avg", [c])
}

/// `min(c)`.
///
/// ```
/// use krishiv_session::functions::{col, min};
/// let c = min(col("x"));
/// ```
#[must_use]
pub fn min(c: Column) -> Column {
    call_function("min", [c])
}

/// `max(c)`.
///
/// ```
/// use krishiv_session::functions::{col, max};
/// let c = max(col("x"));
/// ```
#[must_use]
pub fn max(c: Column) -> Column {
    call_function("max", [c])
}

/// `count(c)`; `count(col("*"))` counts rows.
///
/// ```
/// use krishiv_session::functions::{col, count};
/// let rows = count(col("*"));
/// ```
#[must_use]
pub fn count(c: Column) -> Column {
    call_function("count", [c])
}

/// `count(*)`.
///
/// ```
/// use krishiv_session::functions::count_star;
/// let rows = count_star();
/// ```
#[must_use]
pub fn count_star() -> Column {
    let star = Column::new(Expr::new(ExprNode::Star(Star {
        regex: None,
        replace: Vec::new(),
        position: None,
        qualifier: Vec::new(),
        except: Vec::new(),
        plan_id: None,
    })));
    call_function("count", [star])
}

/// `count(DISTINCT cols)`.
///
/// ```
/// use krishiv_session::functions::{col, count_distinct};
/// let c = count_distinct([col("a"), col("b")]);
/// ```
#[must_use]
pub fn count_distinct(cols: impl IntoIterator<Item = Column>) -> Column {
    Column::function("count", cols.into_iter().collect(), true)
}

/// A `DISTINCT` call of the aggregate `name`, `name(DISTINCT args)` (PySpark's `sum_distinct` and the like).
///
/// ```
/// use krishiv_session::functions::{call_distinct_function, col};
/// let c = call_distinct_function("sum", [col("n")]);
/// ```
#[must_use]
pub fn call_distinct_function(name: &str, args: impl IntoIterator<Item = Column>) -> Column {
    Column::function(name, args.into_iter().collect(), true)
}

/// `coalesce(cols)`: the first non-null value.
///
/// ```
/// use krishiv_session::functions::{coalesce, col, lit};
/// let c = coalesce([col("a"), lit(0)]);
/// ```
#[must_use]
pub fn coalesce(cols: impl IntoIterator<Item = Column>) -> Column {
    call_function("coalesce", cols)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lit_null_is_the_untyped_null_literal() {
        let null = lit_null();
        assert_eq!(
            format!("{null:?}"),
            format!("{:?}", Column::new(Expr::literal(Literal::Null(None))))
        );
    }
}
