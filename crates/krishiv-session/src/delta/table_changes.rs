// SPDX-License-Identifier: Apache-2.0
//! delta-spark's SQL change-feed functions (P4-T026): `table_changes(name, start[, end])` and
//! `table_changes_by_path(path, start[, end])` (`DeltaTableValueFunctions`), rewritten before
//! Bind into the `readChangeFeed` read they stand for, so the read is bound and authorized as any
//! other: the path form is a Delta read of the path (`Select` on the path), the name form a read
//! of the table with the feed options (`Select` on the table; the session catalog gives such a
//! read the feed's columns, [`FeedReads`]).
//!
//! Arguments are literals: an `INT` or `BIGINT` one is a version, a string an instant (read later
//! as delta-spark reads `startingTimestamp`), a `TIMESTAMP` an instant cut to milliseconds as
//! delta-spark formats it; `NULL` is `DELTA_CDC_READ_NULL_RANGE_BOUNDARY`, any other literal type
//! `DELTA_UNSUPPORTED_EXPRESSION`. An argument that is no literal (Spark folds it) is refused by
//! name.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, PoisonError};

use krishiv_common::error::{
    DeltaCdcReadNullRangeBoundary, DeltaUnsupportedExpression, InternalError, KrishivError,
    KrishivUnsupportedFeature,
};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_delta::cdf::bounds::{
    ENDING_TIMESTAMP, ENDING_TIMESTAMP_MILLIS, ENDING_VERSION, STARTING_TIMESTAMP,
    STARTING_TIMESTAMP_MILLIS, STARTING_VERSION,
};
use krishiv_plan::{
    Expr, ExprNode, Literal, LogicalPlan, PlanNode, ReadSource, TABLE_FUNCTION_NAME_SEP,
    TypedLiteralKind,
};

use super::reads::reads_change_feed;

/// The option that asks a Delta read for its change data feed.
const READ_CHANGE_FEED: &str = "readChangeFeed";

/// Which of the two functions a call is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Form {
    Name,
    Path,
}

fn form_of(name: &str) -> Option<Form> {
    // A call qualified as a built-in (`system.builtin.table_changes`) is the same function.
    let last = name.rsplit(TABLE_FUNCTION_NAME_SEP).next().unwrap_or(name);
    if name.contains(TABLE_FUNCTION_NAME_SEP) {
        let parts: Vec<&str> = name.split(TABLE_FUNCTION_NAME_SEP).collect();
        let builtin = matches!(
            parts.as_slice(),
            [ns, _] if ns.eq_ignore_ascii_case("builtin")
        ) || matches!(
            parts.as_slice(),
            [cat, ns, _] if cat.eq_ignore_ascii_case("system") && ns.eq_ignore_ascii_case("builtin")
        );
        if !builtin {
            return None;
        }
    }
    if last.eq_ignore_ascii_case("table_changes") {
        Some(Form::Name)
    } else if last.eq_ignore_ascii_case("table_changes_by_path") {
        Some(Form::Path)
    } else {
        None
    }
}

/// One range argument, as an option value.
enum Bound {
    Version(String),
    /// An instant as text; `truncated` for a `TIMESTAMP` argument, which delta-spark formats as
    /// `yyyy-MM-dd HH:mm:ss.SSS` before reading it (the microseconds are cut).
    Timestamp {
        text: String,
        truncated: bool,
    },
}

/// The Scala `DataType` text delta-spark prints for the type of an argument it refuses.
fn refused_type(e: &Expr) -> Option<String> {
    Some(match &e.node {
        ExprNode::Literal(Literal::Boolean(_)) => "BooleanType".to_owned(),
        ExprNode::Literal(Literal::Byte(_)) => "ByteType".to_owned(),
        ExprNode::Literal(Literal::Short(_)) => "ShortType".to_owned(),
        ExprNode::Literal(Literal::Float(_)) => "FloatType".to_owned(),
        ExprNode::Literal(Literal::Double(_)) => "DoubleType".to_owned(),
        ExprNode::Literal(Literal::Decimal { data_type, .. }) => format!(
            "DecimalType({},{})",
            data_type.precision(),
            data_type.scale()
        ),
        ExprNode::Literal(Literal::Binary(_)) => "BinaryType".to_owned(),
        ExprNode::Literal(Literal::Date(_))
        | ExprNode::TypedLiteral {
            kind: TypedLiteralKind::Date,
            ..
        } => "DateType".to_owned(),
        ExprNode::Literal(Literal::TimestampNtz(_))
        | ExprNode::TypedLiteral {
            kind: TypedLiteralKind::TimestampNtz,
            ..
        } => "TimestampNTZType".to_owned(),
        ExprNode::Literal(Literal::Integer(_)) => "IntegerType".to_owned(),
        ExprNode::Literal(Literal::Long(_)) => "LongType".to_owned(),
        _ => return None,
    })
}

fn unsupported_expression(expr_type: String, caused_by: &str, supported: &str) -> KrishivError {
    DeltaUnsupportedExpression {
        exp_type: expr_type,
        caused_by: caused_by.to_owned(),
        supported_types: supported.to_owned(),
    }
    .into()
}

/// `micros` since the epoch as `yyyy-MM-dd HH:mm:ss.ffffffZ` (UTC), for Spark's string cast.
fn utc_text(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000);
    let days = secs.div_euclid(86_400);
    let tod = secs.rem_euclid(86_400);
    // Civil date from days since 1970-01-01 (Hinnant).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{frac:06}Z",
        tod / 3600,
        tod % 3600 / 60,
        tod % 60
    )
}

/// `e` as the range argument `position` (`starting` / `ending`) is.
///
/// # Errors
/// `DELTA_CDC_READ_NULL_RANGE_BOUNDARY` for `NULL`, `DELTA_UNSUPPORTED_EXPRESSION` for a type
/// delta-spark refuses, `KRISHIV_UNSUPPORTED_FEATURE` for an argument that is no literal
/// (Spark folds those; not read here).
fn bound(
    e: &Expr,
    position: &str,
    parser: &krishiv_sql::ParserOptions,
) -> Result<Bound, KrishivError> {
    let caused_by = format!("{position} option");
    Ok(match &e.node {
        ExprNode::Literal(Literal::Null(_)) => {
            return Err(DeltaCdcReadNullRangeBoundary {}.into());
        }
        ExprNode::Literal(Literal::Integer(v)) => Bound::Version(v.to_string()),
        ExprNode::Literal(Literal::Long(v)) => Bound::Version(v.to_string()),
        ExprNode::Literal(Literal::String(s)) => Bound::Timestamp {
            text: s.clone(),
            truncated: false,
        },
        ExprNode::Literal(Literal::Timestamp(micros)) => Bound::Timestamp {
            text: utc_text(*micros),
            truncated: true,
        },
        // Under `spark.sql.timestampType = TIMESTAMP_NTZ` a bare `TIMESTAMP` literal is the
        // no-zone type, which delta-spark refuses.
        ExprNode::TypedLiteral {
            kind: TypedLiteralKind::Timestamp,
            ..
        } if parser.timestamp_ntz => {
            return Err(unsupported_expression(
                "TimestampNTZType".to_owned(),
                &caused_by,
                "IntegerType,LongType,StringType,TimestampType",
            ));
        }
        ExprNode::TypedLiteral {
            kind: TypedLiteralKind::Timestamp | TypedLiteralKind::TimestampLtz,
            value,
        } => {
            // Spark's literal reads these words as the instant they name (the clock, the
            // session zone): refused by name rather than read as text.
            let word = value.trim().to_ascii_lowercase();
            if ["epoch", "now", "today", "yesterday", "tomorrow"].contains(&word.as_str()) {
                return Err(KrishivUnsupportedFeature {
                    feature: format!(
                        "a table_changes {position} argument TIMESTAMP '{word}' (the special \
                         values epoch, now, today, yesterday and tomorrow)"
                    ),
                }
                .into());
            }
            Bound::Timestamp {
                text: value.clone(),
                truncated: true,
            }
        }
        _ => {
            return Err(match refused_type(e) {
                Some(t) => unsupported_expression(
                    t,
                    &caused_by,
                    "IntegerType,LongType,StringType,TimestampType",
                ),
                None => KrishivUnsupportedFeature {
                    feature: format!(
                        "a table_changes {position} argument that is not a literal of a type \
                         the function reads"
                    ),
                }
                .into(),
            });
        }
    })
}

/// The read a call stands for.
fn rewrite(
    form: Form,
    args: &[Arc<Expr>],
    parser: &krishiv_sql::ParserOptions,
) -> Result<ReadSource, KrishivError> {
    if !(2..=3).contains(&args.len()) {
        // delta-spark looks up an error class Spark does not have (golden `no-args`).
        return Err(InternalError {
            message: "Cannot find main error class 'INCORRECT_NUMBER_OF_ARGUMENTS'".to_owned(),
        }
        .into());
    }
    let target = match &args[0].node {
        ExprNode::Literal(Literal::String(s)) => s.clone(),
        ExprNode::Literal(Literal::Null(_)) => {
            return Err(KrishivUnsupportedFeature {
                feature: "a NULL table in table_changes".to_owned(),
            }
            .into());
        }
        _ => {
            let what = match form {
                Form::Name => "table name",
                Form::Path => "table path",
            };
            let supported = "StringType literal";
            let e = &args[0];
            return Err(match refused_type(e) {
                Some(t) => unsupported_expression(t, what, supported),
                None => KrishivUnsupportedFeature {
                    feature: format!("a table_changes {what} that is not a string literal"),
                }
                .into(),
            });
        }
    };
    let mut options = BTreeMap::new();
    options.insert(
        READ_CHANGE_FEED.to_owned(),
        OptionValue::from_user(READ_CHANGE_FEED, "true"),
    );
    for (arg, (version, timestamp, position)) in args[1..].iter().zip([
        (STARTING_VERSION, STARTING_TIMESTAMP, "starting"),
        (ENDING_VERSION, ENDING_TIMESTAMP, "ending"),
    ]) {
        let (key, value) = match bound(arg, position, parser)? {
            Bound::Version(v) => (version, v),
            Bound::Timestamp { text, truncated } => {
                if truncated {
                    let marker = if position == "starting" {
                        STARTING_TIMESTAMP_MILLIS
                    } else {
                        ENDING_TIMESTAMP_MILLIS
                    };
                    options.insert(marker.to_owned(), OptionValue::from_user(marker, "true"));
                }
                (timestamp, text)
            }
        };
        options.insert(key.to_owned(), OptionValue::from_user(key, value));
    }
    Ok(match form {
        Form::Path => ReadSource::files(
            super::DELTA,
            vec![OptionValue::from_user("path", target)],
            options,
        ),
        Form::Name => {
            let parts = krishiv_sql::parse_multipart_identifier(&target, parser)
                .map_err(|e| e.error)?
                .parts
                .into_iter()
                .map(|p| p.value)
                .collect();
            ReadSource::Table {
                name: parts,
                options,
                time_travel: None,
            }
        }
    })
}

/// `plan` with every `table_changes` / `table_changes_by_path` call over literals replaced by
/// the `readChangeFeed` read it stands for, in subquery expressions too. Also checks the
/// range options of a SQL ``delta.`path` `` read (a V2 relation in delta-spark, so both starting
/// keys, or both ending keys, are `DELTA_MULTIPLE_CDC_BOUNDARY` there as for a catalog table).
///
/// Run on the query and on the text of each view it reads (a view's calls are rewritten before
/// they are qualified).
///
/// # Errors
/// `DELTA_CDC_READ_NULL_RANGE_BOUNDARY`, delta-spark's `INTERNAL_ERROR` for a wrong argument
/// count, a name that does not parse, `DELTA_MULTIPLE_CDC_BOUNDARY`.
pub(crate) fn rewrite_calls(
    plan: &Arc<LogicalPlan>,
    parser: &krishiv_sql::ParserOptions,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    if !needs_rewrite(plan) {
        return Ok(Arc::clone(plan));
    }
    rewrite_in(Arc::clone(plan), parser)
}

/// Whether `node` is a SQL ``delta.`path` `` read of a change feed (written in SQL, so it has a
/// SQL span; a `DataFrame` read has only a plan id and takes the version over the timestamp).
fn is_sql_feed_path(node: &LogicalPlan) -> bool {
    node.origin.sql.is_some()
        && matches!(&node.node, PlanNode::Read(ReadSource::Files { format, options, .. })
            if format.eq_ignore_ascii_case(super::DELTA)
                && reads_change_feed(options).unwrap_or(false))
}

fn rewrite_in(
    plan: Arc<LogicalPlan>,
    parser: &krishiv_sql::ParserOptions,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    plan.transform_down(&mut |p: Arc<LogicalPlan>| {
        let p = match &p.node {
            PlanNode::TableFunction { name, args } if form_of(name).is_some() => {
                let form = form_of(name).unwrap_or(Form::Name);
                let source = rewrite(form, args, parser)?;
                Arc::new(LogicalPlan::new(PlanNode::Read(source)).with_origin(p.origin))
            }
            PlanNode::Read(ReadSource::Files { options, .. }) if is_sql_feed_path(&p) => {
                let has = |k: &str| options.keys().any(|o| o.eq_ignore_ascii_case(k));
                krishiv_connectors_delta::cdf::bounds::ChangeRange::check_single_bounds(has)?;
                p
            }
            _ => p,
        };
        p.map_expressions(|e| in_expr(e, parser))
    })
}

fn in_expr(e: Arc<Expr>, parser: &krishiv_sql::ParserOptions) -> Result<Arc<Expr>, KrishivError> {
    let e = e.map_children(|c| in_expr(c, parser))?;
    if let ExprNode::Subquery { kind, plan } = &e.node {
        let replaced = rewrite_in(Arc::clone(plan), parser)?;
        if !Arc::ptr_eq(&replaced, plan) {
            return Ok(Arc::new(Expr {
                node: ExprNode::Subquery {
                    kind: kind.clone(),
                    plan: replaced,
                },
                origin: e.origin,
            }));
        }
    }
    Ok(e)
}

/// Whether `plan` (subqueries included) holds a call of either function or a SQL path feed
/// read (a cheap check before a rebuild).
fn needs_rewrite(plan: &Arc<LogicalPlan>) -> bool {
    let mut found = false;
    walk(
        plan,
        false,
        &mut Vec::new(),
        &mut HashSet::new(),
        &mut |p, _| {
            if let PlanNode::TableFunction { name, .. } = &p.node
                && form_of(name).is_some()
            {
                found = true;
            }
            if is_sql_feed_path(p) {
                found = true;
            }
        },
    );
    found
}

/// The plans of the subqueries inside `e` (each shared expression node once).
fn subquery_plans(e: &Arc<Expr>, out: &mut Vec<Arc<LogicalPlan>>) {
    let mut stack = vec![Arc::clone(e)];
    let mut seen = HashSet::new();
    while let Some(x) = stack.pop() {
        if !seen.insert(Arc::as_ptr(&x)) {
            continue;
        }
        if let ExprNode::Subquery { plan, .. } = &x.node {
            out.push(Arc::clone(plan));
        }
        x.for_each_child(&mut |c| stack.push(Arc::clone(c)));
    }
}

/// A `WITH` name as analysis compares it.
fn fold(name: &str, case_sensitive: bool) -> String {
    if case_sensitive {
        name.to_owned()
    } else {
        name.to_lowercase()
    }
}

/// Calls `f` on every relation of `plan` and of the subquery plans in its expressions, with the
/// `WITH` names in scope there (lower case): a definition sees the ones before it, the main
/// query all of them.
fn walk(
    plan: &Arc<LogicalPlan>,
    case_sensitive: bool,
    scope: &mut Vec<String>,
    seen: &mut HashSet<(usize, Vec<String>)>,
    f: &mut impl FnMut(&Arc<LogicalPlan>, &[String]),
) {
    if !seen.insert((Arc::as_ptr(plan).addr(), scope.clone())) {
        return;
    }
    if let PlanNode::WithCte { input, ctes } = &plan.node {
        let before = scope.len();
        for c in ctes {
            walk(&c.plan, case_sensitive, scope, seen, f);
            scope.push(fold(&c.name, case_sensitive));
        }
        walk(input, case_sensitive, scope, seen, f);
        scope.truncate(before);
        return;
    }
    f(plan, scope);
    let mut subqueries = Vec::new();
    plan.for_each_expr(&mut |e| subquery_plans(e, &mut subqueries));
    for q in &subqueries {
        walk(q, case_sensitive, scope, seen, f);
    }
    let mut children = Vec::new();
    plan.for_each_child(&mut |c| children.push(Arc::clone(c)));
    for c in &children {
        walk(c, case_sensitive, scope, seen, f);
    }
}

/// The key of a table name read: its last two parts in lower case (`ns.table`), or the one part
/// of a bare name. Two names with the same last part but only one of them bare may be one table
/// (the bare one resolves in the current namespace), so such a pair is refused when a feed is
/// involved.
fn feed_name(parts: &[String]) -> Option<(String, bool, String)> {
    let last = krishiv_types::fold_name(parts.last()?);
    match parts.len() {
        0 => None,
        1 => Some((last.clone(), true, last)),
        n => Some((
            format!("{}.{last}", krishiv_types::fold_name(&parts[n - 2])),
            false,
            last,
        )),
    }
}

/// The catalog tables a query reads as change feeds, by table name in lower case (qualified by
/// its namespace when the query wrote one), with the read's options:
/// [`crate::catalog::QueryCatalog`] gives such a table the feed's columns.
#[derive(Debug, Default)]
pub(crate) struct FeedReads(std::sync::Mutex<HashMap<String, BTreeMap<String, OptionValue>>>);

impl FeedReads {
    /// Records the change-feed table reads of `plan` (after view expansion). A table read both
    /// as a feed and as a table, or as two different feeds, in one query is refused by name:
    /// the catalog binds one set of columns per table.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for those queries; a `readChangeFeed` value that is not a
    /// boolean.
    pub(crate) fn record(
        &self,
        plan: &Arc<LogicalPlan>,
        case_sensitive: bool,
    ) -> Result<(), KrishivError> {
        let mut feeds: HashMap<String, BTreeMap<String, OptionValue>> = HashMap::new();
        // (key, bare, last part) of every table read that is no feed.
        let mut plain: Vec<(String, bool, String)> = Vec::new();
        // Ordered, so a query with several conflicts always names the same table.
        let mut lasts: BTreeMap<String, (bool, String)> = BTreeMap::new();
        let mut failure = None;
        walk(
            plan,
            case_sensitive,
            &mut Vec::new(),
            &mut HashSet::new(),
            &mut |p, scope| {
                if let PlanNode::Read(ReadSource::Table { name, options, .. }) = &p.node
                // A bare name a `WITH` in scope defines is that definition, no table.
                && !(name.len() == 1 && scope.contains(&fold(&name[0], case_sensitive)))
                && let Some((key, bare, last)) = feed_name(name)
                {
                    match reads_change_feed(options) {
                        Ok(true) => {
                            if let Some(old) = feeds.insert(key.clone(), options.clone())
                                && old != *options
                            {
                                failure.get_or_insert_with(|| twice(&key));
                            }
                            lasts.insert(key, (bare, last));
                        }
                        Ok(false) => plain.push((key, bare, last)),
                        Err(e) => {
                            failure.get_or_insert(e);
                        }
                    }
                }
            },
        );
        if let Some(e) = failure {
            return Err(e);
        }
        // The same name, or the same last part when either is bare, may be one table.
        let same = |a: &(String, bool, String), b: &(String, bool, String)| {
            a.0 == b.0 || (a.2 == b.2 && (a.1 || b.1))
        };
        let feed_names: Vec<(String, bool, String)> = lasts
            .iter()
            .map(|(k, (bare, last))| (k.clone(), *bare, last.clone()))
            .collect();
        for f in &feed_names {
            if let Some(p) = plain.iter().find(|p| same(f, p)) {
                return Err(twice(&p.0));
            }
            if let Some(o) = feed_names.iter().find(|o| o.0 != f.0 && same(f, o)) {
                return Err(twice(&o.0));
            }
        }
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = feeds;
        Ok(())
    }

    /// The feed options the query reads the table `namespace`.`name` with, if it reads it as a
    /// feed (written qualified, or bare).
    pub(crate) fn options(
        &self,
        namespace: Option<&str>,
        name: &str,
    ) -> Option<BTreeMap<String, OptionValue>> {
        let feeds = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let name = krishiv_types::fold_name(name);
        namespace
            .and_then(|ns| feeds.get(&format!("{}.{name}", krishiv_types::fold_name(ns))))
            .or_else(|| feeds.get(&name))
            .cloned()
    }
}

pub(super) fn twice(name: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!(
            "reading the table {name} as a change feed and again (as a table or another range) \
             in one query"
        ),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::utc_text;

    /// A `TIMESTAMP` argument held as microseconds is written as UTC text, on both sides of
    /// the epoch and across a leap day.
    #[test]
    fn utc_text_writes_the_instant() {
        assert_eq!(utc_text(0), "1970-01-01 00:00:00.000000Z");
        assert_eq!(utc_text(-1), "1969-12-31 23:59:59.999999Z");
        assert_eq!(utc_text(951_827_696_123_456), "2000-02-29 12:34:56.123456Z");
    }
}
