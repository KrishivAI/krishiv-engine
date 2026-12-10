// SPDX-License-Identifier: Apache-2.0
//! delta-spark's SQL change-feed functions (P4-T026): `table_changes(name, start[, end])` and
//! `table_changes_by_path(path, start[, end])` (`DeltaTableValueFunctions`), rewritten before
//! Bind into the `readChangeFeed` read they stand for, so the read is bound and authorized as any
//! other: the path form is a Delta read of the path (`Select` on the path), the name form a read
//! of the table with the feed options (`Select` on the table; the session catalog gives such a
//! read the feed's columns, [`FeedReads`]).
//!
//! Arguments are literals: an integral one is a version, a string or a typed datetime literal an
//! instant (read later as delta-spark reads `startingTimestamp`), `NULL` is
//! `DELTA_CDC_READ_NULL_RANGE_BOUNDARY`. Any other argument (an expression Spark folds) leaves the
//! call as it is, refused by the analyzer as an unknown table function.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, PoisonError};

use krishiv_common::error::{
    DeltaCdcReadNullRangeBoundary, InternalError, KrishivError, KrishivUnsupportedFeature,
};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_delta::cdf::bounds::{
    ENDING_TIMESTAMP, ENDING_VERSION, STARTING_TIMESTAMP, STARTING_VERSION,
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
    Timestamp(String),
}

/// `e` as a range argument: `Ok(None)` when it is no literal this rewrite reads.
fn bound(e: &Expr) -> Result<Option<Bound>, KrishivError> {
    Ok(match &e.node {
        ExprNode::Literal(Literal::Null(_)) => {
            return Err(DeltaCdcReadNullRangeBoundary {}.into());
        }
        ExprNode::Literal(Literal::Byte(v)) => Some(Bound::Version(v.to_string())),
        ExprNode::Literal(Literal::Short(v)) => Some(Bound::Version(v.to_string())),
        ExprNode::Literal(Literal::Integer(v)) => Some(Bound::Version(v.to_string())),
        ExprNode::Literal(Literal::Long(v)) => Some(Bound::Version(v.to_string())),
        ExprNode::Literal(Literal::String(s)) => Some(Bound::Timestamp(s.clone())),
        ExprNode::TypedLiteral {
            kind:
                TypedLiteralKind::Timestamp
                | TypedLiteralKind::TimestampNtz
                | TypedLiteralKind::TimestampLtz
                | TypedLiteralKind::Date,
            value,
        } => Some(Bound::Timestamp(value.clone())),
        _ => None,
    })
}

/// The read a call stands for, or `Ok(None)` to leave it.
fn rewrite(
    form: Form,
    args: &[Arc<Expr>],
    parser: &krishiv_sql::ParserOptions,
) -> Result<Option<ReadSource>, KrishivError> {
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
        _ => return Ok(None),
    };
    let mut options = BTreeMap::new();
    options.insert(
        READ_CHANGE_FEED.to_owned(),
        OptionValue::from_user(READ_CHANGE_FEED, "true"),
    );
    for (arg, (version, timestamp)) in args[1..].iter().zip([
        (STARTING_VERSION, STARTING_TIMESTAMP),
        (ENDING_VERSION, ENDING_TIMESTAMP),
    ]) {
        let (key, value) = match bound(arg)? {
            Some(Bound::Version(v)) => (version, v),
            Some(Bound::Timestamp(t)) => (timestamp, t),
            None => return Ok(None),
        };
        options.insert(key.to_owned(), OptionValue::from_user(key, value));
    }
    Ok(Some(match form {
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
            }
        }
    }))
}

/// `plan` with every `table_changes` / `table_changes_by_path` call over literals replaced by
/// the `readChangeFeed` read it stands for (relations only: a call inside a subquery
/// expression stays).
///
/// # Errors
/// `DELTA_CDC_READ_NULL_RANGE_BOUNDARY`, delta-spark's `INTERNAL_ERROR` for a wrong argument
/// count, a name that does not parse.
pub(crate) fn rewrite_calls(
    plan: &Arc<LogicalPlan>,
    parser: &krishiv_sql::ParserOptions,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    if !mentions_calls(plan) {
        return Ok(Arc::clone(plan));
    }
    Arc::clone(plan).transform_down(&mut |p: Arc<LogicalPlan>| {
        let PlanNode::TableFunction { name, args } = &p.node else {
            return Ok(p);
        };
        let Some(form) = form_of(name) else {
            return Ok(p);
        };
        match rewrite(form, args, parser)? {
            Some(source) => Ok(Arc::new(
                LogicalPlan::new(PlanNode::Read(source)).with_origin(p.origin),
            )),
            None => Ok(p),
        }
    })
}

/// Whether `plan` holds a call of either function (a cheap check before a rebuild).
fn mentions_calls(plan: &Arc<LogicalPlan>) -> bool {
    let mut found = false;
    let _ = Arc::clone(plan).transform_down(&mut |p: Arc<LogicalPlan>| {
        if let PlanNode::TableFunction { name, .. } = &p.node
            && form_of(name).is_some()
        {
            found = true;
        }
        Ok::<_, std::convert::Infallible>(p)
    });
    found
}

/// The catalog tables a query reads as change feeds, by table name in lower case, with the
/// read's options: [`crate::catalog::QueryCatalog`] gives such a table the feed's columns.
#[derive(Debug, Default)]
pub(crate) struct FeedReads(std::sync::Mutex<HashMap<String, BTreeMap<String, OptionValue>>>);

impl FeedReads {
    /// Records the change-feed table reads of `plan` (after view expansion). A table name read
    /// both as a feed and as a table, or as two different feeds, in one query is refused by
    /// name: the catalog binds one set of columns per table.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for those queries; a `readChangeFeed` value that is not a
    /// boolean.
    pub(crate) fn record(&self, plan: &Arc<LogicalPlan>) -> Result<(), KrishivError> {
        let mut feeds: HashMap<String, BTreeMap<String, OptionValue>> = HashMap::new();
        let mut plain: Vec<String> = Vec::new();
        let mut failure = None;
        let _ = Arc::clone(plan).transform_down(&mut |p: Arc<LogicalPlan>| {
            if let PlanNode::Read(ReadSource::Table { name, options }) = &p.node
                && let Some(last) = name.last()
            {
                let key = last.to_lowercase();
                match reads_change_feed(options) {
                    Ok(true) => {
                        if let Some(old) = feeds.insert(key.clone(), options.clone())
                            && old != *options
                        {
                            failure.get_or_insert_with(|| twice(&key));
                        }
                    }
                    Ok(false) => plain.push(key),
                    Err(e) => {
                        failure.get_or_insert(e);
                    }
                }
            }
            Ok::<_, std::convert::Infallible>(p)
        });
        if let Some(e) = failure {
            return Err(e);
        }
        if let Some(key) = plain.iter().find(|k| feeds.contains_key(*k)) {
            return Err(twice(key));
        }
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = feeds;
        Ok(())
    }

    /// The feed options the query reads the table `name` with, if it reads it as a feed.
    pub(crate) fn options(&self, name: &str) -> Option<BTreeMap<String, OptionValue>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&name.to_lowercase())
            .cloned()
    }
}

fn twice(name: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!(
            "reading the table {name} as a change feed and again (as a table or another range) \
             in one query"
        ),
    }
    .into()
}
