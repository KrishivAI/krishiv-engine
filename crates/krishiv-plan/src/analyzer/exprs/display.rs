// SPDX-License-Identifier: Apache-2.0
//! The column name Spark gives a call that is `RuntimeReplaceable`, wraps another call, or has arguments its
//! constructor writes into it: the name of what it is replaced by (`curdate()` shows as `current_date()`),
//! the wrapper over the call inside it (`try_to_time(x)` shows as `try_to_time(to_time(x))`), or the call
//! with its defaults (`str_to_map(a)` shows as `str_to_map(a, ,, :)`). Only the shown form changes; the bound
//! call is the one that runs. Checked against Spark 4.0.5, 4.2.1 and 4.3.0 runs.

use std::sync::Arc;

use krishiv_types::DataType;

use crate::analyzer::SparkProfile;
use crate::{AttrId, BoundColumn, Expr, ExprNode, Literal, Origin, ResolvedExpr};

/// The pattern `from_unixtime` and `unix_timestamp` default to.
const DEFAULT_PATTERN: &str = "yyyy-MM-dd HH:mm:ss";

/// The shown form of the call `name(args)` when Spark names it differently, `None` when it shows as written.
/// `args` are the shown arguments, in the order written; `first` is the first argument's type.
pub(super) fn spark_display(
    name: &str,
    args: &[Arc<Expr>],
    first: Option<&DataType>,
    profile: SparkProfile,
    origin: Origin,
) -> Option<Arc<Expr>> {
    let owned = |a: &[Arc<Expr>]| a.iter().map(|x| Expr::clone(x)).collect::<Vec<Expr>>();
    let call = |n: &str, a: Vec<Expr>| Expr::function(n, a).with_origin(origin);
    let literal = |l: Literal| Expr::new(ExprNode::Literal(l)).with_origin(origin);
    let text = |s: &str| literal(Literal::String(s.to_owned()));
    // `args` followed by what the constructor writes after them.
    let with = |n: &str, more: Vec<Expr>| {
        let mut all = owned(args);
        all.extend(more);
        call(n, all)
    };
    let name = name.to_ascii_lowercase();
    let shown = match (name.as_str(), args.len()) {
        // The numeric forms of `make_timestamp_ltz` (6 and 7 arguments) show as written.
        ("make_timestamp_ltz" | "try_make_timestamp_ltz", 0..=3) => {
            call("make_timestamp", owned(args))
        }
        // A date and a time wrap the call they become; the numeric fields show as written.
        ("try_make_timestamp_ntz", 0..=3) => call(
            "try_make_timestamp_ntz",
            vec![call("make_timestamp_ntz", owned(args))],
        ),
        // The zone of the seven-argument form is not shown.
        ("try_make_timestamp", 7) => call("try_make_timestamp", owned(&args[..6])),
        ("try_to_time", _) => call("try_to_time", vec![call("to_time", owned(args))]),
        ("convert_timezone", 2) => {
            // The source zone is written into the call: the session zone.
            let mut full = vec![call("current_timezone", Vec::new())];
            full.extend(owned(args));
            call("convert_timezone", full)
        }
        ("curdate", _) => call("current_date", owned(args)),
        ("dateadd", 2) => call("date_add", owned(args)),
        ("random", _) => call("rand", owned(args)),
        ("spark_partition_id", _) => call("SPARK_PARTITION_ID", owned(args)),
        ("from_unixtime", 1) => with("from_unixtime", vec![text(DEFAULT_PATTERN)]),
        ("unix_timestamp", 0) => call(
            "unix_timestamp",
            vec![call("current_timestamp", Vec::new()), text(DEFAULT_PATTERN)],
        ),
        ("months_between", 2) => with("months_between", vec![literal(Literal::Boolean(true))]),
        ("str_to_map", 1) => with("str_to_map", vec![text(","), text(":")]),
        ("str_to_map", 2) => with("str_to_map", vec![text(":")]),
        // Spark 4.0 replaced the one-message form by an error class and its parameters.
        ("raise_error", 1) if profile >= SparkProfile::V4_0 => call(
            "raise_error",
            vec![
                text("USER_RAISED_EXCEPTION"),
                call("map", vec![text("errorMessage"), Expr::clone(&args[0])]),
            ],
        ),
        ("to_char" | "to_varchar", 2) => return to_char_display(&name, args, first?, origin),
        // The comparator Spark's one-argument form is written with.
        ("array_sort", 1) => with("array_sort", vec![default_comparator(origin)]),
        _ => return None,
    };
    Some(Arc::new(shown))
}

/// `(l, r) -> if(l is null and r is null, 0, if(l is null, 1, if(r is null, -1, if(l < r, -1,
/// if(l > r, 1, 0)))))`, Spark's `ArraySort.comparator`, as `array_sort(array)` shows it once
/// analyzed: its variables are bound, so they print as `namedlambdavariable()`.
fn default_comparator(origin: Origin) -> Expr {
    let call = |n: &str, a: Vec<Expr>| Expr::function(n, a).with_origin(origin);
    let number = |n: i32| Expr::new(ExprNode::Literal(Literal::Integer(n))).with_origin(origin);
    // Display only: the identities just mark the variables bound (never read by a plan).
    let param = |id: u64, name: &str| BoundColumn {
        id: AttrId(id),
        name: name.to_owned(),
        data_type: DataType::Null,
        nullable: true,
    };
    let (l, r) = (param(0, "l"), param(1, "r"));
    let variable = |c: &BoundColumn| {
        Expr::new(ExprNode::Resolved(ResolvedExpr::LambdaVar(c.clone()))).with_origin(origin)
    };
    let choose =
        |test: Expr, then: i32, otherwise: Expr| call("if", vec![test, number(then), otherwise]);
    let missing = |c: &BoundColumn| call("isnull", vec![variable(c)]);
    let ordered = choose(
        call("<", vec![variable(&l), variable(&r)]),
        -1,
        choose(call(">", vec![variable(&l), variable(&r)]), 1, number(0)),
    );
    let body = choose(
        call("and", vec![missing(&l), missing(&r)]),
        0,
        choose(missing(&l), 1, choose(missing(&r), -1, ordered)),
    );
    Expr::new(ExprNode::Lambda {
        params: vec![l, r],
        body: Arc::new(body),
    })
    .with_origin(origin)
}

/// `to_char` and `to_varchar` of a datetime are `date_format`; of a binary value they are the encoding the
/// literal format names (`to_varchar` keeps its own name there).
fn to_char_display(
    name: &str,
    args: &[Arc<Expr>],
    first: &DataType,
    origin: Origin,
) -> Option<Arc<Expr>> {
    let [value, format] = args else {
        return None;
    };
    let call = |n: &str, a: Vec<Expr>| Some(Arc::new(Expr::function(n, a).with_origin(origin)));
    let both = || vec![Expr::clone(value), Expr::clone(format)];
    match first {
        DataType::Date | DataType::Timestamp | DataType::TimestampNtz => {
            call("date_format", both())
        }
        DataType::Binary => {
            let ExprNode::Literal(Literal::String(format)) = &format.node else {
                return None;
            };
            let encoding = format.to_ascii_lowercase();
            match encoding.as_str() {
                "hex" | "base64" if name == "to_char" => call(&encoding, vec![Expr::clone(value)]),
                "hex" | "base64" => call(name, vec![Expr::clone(value)]),
                _ if name == "to_char" => call("decode", both()),
                _ => call(name, both()),
            }
        }
        _ => None,
    }
}
