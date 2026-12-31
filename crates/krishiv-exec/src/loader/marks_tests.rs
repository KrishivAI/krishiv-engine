// SPDX-License-Identifier: Apache-2.0
//! What the marks accept, pinned: a function, operator or cast that starts
//! to be accepted changes a list here and has to be reviewed.

use krishiv_functions::scalar::{BindOptions, scalar_names};
use krishiv_types::{ArrayType, DecimalType};
use sha2::{Digest, Sha256};
use std::sync::Arc;

use super::*;

fn call(id: FunctionId, arg: DataType) -> ResolvedFunction {
    ResolvedFunction {
        id,
        kind: FunctionKind::Scalar,
        args: vec![Arc::new(Expr::new(ExprNode::Literal(
            krishiv_plan::Literal::Null(Some(arg)),
        )))],
        distinct: false,
        filter: None,
        within_group: Vec::new(),
        data_type: DataType::Boolean,
        nullable: true,
        deterministic: true,
    }
}

#[test]
fn every_operator_is_decided() {
    let of = |mark| {
        Builtin::ALL
            .iter()
            .filter(|b| builtin_mark(**b) == mark)
            .count()
    };
    assert_eq!(
        (
            of(Mark::Pure),
            of(Mark::Numeric),
            of(Mark::Text),
            of(Mark::Refused)
        ),
        (25, 7, 1, 14)
    );
}

#[test]
fn concat_is_taken_over_strings_and_binary_only() {
    let concat = |t| check_function(&call(FunctionId::Builtin(Builtin::Concat), t));
    assert!(concat(DataType::String).is_ok());
    assert!(concat(DataType::Binary).is_ok());
    assert!(concat(DataType::Long).is_err());
    assert!(concat(DataType::Timestamp).is_err());
}

#[test]
fn arithmetic_is_taken_over_numbers_only() {
    let add = |t| check_function(&call(FunctionId::Builtin(Builtin::Add), t));
    assert!(add(DataType::Long).is_ok());
    assert!(add(DataType::Date).is_err());
    assert!(add(DataType::Timestamp).is_err());
}

#[test]
fn what_does_not_give_one_row_a_row_is_refused() {
    let base = call(FunctionId::Builtin(Builtin::Not), DataType::Boolean);
    assert!(check_function(&base).is_ok());
    for kind in [
        FunctionKind::Aggregate,
        FunctionKind::Window,
        FunctionKind::Generator,
    ] {
        assert!(
            check_function(&ResolvedFunction {
                kind,
                ..base.clone()
            })
            .is_err()
        );
    }
    let random = ResolvedFunction {
        deterministic: false,
        ..base
    };
    let e = check_function(&random).unwrap_err().to_string();
    assert!(e.contains("not deterministic"), "{e}");
}

/// Functions that read the clock, the user, the time zone or a seed.
#[test]
fn functions_of_the_session_are_not_marked() {
    for name in [
        "current_date",
        "current_timestamp",
        "now",
        "current_user",
        "current_timezone",
        "rand",
        "uuid",
        "shuffle",
        "hour",
        "date_format",
        "from_json",
        "to_json",
        "to_timestamp",
        "from_unixtime",
        "input_file_name",
        "monotonically_increasing_id",
        "hash",
    ] {
        assert!(!is_argument_pure(name), "{name}");
        assert!(!CHOICES.contains(&name), "{name}");
    }
}

/// The names the marks accept. When this fails, read the new functions: do
/// they use nothing but their arguments and the stored settings? Then pin
/// the new count and hash.
#[test]
fn the_accepted_names_are_pinned() {
    let mut names: Vec<_> = scalar_names()
        .into_iter()
        .filter(|n| is_argument_pure(n))
        .collect();
    names.dedup();
    let digest = Sha256::digest(names.join("\n").as_bytes());
    let hash: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(
        (names.len(), hash.as_str()),
        (150, "1d80ff7ac60a7d51"),
        "{names:#?}"
    );
}

#[test]
fn casts_that_read_the_time_zone_are_refused() {
    let list = |t| DataType::Array(Arc::new(ArrayType::new(t, true)));
    let number = DataType::Decimal(DecimalType::try_new(10, 2).unwrap());
    for (from, to) in [
        (DataType::Integer, DataType::Float),
        (DataType::String, number.clone()),
        (number, DataType::String),
        (DataType::Date, DataType::String),
        (DataType::Timestamp, DataType::Timestamp),
        (list(DataType::Double), list(DataType::Float)),
    ] {
        assert!(cast_is_marked(&from, &to), "{from} to {to}");
    }
    for (from, to) in [
        (DataType::Timestamp, DataType::String),
        (DataType::Timestamp, DataType::Date),
        (DataType::Timestamp, DataType::Long),
        (DataType::Long, DataType::Timestamp),
        (DataType::Date, DataType::Timestamp),
        (DataType::TimestampNtz, DataType::Timestamp),
        // Text with a zone in it.
        (DataType::String, DataType::TimestampNtz),
        (list(DataType::Timestamp), list(DataType::String)),
        (list(DataType::Long), DataType::String),
    ] {
        assert!(!cast_is_marked(&from, &to), "{from} to {to}");
    }
}

/// The names the plan file keeps: a renamed one makes old plans outdated.
#[test]
fn the_stored_settings_are_pinned() {
    let stored = BindOptions::new().stored_settings();
    let names: Vec<&str> = stored.keys().map(String::as_str).collect();
    assert_eq!(
        names,
        [
            "ansi",
            "binary_style",
            "decimal_precision_loss",
            "exception_time_parser",
            "java_charsets",
            "legacy_time_parser",
            "map_key_dedup_policy",
            "replace_malformed",
            "second_offsets",
            "spark_version",
        ]
    );
    let elsewhere = BindOptions::new().with_user("other").with_query_start(5);
    assert_eq!(elsewhere.stored_settings(), stored);
}

#[test]
fn an_error_names_the_node_but_not_what_it_holds() {
    let e = Expr::new(ExprNode::Star(krishiv_plan::Star {
        qualifier: Vec::new(),
        except: Vec::new(),
        replace: Vec::new(),
        position: None,
        regex: None,
        plan_id: None,
    }));
    let text = check_expr(&e).unwrap_err().to_string();
    assert!(text.contains("the expression Star in"), "{text}");
}
