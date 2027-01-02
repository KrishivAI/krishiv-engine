// SPDX-License-Identifier: Apache-2.0
//! The column-name arms: `to_df`, `with_columns_renamed` and `drop`.

use super::*;

// ---- column-name arms: to_df, with_columns_renamed, drop ----------------------------------------

fn column_names_op(rel: &Relation) -> ColumnNamesOp {
    let PlanNode::ColumnNames { op, .. } = node(rel) else {
        panic!("not a ColumnNames node")
    };
    op
}

#[test]
fn to_df_keeps_the_names_in_order() {
    let rel = relation(RelType::ToDf(Box::new(pb::ToDf {
        input: input(),
        column_names: vec!["x".into(), "y".into()],
    })));
    assert_eq!(
        column_names_op(&rel),
        ColumnNamesOp::ToDf(vec!["x".into(), "y".into()])
    );
}

#[test]
fn with_columns_renamed_reads_the_list_then_the_old_map() {
    let listed = relation(RelType::WithColumnsRenamed(Box::new(
        pb::WithColumnsRenamed {
            input: input(),
            rename_columns_map: [("ignored".to_owned(), "x".to_owned())].into(),
            renames: vec![pb::with_columns_renamed::Rename {
                col_name: "a".into(),
                new_col_name: "b".into(),
            }],
        },
    )));
    assert_eq!(
        column_names_op(&listed),
        ColumnNamesOp::Rename(vec![("a".into(), "b".into())])
    );
    let mapped = relation(RelType::WithColumnsRenamed(Box::new(
        pb::WithColumnsRenamed {
            input: input(),
            rename_columns_map: [("a".to_owned(), "b".to_owned())].into(),
            renames: vec![],
        },
    )));
    assert_eq!(
        column_names_op(&mapped),
        ColumnNamesOp::Rename(vec![("a".into(), "b".into())])
    );
}

#[test]
fn drop_takes_names_and_plain_columns_and_refuses_other_expressions() {
    let rel = relation(RelType::Drop(Box::new(pb::Drop {
        input: input(),
        columns: vec![attr("a")],
        column_names: vec!["b".into()],
    })));
    assert_eq!(
        column_names_op(&rel),
        ColumnNamesOp::Drop {
            names: vec!["b".into()],
            columns: vec!["a".into()],
        }
    );
    let drop_of = |e: Expression| {
        relation(RelType::Drop(Box::new(pb::Drop {
            input: input(),
            columns: vec![e],
            column_names: vec![],
        })))
    };
    // A literal, a qualified column and a column tied to a DataFrame drop by attribute in Spark.
    for e in [
        lit(LiteralType::Integer(1)),
        attr("t.a"),
        attr_with("a", Some(7)),
    ] {
        assert_eq!(code(&drop_of(e)), ErrorClass::KrishivUnsupportedFeature);
    }
}

#[test]
fn a_rename_map_whose_result_depends_on_entry_order_is_refused() {
    let map = |entries: &[(&str, &str)]| {
        relation(RelType::WithColumnsRenamed(Box::new(
            pb::WithColumnsRenamed {
                input: input(),
                rename_columns_map: entries
                    .iter()
                    .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
                    .collect(),
                renames: vec![],
            },
        )))
    };
    // A chain, a new name equal to another key ignoring case, and two keys equal ignoring case.
    for entries in [
        &[("b", "c"), ("a", "b")][..],
        &[("a", "B"), ("b", "x")][..],
        &[("A", "x"), ("a", "y")][..],
    ] {
        assert_eq!(
            code(&map(entries)),
            ErrorClass::KrishivUnsupportedFeature,
            "{entries:?}"
        );
    }
    // A case-only rename and a no-op depend on nothing.
    for entries in [&[("name", "Name")][..], &[("a", "a")][..]] {
        assert!(
            matches!(column_names_op(&map(entries)), ColumnNamesOp::Rename(_)),
            "{entries:?}"
        );
    }
    assert_eq!(
        column_names_op(&map(&[("a", "x"), ("b", "y")])),
        ColumnNamesOp::Rename(vec![("a".into(), "x".into()), ("b".into(), "y".into())])
    );
}
