// SPDX-License-Identifier: Apache-2.0
//! [`compose`], [`updated`] and [`merged`]: one test per rule.

use krishiv_plan::analyzer::lineage::ColumnLineage;
use krishiv_types::DataType;

use super::super::merge::ClauseKind;
use super::*;

fn leaf(column: &str) -> Leaf {
    Leaf::Table {
        name: vec!["spark_catalog".into(), "default".into(), "src".into()],
        column: column.to_owned(),
    }
}

fn source(column: &str) -> Source {
    Source {
        leaf: leaf(column),
        via_view: None,
    }
}

/// A query whose outputs are `(sources, transform)`, in order.
fn query(outputs: &[(&[&str], Transform)]) -> Lineage {
    Lineage {
        columns: outputs
            .iter()
            .enumerate()
            .map(|(ordinal, (sources, transform))| ColumnLineage {
                ordinal,
                name: format!("out{ordinal}"),
                sources: sources.iter().map(|c| source(c)).collect(),
                transform: *transform,
            })
            .collect(),
        ..Lineage::default()
    }
}

fn target(name: &str, sources: &[&str], transform: Transform) -> TargetColumn {
    TargetColumn {
        name: name.to_owned(),
        sources: sources.iter().map(|c| source(c)).collect(),
        transform,
    }
}

fn output(ordinal: usize, cast: bool) -> Assigned {
    Assigned::Output { ordinal, cast }
}

fn mapped(query: &Lineage, assigned: &[(&str, Assigned)]) -> Vec<TargetColumn> {
    let assigned: Vec<_> = assigned
        .iter()
        .map(|(name, a)| ((*name).to_owned(), *a))
        .collect();
    compose(query, &assigned).columns
}

#[test]
fn an_output_keeps_its_sources_and_transform_under_the_tables_name() {
    let q = query(&[
        (&["a"], Transform::Identity),
        (&["b", "c"], Transform::Aggregate),
    ]);
    // By name the table's order differs from the query's.
    assert_eq!(
        mapped(&q, &[("total", output(1, false)), ("id", output(0, false))]),
        [
            target("total", &["b", "c"], Transform::Aggregate),
            target("id", &["a"], Transform::Identity),
        ]
    );
}

#[test]
fn a_cast_turns_identity_into_expression() {
    let q = query(&[(&["a"], Transform::Identity)]);
    assert_eq!(
        mapped(&q, &[("id", output(0, true))]),
        [target("id", &["a"], Transform::Expression)]
    );
}

#[test]
fn a_cast_leaves_every_other_transform() {
    for transform in [
        Transform::Literal,
        Transform::Expression,
        Transform::Generated,
        Transform::Window,
        Transform::Aggregate,
        Transform::Opaque,
        Transform::Masked,
        Transform::View,
    ] {
        let q = query(&[(&["a"], transform)]);
        assert_eq!(
            mapped(&q, &[("id", output(0, true))]),
            [target("id", &["a"], transform)]
        );
    }
}

#[test]
fn a_static_partition_is_a_literal_without_sources() {
    let q = query(&[(&["a"], Transform::Identity)]);
    assert_eq!(
        mapped(&q, &[("id", output(0, false)), ("p", Assigned::Static)])[1],
        target("p", &[], Transform::Literal)
    );
}

#[test]
fn a_default_is_generated_without_sources() {
    assert_eq!(
        mapped(&query(&[]), &[("d", Assigned::Default)]),
        [target("d", &[], Transform::Generated)]
    );
}

#[test]
fn an_unset_column_is_absent() {
    let q = query(&[(&["a"], Transform::Identity)]);
    assert_eq!(
        mapped(&q, &[("n", Assigned::Unset), ("id", output(0, false))]),
        [target("id", &["a"], Transform::Identity)]
    );
}

#[test]
fn the_filters_of_the_query_are_the_writes() {
    let mut q = query(&[(&["a"], Transform::Identity)]);
    q.filters.insert((FilterKind::Filter, leaf("f")));
    q.filters.insert((FilterKind::Join, leaf("k")));
    let written = compose(&q, &[("id".to_owned(), output(0, false))]);
    assert_eq!(written.filters, q.filters);
}

/// The guard of `write_lineage`: a name the engine gave itself, in any part, and no user's name.
#[test]
fn only_the_engines_own_names_are_hidden() {
    let table = |name: &[&str]| Leaf::Table {
        name: name.iter().map(|&n| n.to_owned()).collect(),
        column: "c".to_owned(),
    };
    assert!(is_hidden(&table(&["__krishiv_target"])));
    assert!(is_hidden(&table(&[
        "spark_catalog",
        "default",
        "__krishiv_target"
    ])));
    assert!(!is_hidden(&table(&["spark_catalog", "default", "src"])));
    assert!(!is_hidden(&table(&["krishiv_sales"])));
    // A column may have any name, and so may a path.
    assert!(!is_hidden(&Leaf::Table {
        name: vec!["src".to_owned()],
        column: "__krishiv_c".to_owned(),
    }));
    assert!(!is_hidden(&Leaf::Path {
        url: "file:/data/__krishiv_x".to_owned(),
        column: "c".to_owned(),
    }));
}

#[test]
fn a_column_assigned_twice_unites_its_sources_under_the_strongest_transform() {
    let q = query(&[
        (&["a"], Transform::Identity),
        (&["b"], Transform::Expression),
        (&["c"], Transform::Identity),
    ]);
    assert_eq!(
        mapped(
            &q,
            &[
                ("v", output(1, false)),
                ("v", output(0, false)),
                ("v", Assigned::Unset),
                ("k", output(2, false)),
                ("v", Assigned::Default),
            ]
        ),
        [
            target("v", &["a", "b"], Transform::Generated),
            target("k", &["c"], Transform::Identity),
        ]
    );
}

fn store_columns(names: &[&str]) -> Vec<StoreColumn> {
    names
        .iter()
        .map(|name| StoreColumn {
            name: (*name).to_owned(),
            data_type: DataType::Integer,
            nullable: true,
            default: None,
            comment: None,
            char_varchar: None,
            metric: None,
        })
        .collect()
}

fn set(column: &str, declared_default: bool) -> Assignment {
    Assignment {
        column: column.to_owned(),
        parts: vec![column.to_owned()],
        declared_default,
        value: None,
    }
}

/// An analysed query's outputs of these types.
fn typed(types: &[DataType]) -> Vec<BoundColumn> {
    types
        .iter()
        .zip(0..)
        .map(|(data_type, id)| BoundColumn {
            id: krishiv_plan::AttrId(id),
            name: format!("c{id}"),
            data_type: data_type.clone(),
            nullable: true,
        })
        .collect()
}

fn named(assigned: &[(String, Assigned)]) -> Vec<(&str, Assigned)> {
    assigned.iter().map(|(n, a)| (n.as_str(), *a)).collect()
}

#[test]
fn an_update_counts_outputs_past_its_bare_defaults_and_follows_the_tables_order() {
    let sets = [
        (set("C", false), false),
        (set("d", true), true),
        (set("b", false), true),
        (set("a", true), false),
        (set("gone", false), false),
    ];
    let out = updated(
        &store_columns(&["a", "b", "c", "d"]),
        sets.iter().map(|(a, bare)| (a, *bare)),
        &typed(&[DataType::Long, DataType::Integer, DataType::Integer]),
    );
    assert_eq!(
        named(&out),
        [
            ("a", output(1, false)),
            ("b", Assigned::Unset),
            ("c", output(0, true)),
            ("d", Assigned::Default),
            // Not a column the store knows: last, under the statement's name.
            ("gone", output(2, false)),
        ]
    );
}

fn clause(values: [Option<i32>; 2], defaults: [bool; 2], condition: bool) -> Resolved {
    let value = |v: i32| crate::functions::lit(v).expr;
    Resolved {
        kind: ClauseKind::Matched,
        condition: None,
        cond: condition.then(|| value(0)),
        delete: false,
        insert: false,
        exprs: values.into_iter().map(|v| v.map(value)).collect(),
        defaults: defaults.to_vec(),
        star_update: false,
        types: vec![None; values.len()],
    }
}

#[test]
fn a_merge_reads_its_probes_outputs_clause_by_clause() {
    // Outputs: clause 1 `b`, its condition; clause 2 `a`, `b` (a declared default); clause 3 its condition.
    let clauses = [
        clause([None, Some(1)], [false, false], true),
        clause([Some(2), Some(3)], [false, true], false),
        clause([None, None], [false, false], true),
    ];
    assert_eq!(probe_items(&clauses).count(), 5);
    let q = query(&[
        (&["x"], Transform::Identity),
        (&["when1"], Transform::Expression),
        (&["y"], Transform::Identity),
        (&[], Transform::Literal),
        (&["when3"], Transform::Expression),
    ]);
    let table = ["a", "b"].map(|n| TableColumn::new(n, DataType::Integer, true));
    let types = [
        DataType::Integer,
        DataType::Boolean,
        DataType::Long,
        DataType::Integer,
        DataType::Boolean,
    ];
    let written = merged(q, &clauses, &table, &typed(&types));
    assert_eq!(
        written.columns,
        [
            target("a", &["y"], Transform::Expression),
            target("b", &["x"], Transform::Generated),
        ]
    );
    assert_eq!(
        written.filters,
        ["when1", "when3"]
            .map(|c| (FilterKind::Filter, leaf(c)))
            .into()
    );
}

#[test]
fn an_update_of_a_struct_field_writes_its_top_level_column() {
    let field = Assignment {
        column: "s.a".to_owned(),
        parts: vec!["s".to_owned(), "a".to_owned()],
        ..set("s", false)
    };
    let out = updated(
        &store_columns(&["s"]),
        [(&field, false)].into_iter(),
        &typed(&[DataType::Integer]),
    );
    // The column is rebuilt, so it is not an identity even when the field's type stays.
    assert_eq!(named(&out), [("s", output(0, true))]);
}

#[test]
fn a_nested_update_that_keeps_a_field_still_reads_its_column() {
    let field = |name: &str| krishiv_types::StructField::new(name, DataType::Integer, true);
    let mut columns = store_columns(&["s"]);
    columns[0].data_type =
        DataType::Struct(krishiv_types::StructType::new([field("a"), field("b")]));
    let assign = |name: &str| Assignment {
        column: format!("s.{name}"),
        parts: vec!["s".to_owned(), name.to_owned()],
        ..set("s", false)
    };
    assert_eq!(super::retaining(&columns, &[assign("a")]), ["s"]);
    assert!(super::retaining(&columns, &[assign("a"), assign("b")]).is_empty());
}
