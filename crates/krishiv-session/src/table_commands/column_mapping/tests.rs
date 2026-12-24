// SPDX-License-Identifier: Apache-2.0
//! [`compose`]: one test per rule.

use krishiv_plan::analyzer::lineage::ColumnLineage;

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
