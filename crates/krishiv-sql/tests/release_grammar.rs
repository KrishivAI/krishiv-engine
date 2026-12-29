// SPDX-License-Identifier: Apache-2.0
//! `ParserOptions::for_release`: the grammar follows the Spark release.

use krishiv_sql::{ParserOptions, parse_named_expression};

#[test]
fn a_release_sets_the_grammar_fields() {
    // (release, spark_4_3, spark_4_3_grammar, spark_3_5_grammar, qualified_temp_functions,
    // table_constraints, adjacent_quoted_literals)
    for (code, v43, g43, g35, temp, constraints, adjacent) in [
        (35, false, false, true, false, false, true),
        (40, false, false, false, false, false, true),
        (41, false, false, false, false, true, false),
        (42, false, false, false, true, true, false),
        (43, true, true, false, true, true, false),
    ] {
        let o = ParserOptions::default().for_release(code);
        assert_eq!(
            (
                o.spark_4_3,
                o.spark_4_3_grammar,
                o.spark_3_5_grammar,
                o.qualified_temp_functions,
                o.table_constraints,
                o.adjacent_quoted_literals
            ),
            (v43, g43, g35, temp, constraints, adjacent),
            "{code}"
        );
    }
}

#[test]
fn a_release_keeps_the_other_options() {
    let conf = |key: &str| (key == "spark.sql.caseSensitive").then_some("true");
    let options = ParserOptions::from_conf(conf).for_release(35);
    assert!(options.case_sensitive);
    assert_eq!(
        options.for_release(43),
        ParserOptions::from_conf(conf).for_release(43)
    );
}

#[test]
fn before_4_1_a_doubled_quote_joins_two_literals() {
    for (code, want) in [(40, "its"), (41, "it's")] {
        let options = ParserOptions::default().for_release(code);
        let parsed = parse_named_expression("'it''s'", &options).unwrap();
        assert!(
            format!("{parsed:?}").contains(&format!("{want:?}")),
            "{code}: {parsed:?}"
        );
    }
}

#[test]
fn streaming_relations_parse_from_spark_4_1() {
    for (code, streams) in [(35, false), (40, false), (41, true), (43, true)] {
        let o = ParserOptions::default().for_release(code);
        assert_eq!(o.stream_relations, streams, "{code}");
    }
}
