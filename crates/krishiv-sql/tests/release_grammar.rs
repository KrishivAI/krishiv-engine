// SPDX-License-Identifier: Apache-2.0
//! `ParserOptions::for_release`: the grammar follows the Spark release.

use krishiv_sql::ParserOptions;

#[test]
fn a_release_sets_the_grammar_fields() {
    // (release, spark_4_3, spark_4_3_grammar, spark_3_5_grammar, qualified_temp_functions)
    for (code, v43, g43, g35, temp) in [
        (35, false, false, true, false),
        (40, false, false, false, false),
        (41, false, false, false, false),
        (42, false, false, false, true),
        (43, true, true, false, true),
    ] {
        let o = ParserOptions::default().for_release(code);
        assert_eq!(
            (
                o.spark_4_3,
                o.spark_4_3_grammar,
                o.spark_3_5_grammar,
                o.qualified_temp_functions
            ),
            (v43, g43, g35, temp),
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
fn streaming_relations_parse_from_spark_4_1() {
    for (code, streams) in [(35, false), (40, false), (41, true), (43, true)] {
        let o = ParserOptions::default().for_release(code);
        assert_eq!(o.stream_relations, streams, "{code}");
    }
}
