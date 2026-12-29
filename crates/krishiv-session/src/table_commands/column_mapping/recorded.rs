// SPDX-License-Identifier: Apache-2.0
//! The column mapping each write leaves on its history row (LN-E2), read back from the session's history.

use futures::executor::block_on;
use krishiv_plan::analyzer::lineage::Leaf;

use super::WriteLineage;

/// A session with column lineage on, over `src (a INT, b INT, s STRING)` with one row.
fn session() -> crate::Session {
    let s = crate::Session::new().unwrap();
    for sql in [
        "SET krishiv.lineage.columns.enabled = true",
        "CREATE TABLE src (a INT, b INT, s STRING)",
        "INSERT INTO src VALUES (1, 2, 'x')",
    ] {
        block_on(s.sql(sql)).unwrap();
    }
    s
}

/// The mapping of the last statement of `s`, `None` when it recorded none.
fn last(s: &crate::Session) -> Option<WriteLineage> {
    let rows = s.state.runtime.history.snapshot(None);
    let Some(row) = rows.last() else {
        panic!("no statement in the history");
    };
    row.column_lineage.as_deref().cloned()
}

fn leaf(l: &Leaf) -> String {
    match l {
        Leaf::Table { name, column } => format!("{}.{column}", name.last().unwrap()),
        other => format!("{other:?}"),
    }
}

/// Runs `sql` and shows what it recorded, a line per column (`k <- src.a: expression`), then per filter.
fn recorded(s: &crate::Session, sql: &str) -> Vec<String> {
    block_on(s.sql(sql)).unwrap();
    let w = last(s).unwrap_or_else(|| panic!("nothing recorded for {sql}"));
    let columns = w.columns.iter().map(|c| {
        let from: Vec<String> = c.sources.iter().map(|x| leaf(&x.leaf)).collect();
        format!("{} <- {}: {}", c.name, from.join(", "), c.transform)
    });
    let filters = w.filters.iter().map(|(k, l)| format!("{k} {}", leaf(l)));
    columns.chain(filters).collect()
}

#[test]
fn insert_by_position_maps_under_the_target_names() {
    let s = session();
    block_on(s.sql("CREATE TABLE t (k INT, v INT)")).unwrap();
    assert_eq!(
        recorded(&s, "INSERT INTO t SELECT b, a + 1 FROM src WHERE s = 'x'"),
        [
            "k <- src.b: identity",
            "v <- src.a: expression",
            "filter src.s"
        ]
    );
}

#[test]
fn insert_with_a_column_list_and_by_name_map_each_column_to_its_own_source() {
    let s = session();
    block_on(s.sql("CREATE TABLE t (k INT, v INT)")).unwrap();
    let swapped = ["k <- src.b: identity", "v <- src.a: identity"];
    assert_eq!(
        recorded(&s, "INSERT INTO t (v, k) SELECT a, b FROM src"),
        swapped
    );
    assert_eq!(
        recorded(&s, "INSERT INTO t BY NAME SELECT a AS v, b AS k FROM src"),
        swapped
    );
}

#[test]
fn a_store_cast_is_an_expression() {
    let s = session();
    block_on(s.sql("CREATE TABLE t (k BIGINT)")).unwrap();
    assert_eq!(
        recorded(&s, "INSERT INTO t SELECT a FROM src"),
        ["k <- src.a: expression"]
    );
}

#[test]
fn a_default_is_generated_and_a_missing_one_is_absent() {
    let s = session();
    block_on(s.sql("CREATE TABLE t (k INT, d INT DEFAULT 7, n INT)")).unwrap();
    assert_eq!(
        recorded(&s, "INSERT INTO t (k) SELECT a FROM src"),
        ["k <- src.a: identity", "d <- : generated"]
    );
}

#[test]
fn a_static_partition_is_a_literal() {
    let s = session();
    block_on(s.sql("CREATE TABLE t (k INT, p INT) PARTITIONED BY (p)")).unwrap();
    assert_eq!(
        recorded(&s, "INSERT INTO t PARTITION (p = 3) SELECT a FROM src"),
        ["k <- src.a: identity", "p <- : literal"]
    );
}

/// The length check of a `CHAR` column is no transform of the value.
#[test]
fn a_char_check_is_no_transform() {
    let s = session();
    block_on(s.sql("CREATE TABLE t (c CHAR(5))")).unwrap();
    assert_eq!(
        recorded(&s, "INSERT INTO t SELECT s FROM src"),
        ["c <- src.s: identity"]
    );
}

#[test]
fn ctas_maps_the_query_columns() {
    let s = session();
    assert_eq!(
        recorded(&s, "CREATE TABLE t AS SELECT a, b * 2 AS d FROM src"),
        ["a <- src.a: identity", "d <- src.b: expression"]
    );
}

/// The table puts its partition columns last; the mapping follows the names, not the query's ordinals.
#[test]
fn ctas_with_a_leading_partition_column_keeps_each_source() {
    let s = session();
    let mut got = recorded(
        &s,
        "CREATE TABLE t PARTITIONED BY (p) AS SELECT a AS p, b AS k FROM src",
    );
    got.sort();
    assert_eq!(got, ["k <- src.b: identity", "p <- src.a: identity"]);
}

#[test]
fn a_select_and_a_failed_write_record_nothing() {
    let s = session();
    block_on(block_on(s.sql("SELECT a FROM src")).unwrap().collect()).unwrap();
    assert!(last(&s).is_none());
    block_on(s.sql("CREATE TABLE t (k INT)")).unwrap();
    block_on(s.sql("INSERT INTO t SELECT raise_error('no') FROM src")).unwrap_err();
    assert!(last(&s).is_none());
}

#[test]
fn with_the_setting_off_nothing_is_recorded() {
    let s = session();
    block_on(s.sql("SET krishiv.lineage.columns.enabled = false")).unwrap();
    block_on(s.sql("CREATE TABLE t AS SELECT a FROM src")).unwrap();
    assert!(last(&s).is_none());
}

/// What a user reads through a view or a cache keeps its lineage, under a name the user knows.
#[test]
fn reads_through_views_and_caches_name_no_table_of_the_engine() {
    let s = session();
    for sql in [
        "CREATE TEMP VIEW tv AS SELECT a, b FROM src",
        "CREATE GLOBAL TEMP VIEW gv AS SELECT a, b FROM src",
        "CREATE VIEW pv AS SELECT a, b FROM src",
        "CREATE TABLE warm (a INT, b INT)",
        "INSERT INTO warm VALUES (1, 2)",
        "CACHE TABLE warm",
        "CREATE TABLE t (k INT)",
    ] {
        block_on(s.sql(sql)).unwrap();
    }
    for source in ["tv", "global_temp.gv", "pv", "warm"] {
        let got = recorded(&s, &format!("INSERT INTO t SELECT b FROM {source}"));
        assert!(got[0].ends_with(".b: identity"), "{source}: {got:?}");
        assert!(!got[0].contains("__krishiv"), "{source}: {got:?}");
    }
}

/// A cast to the type the column has changes no value; a cast to another type may.
#[test]
fn a_cast_is_an_identity_only_when_the_type_stays() {
    let s = session();
    let got = recorded(
        &s,
        "CREATE TABLE same AS SELECT CAST(b AS INT) AS k FROM src",
    );
    assert!(got[0].ends_with(".b: identity"), "{got:?}");
    let got = recorded(
        &s,
        "CREATE TABLE wide AS SELECT CAST(b AS BIGINT) AS k FROM src",
    );
    assert!(got[0].ends_with(".b: expression"), "{got:?}");
}

#[test]
fn a_bucketed_ctas_maps_its_columns_on_one_row() {
    let s = session();
    let before = s.state.runtime.history.snapshot(None).len();
    assert_eq!(
        recorded(
            &s,
            "CREATE TABLE t USING parquet CLUSTERED BY (a) INTO 2 BUCKETS AS SELECT a, b FROM src"
        ),
        ["a <- src.a: identity", "b <- src.b: identity"]
    );
    assert_eq!(s.state.runtime.history.snapshot(None).len(), before + 1);
}

#[test]
fn a_ctas_that_fails_while_it_runs_is_one_row() {
    let s = session();
    let before = s.state.runtime.history.snapshot(None).len();
    block_on(s.sql("CREATE TABLE t AS SELECT raise_error('no') AS e FROM src")).unwrap_err();
    assert_eq!(s.state.runtime.history.snapshot(None).len(), before + 1);
    assert!(last(&s).is_none());
}

#[test]
fn dataframe_writes_are_mapped_and_the_frame_runs_again_on_its_own_row() {
    let s = session();
    let df = block_on(s.sql("SELECT a, b + 1 AS c FROM src")).unwrap();
    block_on(df.write_to_table("t").create()).unwrap();
    let mapped = last(&s).expect("a lineage for create()");
    assert_eq!(mapped.columns.len(), 2);
    block_on(df.write_to_table("t").append()).unwrap();
    assert_eq!(last(&s).as_ref(), Some(&mapped));
    block_on(df.collect()).unwrap();
    assert!(last(&s).is_none());
}

#[cfg(feature = "delta")]
#[test]
fn delta_ctas_replace_and_insert_are_mapped() {
    let s = session();
    let want = ["a <- src.a: identity", "d <- src.b: expression"];
    for sql in [
        "CREATE TABLE t USING delta AS SELECT a, b * 2 AS d FROM src",
        "CREATE OR REPLACE TABLE t USING delta AS SELECT a, b * 2 AS d FROM src",
        "INSERT INTO t SELECT a, b * 2 FROM src",
    ] {
        let before = s.state.runtime.history.snapshot(None).len();
        assert_eq!(recorded(&s, sql), want, "{sql}");
        assert_eq!(
            s.state.runtime.history.snapshot(None).len(),
            before + 1,
            "{sql}"
        );
    }
}

/// `saveAsTable` in overwrite mode keeps the Delta table and has its own write path, here also from a frame
/// that reads the table it replaces.
#[cfg(feature = "delta")]
#[test]
fn a_delta_save_as_table_overwrite_is_mapped() {
    let s = session();
    block_on(s.sql("CREATE TABLE t USING delta AS SELECT a, b AS d FROM src")).unwrap();
    for (sql, from) in [
        ("SELECT a, b + 1 AS d FROM src", ["src.a", "src.b"]),
        ("SELECT a, d + 1 AS d FROM t", ["t.a", "t.d"]),
    ] {
        let df = block_on(s.sql(sql)).unwrap();
        let writer = df.write().format("delta").mode("overwrite");
        block_on(writer.save_as_table("t")).unwrap();
        let w = last(&s).unwrap_or_else(|| panic!("nothing recorded for {sql}"));
        let got: Vec<_> = w
            .columns
            .iter()
            .map(|c| {
                (
                    c.name.clone(),
                    c.sources
                        .iter()
                        .map(|s| leaf(&s.leaf))
                        .collect::<Vec<_>>()
                        .join(","),
                    c.transform.to_string(),
                )
            })
            .collect();
        let want = [
            ("a".to_owned(), from[0].to_owned(), "identity".to_owned()),
            ("d".to_owned(), from[1].to_owned(), "expression".to_owned()),
        ];
        assert_eq!(got, want, "{sql}");
    }
}

/// An `INSERT` into a temporary view over files writes the view's folder, and is mapped like any other.
#[test]
fn an_insert_into_a_view_over_files_is_mapped() {
    let s = session();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("files");
    let path = path.display();
    for sql in [
        format!("INSERT OVERWRITE DIRECTORY '{path}' USING parquet SELECT a AS k, b AS v FROM src"),
        format!("CREATE TEMPORARY VIEW fv (k INT, v INT) USING parquet OPTIONS (path '{path}')"),
    ] {
        block_on(s.sql(&sql)).unwrap();
    }
    for verb in ["INTO", "OVERWRITE"] {
        assert_eq!(
            recorded(&s, &format!("INSERT {verb} fv SELECT b, a + 1 FROM src")),
            ["k <- src.b: identity", "v <- src.a: expression"],
            "{verb}"
        );
    }
}

/// A multi-table insert checks every clause before it writes the first: the checks record nothing, and
/// each write has its own mapping.
#[test]
fn a_multi_table_insert_maps_each_write_and_its_checks_record_nothing() {
    let s = session();
    block_on(s.sql("CREATE TABLE t (k INT)")).unwrap();
    block_on(s.sql("CREATE TABLE u (v INT)")).unwrap();
    let before = s.state.runtime.history.snapshot(None).len();
    let mapped = || -> Vec<String> {
        let rows = s.state.runtime.history.snapshot(None);
        rows[before..]
            .iter()
            .filter_map(|r| r.column_lineage.as_deref())
            .flat_map(|w| &w.columns)
            .map(|c| {
                let from: Vec<String> = c.sources.iter().map(|x| leaf(&x.leaf)).collect();
                format!("{} <- {}", c.name, from.join(", "))
            })
            .collect()
    };
    // The second clause gives `u` a column too many, so only checks ran.
    let refused = "FROM src INSERT INTO t SELECT a INSERT INTO u SELECT a, b";
    assert!(block_on(s.sql(refused)).is_err());
    assert!(mapped().is_empty(), "{:?}", mapped());

    block_on(s.sql("FROM src INSERT INTO t SELECT a INSERT INTO u SELECT b")).unwrap();
    assert_eq!(mapped(), ["k <- src.a", "v <- src.b"]);
}

/// [`session`] with a Delta table `t (a INT, d INT, e INT DEFAULT 7)` that holds the row (1, 2, 3).
#[cfg(feature = "delta")]
fn delta_session() -> crate::Session {
    let s = session();
    for sql in [
        "CREATE TABLE t (a INT, d INT, e INT DEFAULT 7) USING delta \
         TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')",
        "INSERT INTO t VALUES (1, 2, 3)",
    ] {
        block_on(s.sql(sql)).unwrap();
    }
    s
}

#[cfg(feature = "delta")]
#[test]
fn an_update_maps_the_columns_it_sets_in_the_tables_order() {
    let s = delta_session();
    assert_eq!(
        recorded(&s, "UPDATE t SET D = a + 1, a = d WHERE e = 3"),
        ["a <- t.d: identity", "d <- t.a: expression", "filter t.e"]
    );
    // An alias is not a table: the leaves keep the table's name.
    assert_eq!(
        recorded(&s, "UPDATE t AS x SET x.a = x.d WHERE x.e > 0"),
        ["a <- t.d: identity", "filter t.e"]
    );
    // A cast to the column's type is a step of its own.
    assert_eq!(
        recorded(&s, "UPDATE t SET a = CAST(d AS SMALLINT)"),
        ["a <- t.d: expression"]
    );
    // A `DEFAULT` takes no output of the check query, so `d` after it still maps to its own value.
    assert_eq!(
        recorded(&s, "UPDATE t SET e = DEFAULT, a = DEFAULT, d = a"),
        ["d <- t.a: identity", "e <- : generated"]
    );
}

#[cfg(feature = "delta")]
#[test]
fn a_delete_records_what_its_condition_reads() {
    let s = delta_session();
    assert_eq!(recorded(&s, "DELETE FROM t WHERE d = 99"), ["filter t.d"]);
    assert_eq!(recorded(&s, "DELETE FROM t WHERE d = 2"), ["filter t.d"]);
    // Every row: only the table's log changes, and nothing decides which rows go.
    assert!(recorded(&s, "DELETE FROM t").is_empty());
}

#[cfg(feature = "delta")]
#[test]
fn a_merge_unites_what_its_clauses_give_a_column() {
    let s = delta_session();
    assert_eq!(
        recorded(
            &s,
            "MERGE INTO t USING src AS x ON t.a = x.a \
             WHEN MATCHED AND x.s = 'x' THEN UPDATE SET d = x.b \
             WHEN MATCHED THEN UPDATE SET d = t.e + 1 \
             WHEN NOT MATCHED THEN INSERT (a, d) VALUES (x.a, x.b)"
        ),
        [
            "a <- src.a: identity",
            "d <- src.b, t.e: expression",
            "e <- : generated",
            "filter src.s",
            "join src.a",
            "join t.a",
        ]
    );
    // Only deletes: no column is written.
    assert_eq!(
        recorded(
            &s,
            "MERGE INTO t USING src ON t.a = src.a WHEN MATCHED AND t.d > 5 THEN DELETE"
        ),
        ["filter t.d", "join src.a", "join t.a"]
    );
}

#[cfg(feature = "delta")]
#[test]
fn a_merge_with_stars_reads_through_a_source_query_over_two_tables() {
    let s = delta_session();
    block_on(s.sql("CREATE TABLE more (a INT, e INT)")).unwrap();
    block_on(s.sql("INSERT INTO more VALUES (1, 5)")).unwrap();
    assert_eq!(
        recorded(
            &s,
            "MERGE INTO t USING (SELECT src.a, src.b AS d, more.e FROM src JOIN more ON src.a = more.a) AS x \
             ON t.a = x.a WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        ),
        [
            "a <- src.a: identity",
            "d <- src.b: identity",
            "e <- more.e: identity",
            "join more.a",
            "join src.a",
            "join t.a",
        ]
    );
}

/// The rewrite reads a pinned source through a hidden table and a spilled one from a file: neither shows.
#[cfg(feature = "delta")]
#[test]
fn a_merge_maps_a_pinned_and_a_spilled_source_alike() {
    use crate::table_commands::merge_source::SourceKind;

    let s = delta_session();
    block_on(s.sql("CREATE TABLE pin (a INT, b INT) USING delta")).unwrap();
    block_on(s.sql("INSERT INTO pin VALUES (1, 4), (9, 9)")).unwrap();
    // A random column makes the source one that two reads would see differently.
    let copied = "SELECT a, b, uuid() AS u FROM pin";
    for (query, kind) in [
        ("SELECT * FROM pin", SourceKind::Pinned),
        (copied, SourceKind::Spilled),
    ] {
        let source = block_on(s.sql(query)).unwrap();
        let held = block_on(s.merge_source(&source, false)).unwrap();
        assert_eq!(held.kind, kind, "{query}");
    }
    for source in ["pin".to_owned(), format!("({copied})")] {
        let merge = format!(
            "MERGE INTO t USING {source} AS x ON t.a = x.a \
             WHEN MATCHED THEN UPDATE SET d = x.b WHEN NOT MATCHED THEN INSERT (a, d) VALUES (x.a, x.b)"
        );
        assert_eq!(
            recorded(&s, &merge),
            [
                "a <- pin.a: identity",
                "d <- pin.b: identity",
                "e <- : generated",
                "join pin.a",
                "join t.a",
            ],
            "{source}"
        );
    }
}

/// A failed statement, and any statement with the setting off, leaves no mapping.
#[cfg(feature = "delta")]
#[test]
fn row_level_writes_that_fail_or_are_not_asked_for_record_nothing() {
    let s = delta_session();
    let merge = "MERGE INTO t USING (SELECT 1 AS a UNION ALL SELECT 1) AS x ON t.a = x.a \
                 WHEN MATCHED THEN UPDATE SET d = x.a";
    let before = s.state.runtime.history.snapshot(None).len();
    let mapped = || {
        let rows = s.state.runtime.history.snapshot(None);
        rows[before..].iter().any(|r| r.column_lineage.is_some())
    };
    // Two source rows match the target's one.
    assert!(block_on(s.sql(merge)).is_err());
    assert!(block_on(s.sql("UPDATE t SET d = raise_error('no')")).is_err());
    assert!(!mapped());
    block_on(s.sql("SET krishiv.lineage.columns.enabled = false")).unwrap();
    for sql in [
        "UPDATE t SET d = a",
        "DELETE FROM t WHERE d = 99",
        "MERGE INTO t USING src ON t.a = src.a WHEN MATCHED THEN UPDATE SET d = src.b",
    ] {
        block_on(s.sql(sql)).unwrap();
    }
    assert!(!mapped());
}

#[cfg(feature = "delta")]
#[test]
fn a_merge_that_evolves_the_schema_maps_the_new_columns_clause_by_clause() {
    let dir = tempfile::tempdir().unwrap();
    let s = session();
    let create = format!(
        "CREATE TABLE t (a INT) USING delta LOCATION '{}'",
        dir.path().display()
    );
    block_on(s.sql(&create)).unwrap();
    assert_eq!(
        recorded(
            &s,
            "MERGE WITH SCHEMA EVOLUTION INTO t USING src ON t.a = src.a \
             WHEN MATCHED AND src.b > 0 THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        ),
        [
            "a <- src.a: identity",
            "b <- src.b: identity",
            "s <- src.s: identity",
            "filter src.b",
            "join src.a",
            "join t.a",
        ]
    );
}

#[cfg(feature = "delta")]
#[test]
fn a_merge_that_keeps_a_struct_field_reads_the_targets_column() {
    let s = session();
    let dir = tempfile::tempdir().unwrap();
    for (table, fields, value) in [
        ("m_src", "x: INT", "named_struct('x', 1)"),
        (
            "m_dst",
            "x: INT, y: STRING",
            "named_struct('x', 0, 'y', 'a')",
        ),
    ] {
        let at = dir.path().join(table);
        block_on(s.sql(&format!(
            "CREATE TABLE {table} (id INT, s STRUCT<{fields}>) USING delta LOCATION '{}'",
            at.display()
        )))
        .unwrap();
        block_on(s.sql(&format!("INSERT INTO {table} VALUES (1, {value})"))).unwrap();
    }
    let mapping = recorded(
        &s,
        "MERGE WITH SCHEMA EVOLUTION INTO m_dst t USING m_src u ON t.id = u.id \
         WHEN MATCHED THEN UPDATE SET *",
    );
    let kept = mapping.iter().find(|l| l.starts_with("s <- ")).unwrap();
    assert!(
        kept.contains("m_src.s") && kept.contains("m_dst.s"),
        "{mapping:?}"
    );
}
