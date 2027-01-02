// SPDX-License-Identifier: Apache-2.0
//! The plan-level functions of `krishiv-plan` over a wide corpus of SQL forms, lowered and analyzed: the normalized
//! and semantic plan hashes (`cache.rs`), the canonical encoding and structural hash (`encode.rs`), the plan display
//! (`display.rs`) and column lineage. Each is a pure function of the plan, so for every statement two independent
//! lowerings (and two analyses) must give the same value.
#![cfg(feature = "lower")]
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers sit outside #[test] fns"
)]

use std::collections::HashMap;

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::lineage::lineage;
use krishiv_plan::analyzer::testing::{block_on, context};
use krishiv_plan::analyzer::{
    AnalyzedPlan, Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
};
use krishiv_plan::cache::{
    CacheKey, normalized_plan_hash, normalized_subtree_hash, semantic_plan_hash,
    unversioned_subtree_hash,
};
use krishiv_plan::{Plan, SourceId};
use krishiv_sql::{ParserOptions, parse_and_lower};

fn col(name: &str, t: &str) -> TableColumn {
    TableColumn {
        name: name.to_owned(),
        data_type: krishiv_types::parse_data_type(t).unwrap(),
        nullable: true,
        char_varchar: None,
    }
}

/// `t(a, b, c, arr, ts, m, st)`, `u(a, x, ts)`, `q(k, a, ts, v)` and `tc` (collated strings) in
/// `spark_catalog.default`.
fn catalog() -> MemoryCatalog {
    MemoryCatalog::new("spark_catalog")
        .with_table(
            &["default"],
            "t",
            vec![
                col("a", "int"),
                col("b", "int"),
                col("c", "string"),
                col("arr", "array<int>"),
                col("ts", "timestamp"),
                col("m", "map<string,int>"),
                col("st", "struct<p:int,q:string>"),
            ],
            None,
        )
        .with_table(
            &["default"],
            "tc",
            vec![
                col("s1", "string collate UTF8_LCASE"),
                col("s2", "string collate UTF8_LCASE"),
                col("s3", "string collate UNICODE_CI"),
                col("s4", "string"),
            ],
            None,
        )
        .with_table(
            &["default"],
            "q",
            vec![
                col("k", "int"),
                col("a", "int"),
                col("ts", "timestamp"),
                col("v", "string"),
            ],
            None,
        )
        .with_table(
            &["default"],
            "u",
            vec![col("a", "int"), col("x", "int"), col("ts", "timestamp")],
            None,
        )
}

/// Lowers `sql`; an `ASOF:` prefix turns on `spark.sql.join.asofJoin.enabled`.
fn try_lower(sql: &str) -> Result<Plan, KrishivError> {
    let (asof_join, text) = match sql.strip_prefix("ASOF:") {
        Some(text) => (true, text),
        None => (false, sql),
    };
    let options = ParserOptions {
        asof_join,
        ..ParserOptions::default()
    };
    parse_and_lower(text, &options, SourceId(0)).map_err(|e| e.error)
}

fn lower(sql: &str) -> Plan {
    try_lower(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The unresolved plan's hashes, encoding and display are functions of the plan (the display shows a recursive
/// loop's raw id, taken from a process-wide counter).
fn check_unresolved(sql: &str) -> u128 {
    let (one, two) = (lower(sql), lower(sql));
    let h = normalized_plan_hash(&one);
    assert_eq!(h, normalized_plan_hash(&two), "{sql}");
    assert_eq!(semantic_plan_hash(&one), semantic_plan_hash(&two), "{sql}");
    assert_eq!(
        unversioned_subtree_hash(one.root()),
        unversioned_subtree_hash(two.root()),
        "{sql}"
    );
    assert!(!one.to_string().is_empty(), "{sql}");
    assert_eq!(one.canonical_encoding(), two.canonical_encoding(), "{sql}");
    if !sql.contains("RECURSIVE") {
        assert_eq!(one.to_string(), two.to_string(), "{sql}");
    }
    h
}

fn analyze(plan: &Plan) -> Result<AnalyzedPlan, krishiv_plan::analyzer::AnalysisError> {
    block_on(DefaultAnalyzer.analyze(plan, &context(catalog(), ResolutionConf::default())))
}

/// Statements that lower and analyze (`ASOF:` turns on `ASOF JOIN`).
const ANALYZED: &[&str] = &[
    "SELECT a, b FROM t WHERE a > 1 ORDER BY b DESC NULLS LAST LIMIT 3 OFFSET 1",
    "SELECT * EXCEPT (b, c) FROM t",
    "SELECT t.* FROM t",
    "SELECT DISTINCT a FROM t",
    "SELECT a, count(*) FILTER (WHERE b > 1) FROM t GROUP BY a HAVING count(*) > 0",
    "SELECT count(DISTINCT a), sum(b) FROM t",
    "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY a) FROM t",
    "SELECT transform(arr, x -> x + 1), filter(arr, (x, i) -> x > i) FROM t",
    "SELECT aggregate(arr, 0, (acc, x) -> acc + x, acc -> acc * 2) FROM t",
    "SELECT st.p, st.q, m['k'], arr[0] FROM t",
    "SELECT CAST(a AS STRING), TRY_CAST(c AS INT), a::BIGINT FROM t",
    "SELECT DATE '2020-01-02', TIMESTAMP '2020-01-02 03:04:05', X'0A0B', 1.5D, 2L FROM t",
    "SELECT INTERVAL '1' DAY, INTERVAL '2-3' YEAR TO MONTH FROM t",
    "SELECT (SELECT max(x) FROM u WHERE u.a = t.a) FROM t",
    "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a)",
    "SELECT a FROM t WHERE a IN (SELECT x FROM u)",
    "SELECT a FROM t WHERE (a, b) IN (SELECT a, x FROM u)",
    "SELECT a FROM t WHERE a NOT IN (1, 2, 3) AND c LIKE 'x%' AND b BETWEEN 1 AND 5",
    "SELECT CASE WHEN a > 1 THEN 'x' WHEN a < 0 THEN 'y' ELSE 'z' END, IF(a > 1, 1, 0) FROM t",
    "SELECT a, row_number() OVER (PARTITION BY b ORDER BY a) FROM t",
    "SELECT a, sum(b) OVER (ORDER BY a ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM t",
    "SELECT a, avg(b) OVER (ORDER BY a RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t",
    "SELECT a, lag(b, 2, 0) OVER w, lead(b) OVER w FROM t WINDOW w AS (ORDER BY a)",
    "SELECT a, b, sum(a) FROM t GROUP BY GROUPING SETS ((a), (b), ())",
    "SELECT a, b, grouping(a), grouping_id(a, b), count(*) FROM t GROUP BY ROLLUP (a, b)",
    "SELECT a, b, count(*) FROM t GROUP BY CUBE (a, b)",
    "SELECT * FROM (SELECT a, b FROM t) PIVOT (sum(b) FOR a IN (1 AS one, 2 AS two))",
    "SELECT * FROM (SELECT a, b, a AS c2 FROM t) UNPIVOT (v FOR k IN (b, c2))",
    "SELECT a, e FROM t LATERAL VIEW explode(arr) x AS e",
    "SELECT a, p, e FROM t LATERAL VIEW OUTER posexplode(arr) x AS p, e",
    "SELECT explode(m) FROM t",
    "SELECT inline(array(st)) FROM t",
    "SELECT json_tuple(c, 'k1', 'k2') FROM t",
    "SELECT * FROM t JOIN u ON t.a = u.a",
    "SELECT * FROM t LEFT JOIN u USING (a)",
    "SELECT * FROM t NATURAL JOIN u",
    "SELECT * FROM t CROSS JOIN u",
    "SELECT * FROM t FULL OUTER JOIN u ON t.a = u.x AND t.b > 1",
    "SELECT * FROM t LEFT SEMI JOIN u ON t.a = u.a",
    "SELECT * FROM t LEFT ANTI JOIN u ON t.a = u.a",
    "SELECT * FROM t, LATERAL (SELECT x FROM u WHERE u.a = t.a)",
    "SELECT a FROM t UNION SELECT x FROM u",
    "SELECT a FROM t UNION ALL SELECT x FROM u",
    "SELECT a FROM t INTERSECT SELECT x FROM u",
    "SELECT a FROM t EXCEPT ALL SELECT x FROM u",
    "WITH q AS (SELECT a FROM t), r AS (SELECT a FROM q) SELECT * FROM q JOIN r USING (a)",
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT n FROM r",
    "SELECT * FROM VALUES (1, 'a'), (2, 'b') AS v(k, s)",
    "SELECT * FROM range(10)",
    "SELECT * FROM explode(array(1, 2, 3))",
    "SELECT window(ts, '10 minutes'), count(*) FROM t GROUP BY window(ts, '10 minutes')",
    "SELECT window(ts, '10 minutes', '5 minutes'), count(*) FROM t GROUP BY 1",
    "SELECT session_window(ts, '5 minutes'), count(*) FROM t GROUP BY session_window(ts, '5 minutes')",
    "SELECT named_struct('x', a, 'y', c), struct(a, b), array(a, b), map(c, a) FROM t",
    "SELECT input_file_name(), input_file_block_start() FROM t",
    "SELECT coalesce(a, b, 0), nvl(c, 'z'), nullif(a, b), a <=> b FROM t",
    "SELECT /*+ BROADCAST(u) */ * FROM t JOIN u ON t.a = u.a",
    "SELECT * FROM t TABLESAMPLE (10 PERCENT)",
    "SELECT a FROM t CLUSTER BY a",
    "SELECT a FROM t DISTRIBUTE BY a SORT BY b",
    "SELECT max_by(a, b), min_by(c, a), collect_list(a), collect_set(b) FROM t",
    "SELECT first(a) IGNORE NULLS, last(b) FROM t",
    "SELECT mask(c, upperChar => 'X') FROM t",
    "SELECT a FROM t QUALIFY row_number() OVER (ORDER BY a) = 1",
    "FROM t |> WHERE a > 1 |> SELECT a, b |> EXTEND a + b AS s |> AGGREGATE sum(s) GROUP BY a",
    "FROM t |> SET a = a + 1 |> DROP c |> AS q |> SELECT q.a",
    "SELECT * FROM t WHERE ts > current_timestamp() - INTERVAL 1 HOUR",
    "SELECT stack(2, a, b, b, a) FROM t",
    "SELECT a FROM t ORDER BY ALL",
    "SELECT a, b FROM t GROUP BY ALL",
    "SELECT * FROM (SELECT a, b FROM t) PIVOT (sum(b) FOR a IN (1, 2)) ORDER BY 1",
    "SELECT * FROM (SELECT a, b, c FROM t) PIVOT (sum(b) AS s, max(c) AS mx FOR a IN (1 AS one, 2 AS two))",
    "SELECT * FROM (SELECT a, b, c FROM t) PIVOT (sum(b) FOR (a, c) IN ((1, 'x') AS p1, (2, 'y') AS p2))",
    "SELECT * FROM t PIVOT (sum(b) FOR a IN (1, 2))",
    "SELECT * FROM (SELECT a, b FROM t) PIVOT (sum(b) + 1 FOR a IN (1))",
    "SELECT * FROM (SELECT a, b, a AS c2 FROM t) UNPIVOT INCLUDE NULLS (v FOR k IN (b AS bb, c2 AS cc))",
    "SELECT * FROM (SELECT a, b, a AS c2 FROM t) UNPIVOT ((v1, v2) FOR k IN ((a, b) AS ab, (c2, b) AS cb))",
    "SELECT * FROM (SELECT a, c FROM t) UNPIVOT (v FOR k IN (a, c))",
    "SELECT * EXCEPT (st.p) FROM t",
    "SELECT st.* FROM t",
    "SELECT struct(*) FROM t",
    "SELECT window(c, '10 minutes') FROM t",
    "SELECT window(ts, '10 minutes', '5 minutes', '1 minute') FROM t",
    "SELECT session_window(ts, c), count(*) FROM t GROUP BY 1",
    "SELECT session_window(ts, CASE WHEN a > 1 THEN '5 minutes' ELSE '10 minutes' END), count(*) FROM t GROUP BY 1",
    "SELECT window(ts, '10 minutes').start, window(ts, '10 minutes').end, count(*) FROM t GROUP BY window(ts, '10 minutes')",
    "SELECT a FROM t WHERE window(ts, '10 minutes').start > ts",
    "SELECT window(ts, 1000000) FROM t",
    "SELECT a, sum(b) OVER (ORDER BY ts RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) FROM t",
    "SELECT a, sum(b) OVER (ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t",
    "SELECT a, ntile(2) OVER (ORDER BY a), percent_rank() OVER (ORDER BY a), cume_dist() OVER (ORDER BY a), dense_rank() OVER (ORDER BY a), rank() OVER (ORDER BY a) FROM t",
    "SELECT a, nth_value(b, 2) IGNORE NULLS OVER (ORDER BY a) FROM t",
    "SELECT a, first_value(b) OVER (PARTITION BY a ORDER BY b ROWS 2 PRECEDING) FROM t",
    "SELECT a, sum(sum(b)) OVER (ORDER BY a) FROM t GROUP BY a",
    "SELECT a, sum(b) FILTER (WHERE a > 1) OVER (ORDER BY a) FROM t",
    "SELECT a, lag(b, 1, 'x') OVER (ORDER BY a) FROM t",
    "SELECT a, lead(b, -1) OVER (ORDER BY a) FROM t",
    "SELECT a FROM t QUALIFY sum(b) OVER (PARTITION BY a) > 1 AND a > 0",
    "SELECT a, count(*) FROM t GROUP BY a QUALIFY rank() OVER (ORDER BY count(*)) = 1",
    "SELECT DISTINCT a, b FROM t ORDER BY a + b",
    "SELECT a FROM t GROUP BY a ORDER BY count(*) DESC, max(b)",
    "SELECT percentile(a, 0.5), percentile(a, array(0.25, 0.75)), percentile_approx(a, 0.5, 100), median(a) FROM t",
    "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY a DESC) FROM t",
    "SELECT mode() WITHIN GROUP (ORDER BY a) FROM t",
    "SELECT listagg(c, ',') WITHIN GROUP (ORDER BY a) FROM t",
    "SELECT string_agg(DISTINCT c, ',') FROM t",
    "SELECT round(1.2345, 2), round(a, 1.5), bround(a, -1), round(a, 2 + 1) FROM t",
    "SELECT round(a, 'x') FROM t",
    "SELECT a FROM t LIMIT 1 + 2 OFFSET 2 * 1",
    "SELECT a FROM t TABLESAMPLE (5 ROWS)",
    "SELECT a FROM t TABLESAMPLE (BUCKET 1 OUT OF 4)",
    "SELECT a FROM t TABLESAMPLE (BUCKET 1 OUT OF 4) REPEATABLE (7)",
    "SELECT k, v FROM t LATERAL VIEW explode(m) x AS k, v",
    "SELECT * FROM t LATERAL VIEW inline(array(st)) x",
    "SELECT * FROM t LATERAL VIEW json_tuple(c, 'k') x AS j",
    "SELECT * FROM t LATERAL VIEW stack(2, a, b) x AS s",
    "SELECT explode(arr), explode(arr) FROM t",
    "SELECT a, explode(arr) FROM t GROUP BY a, arr",
    "SELECT posexplode_outer(arr), explode_outer(m) FROM t",
    "SELECT inline_outer(array(st)) FROM t",
    "SELECT explode(array()) FROM t",
    "SELECT * FROM range(1, 10, 2, 3)",
    "SELECT * FROM inline(array(struct(1, 'a')))",
    "SELECT * FROM posexplode(array(1, 2)) AS p(i, v)",
    r#"SELECT * FROM json_tuple('{"a":1}', 'a')"#,
    "SELECT * FROM stack(2, 1, 2)",
    "SELECT * FROM t JOIN LATERAL explode(arr) e(v) ON true",
    "SELECT * FROM range(3) r JOIN LATERAL (SELECT r.id + 1 AS n) ON true",
    "SELECT (SELECT a FROM u) FROM t",
    "SELECT (SELECT sum(x) FROM u WHERE u.a > t.a) FROM t",
    "SELECT (SELECT x FROM u WHERE u.a = t.a LIMIT 1) FROM t",
    "SELECT (SELECT max(x) FROM u WHERE u.a = t.a GROUP BY u.a) FROM t",
    "SELECT (SELECT count(*) FROM u WHERE u.a = t.a) FROM t",
    "SELECT (SELECT max(x) FROM u WHERE u.a = t.a AND u.x > t.b) FROM t",
    "SELECT (SELECT max(x) FROM u WHERE u.a + 1 = t.a) FROM t",
    "SELECT a FROM t WHERE a = (SELECT max(x) FROM u)",
    "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a > t.a)",
    "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.a = t.a AND u.x = t.b)",
    "SELECT a FROM t WHERE a IN (SELECT x FROM u WHERE u.a = t.b)",
    "SELECT a FROM t WHERE a NOT IN (SELECT x FROM u WHERE u.a = t.b)",
    "SELECT a FROM t WHERE c IN (SELECT ts FROM u)",
    "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a) OR a > 1",
    "SELECT a IN (SELECT x FROM u) FROM t",
    "SELECT EXISTS (SELECT 1 FROM u WHERE u.a = t.a) FROM t",
    "SELECT a FROM t GROUP BY a HAVING a IN (SELECT x FROM u)",
    "SELECT a FROM t GROUP BY a HAVING max(b) > (SELECT max(x) FROM u WHERE u.a = t.a)",
    "SELECT sum((SELECT max(x) FROM u)) FROM t",
    "SELECT a FROM t WHERE a IN (SELECT max(x) FROM u GROUP BY a HAVING count(*) > t.b)",
    "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a LIMIT 1)",
    "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a ORDER BY x)",
    "SELECT a FROM t WHERE EXISTS (SELECT x FROM u WHERE u.a = t.a UNION SELECT a FROM u)",
    "SELECT a FROM t WHERE EXISTS (SELECT row_number() OVER (ORDER BY x) FROM u WHERE u.a = t.a)",
    "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u JOIN t t2 ON u.a = t2.a WHERE t2.b = t.b)",
    "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u LEFT JOIN t t2 ON u.a = t.a)",
    "WITH q AS (SELECT a FROM t) SELECT (SELECT max(a) FROM q) FROM q",
    "WITH q AS (SELECT a FROM t) SELECT * FROM t WHERE a IN (SELECT a FROM q)",
    "WITH q AS (SELECT * FROM q) SELECT * FROM q",
    "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r) SELECT * FROM r LIMIT 3",
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n FROM r JOIN r r2 USING (n)) SELECT n FROM r",
    "WITH RECURSIVE r(n) MAX RECURSION LEVEL 5 AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT n FROM r",
    "SELECT c FROM t UNION SELECT ts FROM u",
    "SELECT arr FROM t INTERSECT SELECT arr FROM t",
    "SELECT a FROM t MINUS SELECT x FROM u",
    "SELECT a FROM t INTERSECT ALL SELECT x FROM u",
    "SELECT CAST(c AS CHAR(3)), CAST(c AS VARCHAR(2)) FROM t",
    "SELECT a FROM t WHERE c = CAST('x' AS CHAR(5))",
    "SELECT * FROM VALUES (1), ('x') AS v(k)",
    "SELECT /*+ REPARTITION(3, a) */ a FROM t",
    "SELECT /*+ COALESCE(2) */ a FROM t",
    "SELECT /*+ REPARTITION_BY_RANGE(a) */ a FROM t",
    "SELECT /*+ REBALANCE(a) */ a FROM t",
    "SELECT /*+ SHUFFLE_HASH(u), MERGE(t) */ * FROM t JOIN u USING (a)",
    "SELECT /*+ NOPE(t) */ * FROM t",
    "SELECT /*+ BROADCAST(zz) */ * FROM t",
    "SELECT a FROM t DISTRIBUTE BY rand()",
    "SELECT a FROM t DISTRIBUTE BY arr",
    "SELECT m FROM t GROUP BY m",
    "SELECT * FROM t JOIN u ON (SELECT 1) = 1",
    "SELECT * FROM t RIGHT JOIN u USING (a)",
    "SELECT * FROM t FULL JOIN u USING (a)",
    "SELECT * FROM t LEFT SEMI JOIN u USING (a)",
    "SELECT * FROM t NATURAL LEFT JOIN u",
    "SELECT input_file_name() FROM t JOIN u ON t.a = u.a",
    "SELECT input_file_name() FROM (SELECT a FROM t UNION ALL SELECT a FROM u)",
    "SELECT input_file_name(), count(*) FROM t GROUP BY 1",
    "SELECT input_file_block_length() FROM t LEFT JOIN u USING (a)",
    "SELECT a FROM t WHERE input_file_name() LIKE '%x'",
    "SELECT input_file_name() FROM t, u",
    "SELECT input_file_name() FROM range(3)",
    "SELECT (SELECT input_file_name() FROM u LIMIT 1) FROM t",
    "WITH q AS (SELECT a FROM t) SELECT input_file_name() FROM q JOIN q q2 USING (a)",
    "SELECT nvl2(a, b, c), decode(a, 1, 'one', 2, 'two', 'many'), greatest(a, b), least(a, b, 3) FROM t",
    "SELECT CASE a WHEN 'x' THEN 1 END FROM t",
    "SELECT coalesce(a, c), coalesce(arr, array()), coalesce(m, map()) FROM t",
    "SELECT ifnull(a, 'x'), nanvl(1.0, 2.0) FROM t",
    "SELECT a LIKE ANY ('x%', 'y%'), c NOT LIKE ALL ('%x'), c RLIKE '^a', c ILIKE 'A%' FROM t",
    "SELECT c LIKE 'a!_%' ESCAPE '!' FROM t",
    "SELECT c LIKE 'a' ESCAPE 'xx' FROM t",
    "SELECT c LIKE a FROM t",
    "SELECT c REGEXP '[' FROM t",
    "SELECT 1Y, 2S, 3BD, 1e10, -0.0, 9223372036854775807, 9223372036854775808, -9223372036854775808 FROM t",
    "SELECT TIMESTAMP_NTZ '2020-01-01 00:00:00', TIMESTAMP_LTZ '2020-01-01 00:00:00', INTERVAL '1 2:03:04' DAY TO SECOND FROM t",
    "SELECT array(1, 'a'), map(1, 'a', 2, 'b'), map_from_arrays(array(1), array('x')), array(array(1), array(2, 3)) FROM t",
    "SELECT struct(a AS x, b AS y).x FROM t",
    "SELECT m.k FROM t",
    "SELECT st['p'] FROM t",
    "SELECT element_at(arr, 1), element_at(m, 'k'), try_element_at(arr, 5), arr[a] FROM t",
    "SELECT exists(arr, x -> x > 1), forall(arr, x -> x IS NULL), zip_with(arr, arr, (x, y) -> x + y), map_filter(m, (k, v) -> v > 1), transform_keys(m, (k, v) -> upper(k)), transform_values(m, (k, v) -> v * 2) FROM t",
    "SELECT array_sort(arr, (l, r) -> CASE WHEN l < r THEN -1 WHEN l > r THEN 1 ELSE 0 END) FROM t",
    "SELECT transform(arr, x -> (SELECT max(x) FROM u)) FROM t",
    "SELECT transform(arr, x -> transform(arr, y -> x + y)) FROM t",
    "SELECT `a` FROM t",
    "SELECT T.A FROM T",
    "SELECT * FROM spark_catalog.default.t",
    "SELECT p FROM t x (p, q, r, s, v, w, z)",
    "SELECT a AS x, x + 1 FROM t",
    "SELECT a + 1 AS x FROM t ORDER BY x",
    "SELECT a + 1 AS x FROM t GROUP BY x",
    "SELECT sum(a) AS s FROM t HAVING s > 1",
    "SELECT a, a FROM t ORDER BY a",
    "SELECT CAST(arr AS STRING), CAST(m AS STRING), CAST(st AS STRING), CAST(ts AS DATE), CAST(c AS BINARY) FROM t",
    "SELECT CAST(m AS MAP<STRING, STRING>), CAST(arr AS ARRAY<STRING>) FROM t",
    "SELECT CAST(a AS DECIMAL(5, 2)), CAST(c AS DECIMAL(38, 10)), CAST(1.5 AS INTERVAL DAY) FROM t",
    "SELECT a / 0, a DIV 2, a % 3, -a, ~a, a & b, a | b, a ^ b, a << 2, a >> 1, a >>> 1 FROM t",
    "SELECT NOT c FROM t",
    "SELECT current_date(), current_timestamp(), now(), current_user(), current_database(), current_catalog() FROM t",
    "SELECT rand(), randn(1), uuid(), shuffle(arr), monotonically_increasing_id(), spark_partition_id() FROM t",
    "SELECT a FROM t WHERE rand() > 0.5 GROUP BY a",
    "SELECT a, rand() FROM t GROUP BY a",
    "SELECT typeof(a), typeof(arr), hash(a, c), xxhash64(c), md5(c), sha2(c, 256), crc32(c) FROM t",
    r#"SELECT from_json(c, 'a INT'), to_json(st), schema_of_json('{"a":1}'), get_json_object(c, '$.a'), from_csv(c, 'a INT') FROM t"#,
    "SELECT regexp_extract(c, '(a)', 1), regexp_replace(c, 'a', 'b'), split(c, ','), substring(c, 1, 2), substr(c FROM 2 FOR 3), trim(BOTH 'x' FROM c), position('a' IN c), overlay(c PLACING 'x' FROM 1) FROM t",
    "SELECT regexp_extract(c, '(a)', 5) FROM t",
    "SELECT to_date(c), to_timestamp(c, 'yyyy'), date_format(ts, 'yyyy-MM'), unix_timestamp(ts), from_unixtime(1), date_add(ts, 1), datediff(ts, ts), months_between(ts, ts), trunc(ts, 'MM'), date_trunc('HOUR', ts) FROM t",
    "SELECT date_format(ts, 'q q') FROM t",
    "SELECT make_date(2020, 1, 1), make_timestamp(2020, 1, 1, 0, 0, 0), make_interval(1, 2), timestampadd(DAY, 1, ts), timestampdiff(HOUR, ts, ts), date_diff(DAY, ts, ts) FROM t",
    "SELECT sequence(1, 5), slice(arr, 1, 2), array_contains(arr, 1), array_distinct(arr), flatten(array(arr)), arrays_zip(arr, arr), sort_array(arr, false), array_join(arr, ','), size(m), map_keys(m), map_values(m), map_entries(m), cardinality(arr) FROM t",
    "SELECT a, b FROM t GROUP BY GROUPING SETS (a, (a, b)) HAVING grouping(a) = 0",
    "SELECT a, b, sum(a) FROM t GROUP BY a, ROLLUP (b), CUBE (c)",
    "SELECT a, sum(a) FROM t GROUP BY GROUPING SETS ((a), (a))",
    "SELECT a FROM t GROUP BY ROLLUP (a, (b, c))",
    "SELECT a, count(*) FROM t GROUP BY a WITH ROLLUP",
    "SELECT a, count(*) FROM t GROUP BY a WITH CUBE",
    "FROM t SELECT a WHERE b > 1",
    "FROM t |> ORDER BY a |> LIMIT 2 OFFSET 1",
    "FROM t |> JOIN u USING (a)",
    "FROM t |> UNION ALL (SELECT a, b, c, arr, ts, m, st FROM t)",
    "FROM t |> TABLESAMPLE (10 PERCENT)",
    "FROM t |> PIVOT (sum(b) FOR a IN (1, 2))",
    "FROM t |> UNPIVOT (v FOR k IN (a, b))",
    "FROM t |> AGGREGATE count(*)",
    "FROM t |> AGGREGATE GROUP BY a",
    "FROM t |> SELECT sum(a)",
    "FROM t |> EXTEND sum(a) OVER () AS s",
    "FROM t |> AS x |> SELECT x.a",
    "VALUES (1, 2), (3, 4)",
    "VALUES (1), (2) ORDER BY 1 LIMIT 1",
    "TABLE t",
    "SELECT * FROM t WITH ('k' = 'v')",
    "SELECT stack(3, a, b) FROM t",
    "SELECT posexplode(m) FROM t",
    "SELECT a FROM t ORDER BY a NULLS FIRST, b DESC NULLS FIRST, c ASC NULLS LAST",
    "SELECT a FROM t SORT BY a",
    "SELECT a, sum(b) FROM t GROUP BY ALL ORDER BY ALL",
    "SELECT sum(b) FROM t GROUP BY ALL",
    "SELECT a, sum(b) + a FROM t GROUP BY ALL",
    "SELECT count(1), count(a, b), count(DISTINCT a, b), count(*) FILTER (WHERE true) FROM t",
    // The precision left out is a constant, which the rewrite of a filtered DISTINCT leaves in the call.
    "SELECT count(DISTINCT a) FILTER (WHERE b > 1), approx_count_distinct(c) FROM t",
    "SELECT avg(c), sum(c), stddev(a), variance(a), corr(a, b), covar_pop(a, b), regr_slope(a, b), kurtosis(a), skewness(a) FROM t",
    "SELECT bool_and(a > 1), every(a > 1), some(a > 1), bit_and(a), bit_or(a), bit_xor(a), any_value(c) FROM t",
    "SELECT array_agg(a), collect_list(DISTINCT a), first_value(a), last_value(a) FROM t",
    "SELECT a FROM t WHERE a = 1 AND b = 2 OR c = 'x' AND NOT (a <=> NULL)",
    "SELECT a IS NULL, a IS NOT NULL, c IS DISTINCT FROM 'x', (a > 1) IS TRUE, (a > 1) IS NOT FALSE, (a > 1) IS UNKNOWN FROM t",
    "SELECT a IN (1, NULL, 'x') FROM t",
    "SELECT least(s1, s2), greatest(s1, s2, s1), nullif(s1, s2) FROM tc",
    "SELECT least(s1, 'A'), greatest('b', s1), nullif(s1, 'x') FROM tc",
    "SELECT contains(s1, s2), startswith(s1, s2), endswith(s1, 'İ'), locate('a', s1), instr(s1, 'a'), replace(s1, 'a', 'b'), split_part(s1, ',', 1), substring_index(s1, ',', 1) FROM tc",
    "SELECT s1, count(*) FROM tc GROUP BY s1",
    "SELECT DISTINCT s1 FROM tc",
    "SELECT s1 FROM tc ORDER BY s1",
    "SELECT s1 FROM tc INTERSECT SELECT s2 FROM tc",
    "SELECT * FROM tc t1 JOIN tc t2 ON t1.s1 = t2.s2",
    "SELECT * FROM tc t1 JOIN tc t2 USING (s1)",
    "SELECT collation(s1), collation(s4), collation(s3) FROM tc",
    "SELECT CASE s1 WHEN 'a' THEN 1 END, coalesce(s1, s2), if(true, s1, s2), array(s1, s2), map(s1, 1) FROM tc",
    "SELECT s1 || s2, concat(s1, s4), concat_ws(',', s1, s2) FROM tc",
    "SELECT a FROM t WHERE c IN (SELECT s1 FROM tc)",
    "SELECT s1 FROM tc WHERE s1 IN (SELECT c FROM t)",
    "SELECT s1 FROM tc WHERE (s1, s2) IN (SELECT s2, s1 FROM tc)",
    "SELECT s1 FROM tc WHERE s1 NOT IN (SELECT s4 FROM tc)",
    "SELECT s1 FROM tc WHERE EXISTS (SELECT 1 FROM tc t2 WHERE t2.s2 = tc.s1)",
    "SELECT (SELECT max(s2) FROM tc t2 WHERE t2.s1 = tc.s1) FROM tc",
    "SELECT s1, row_number() OVER (PARTITION BY s1 ORDER BY s2) FROM tc",
    "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts) ON t.a = q.k",
    "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.ts <= q.ts) ON t.a = q.k",
    "ASOF:SELECT * FROM t LEFT ASOF JOIN q MATCH_CONDITION (t.ts > q.ts) ON t.a = q.k",
    "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.ts < q.ts) USING (a)",
    "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.a >= q.a)",
    "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (q.ts <= t.ts) ON t.a = q.k",
    "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts + INTERVAL 1 DAY) ON t.a = q.k",
    "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts) ON t.a = q.k AND t.b > 1",
    "ASOF:SELECT * FROM t ASOF JOIN (SELECT * FROM q) q2 MATCH_CONDITION (t.ts >= q2.ts) ON t.a = q2.k",
    "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts) ON t.a = q.k JOIN u ON u.a = t.a",
    "ASOF:SELECT input_file_name() FROM t ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts) ON t.a = q.k",
    "ASOF:WITH x AS (SELECT * FROM t) SELECT * FROM x ASOF JOIN q MATCH_CONDITION (x.ts >= q.ts) ON x.a = q.k",
    "SELECT date_add(DATE '2020-01-01', 'x') FROM t",
    "SELECT date_add(ts, a), date_sub(c, b), date_add(DATE '2020-01-01', CAST(1 AS SMALLINT)) FROM t",
    "SELECT 1 + DATE '2020-01-01' FROM t",
    "SELECT s3 FROM tc",
    "SELECT array(s3) FROM tc",
    "SELECT named_struct('x', s3) FROM tc",
    "SELECT (SELECT max(x) FROM u WHERE u.a = t.a + 1) FROM t",
    "SELECT (SELECT max(x) FROM u WHERE u.a = t.a AND u.x = t.b + t.a) FROM t",
    "SELECT (SELECT max(x) FROM u WHERE u.a = abs(t.a)) FROM t",
    "SELECT (SELECT max(x) FROM u WHERE u.ts = t.ts AND u.a = t.a) FROM t",
    "SELECT (SELECT max(x) FROM u WHERE u.a = t.st.p) FROM t",
    "SELECT (SELECT max(x) FROM u WHERE u.a = t.arr[0]) FROM t",
    "SELECT (SELECT max(x) FROM u WHERE u.a = size(t.arr)) FROM t",
    "SELECT a FROM t WHERE b > (SELECT max(x) FROM u WHERE u.a = t.a + t.b)",
    "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a + t.a > 3)",
    "SELECT a FROM t WHERE a IN (SELECT x FROM u WHERE u.a = t.a * 2)",
    "WITH q AS (SELECT a, x FROM u) SELECT (SELECT max(q.x) FROM q JOIN q q2 USING (a) WHERE q.a = t.a) FROM t",
    "WITH q AS (SELECT a, x FROM u) SELECT a FROM t WHERE EXISTS (SELECT 1 FROM q JOIN q q2 USING (a) WHERE q.a = t.a)",
    "WITH q AS (SELECT a, x, rand() AS r FROM u) SELECT (SELECT max(q.x) FROM q JOIN q q2 USING (a) WHERE q.a = t.a) FROM t",
    "WITH q AS (SELECT a, x FROM u) SELECT (SELECT count(*) FROM q WHERE q.a = t.a) + (SELECT count(*) FROM q WHERE q.x = t.b) FROM t",
    "WITH q AS (SELECT a, x FROM u WHERE x > 1) SELECT a FROM t WHERE a IN (SELECT a FROM q UNION ALL SELECT x FROM q)",
    "WITH q AS (SELECT a, count(*) AS c FROM t GROUP BY a ORDER BY a LIMIT 5 OFFSET 1) SELECT * FROM q JOIN q q2 USING (a)",
    "WITH q AS (SELECT a FROM t TABLESAMPLE (10 PERCENT)) SELECT * FROM q JOIN q q2 USING (a)",
    "WITH q AS (SELECT a FROM t DISTRIBUTE BY a) SELECT * FROM q JOIN q q2 USING (a)",
    "WITH q AS (SELECT a, b FROM t ORDER BY b) SELECT * FROM q JOIN q q2 USING (a)",
    "WITH q AS (SELECT a, sum(b) AS s FROM t GROUP BY a) SELECT * FROM q JOIN q q2 USING (a) JOIN q q3 USING (a)",
    "WITH q AS (SELECT a, e FROM t LATERAL VIEW explode(arr) x AS e) SELECT * FROM q JOIN q q2 USING (a)",
    "WITH q AS (SELECT a, row_number() OVER (ORDER BY b) AS rn FROM t) SELECT * FROM q JOIN q q2 USING (a)",
    "WITH q AS (SELECT DISTINCT a FROM t) SELECT * FROM q JOIN q q2 USING (a)",
    "WITH q AS (SELECT a FROM t UNION SELECT x FROM u) SELECT * FROM q JOIN q q2 USING (a)",
    "WITH q AS (SELECT * FROM VALUES (1), (2) AS v(a)) SELECT * FROM q JOIN q q2 USING (a)",
    "WITH q AS (SELECT a, b, grouping_id() AS g FROM t GROUP BY ROLLUP (a, b)) SELECT * FROM q JOIN q q2 USING (a)",
    "WITH q AS (SELECT * FROM (SELECT a, b FROM t) PIVOT (sum(b) FOR a IN (1 AS one))) SELECT * FROM q, q q2",
    "WITH q AS (SELECT a FROM t WHERE a IN (SELECT x FROM u)) SELECT * FROM q JOIN q q2 USING (a)",
    "WITH q AS (SELECT a, (SELECT max(x) FROM u WHERE u.a = t.a) AS m FROM t) SELECT * FROM q JOIN q q2 USING (a)",
    "SELECT /*+ BROADCAST(x) */ * FROM (SELECT * FROM t TABLESAMPLE (10 PERCENT)) x JOIN u USING (a)",
    "SELECT /*+ BROADCAST(x) */ * FROM (SELECT a, e FROM t LATERAL VIEW explode(arr) l AS e) x JOIN u USING (a)",
    "SELECT /*+ BROADCAST(x) */ * FROM (FROM t |> WHERE a > 1) x JOIN u USING (a)",
    "SELECT /*+ BROADCAST(x) */ * FROM (WITH w AS (SELECT a FROM t) SELECT * FROM w) x JOIN u USING (a)",
    "SELECT /*+ MERGE(x) */ * FROM (SELECT /*+ BROADCAST(u) */ t.a FROM t JOIN u USING (a)) x JOIN u USING (a)",
    "SELECT /*+ BROADCAST(x) */ * FROM (SELECT * FROM t x2) x JOIN u USING (a)",
    "SELECT /*+ BROADCAST(q) */ * FROM t JOIN (SELECT a FROM u GROUP BY a) q USING (a)",
    "SELECT /*+ BROADCAST(q) */ * FROM t JOIN (SELECT DISTINCT a FROM u) q USING (a)",
    "SELECT /*+ BROADCAST(q) */ * FROM t JOIN (SELECT a FROM u ORDER BY a LIMIT 3) q USING (a)",
    "SELECT /*+ BROADCAST(q) */ * FROM t JOIN (SELECT a FROM u UNION ALL SELECT a FROM t) q USING (a)",
    "SELECT /*+ BROADCAST(q) */ * FROM t JOIN (SELECT a, rank() OVER (ORDER BY x) r FROM u) q USING (a)",
    "SELECT /*+ REPARTITION(2) */ /*+ COALESCE(3) */ a FROM t",
    "SELECT /*+ REPARTITION(a) */ a FROM t",
    "SELECT /*+ REBALANCE(3) */ a FROM t",
    "SELECT /*+ BROADCASTJOIN(u), MAPJOIN(t), SHUFFLE_REPLICATE_NL(u), MERGEJOIN(u) */ * FROM t JOIN u USING (a)",
    "SELECT /*+ BROADCAST(default.u) */ * FROM t JOIN u USING (a)",
    "SELECT /*+ BROADCAST(spark_catalog.default.u) */ * FROM t JOIN u USING (a)",
    "SELECT /*+ BROADCAST(t, u) */ * FROM t JOIN u USING (a)",
    "SELECT /*+ BROADCAST */ * FROM t JOIN u USING (a)",
    "SELECT * FROM stack(1, 1, 'a')",
    "SELECT * FROM stack(2, 1, 'a', 2, 'b') AS s(n, l)",
    "SELECT * FROM inline(array(struct(1, 'a'), struct(2, 'b'))) AS i(n, l)",
    "SELECT * FROM explode(map('a', 1))",
    "SELECT * FROM posexplode(array('x'))",
    "SELECT * FROM explode_outer(array())",
    r#"SELECT * FROM json_tuple('{"a":1,"b":2}', 'a', 'b') AS j(x, y)"#,
    "SELECT * FROM range(5) WHERE id > 2",
    "SELECT * FROM range(2) r1, range(3) r2",
    "SELECT * FROM range(1, 4) AS r(n)",
    "SELECT * FROM range(1.5)",
];

/// Statements whose analysis depends on the build: `UNICODE` / `UNICODE_CI` comparisons, sorts, groups and keys need the
/// ICU collation kernels (krishiv-plan feature `collations-icu`, which other workspace crates turn on, so a workspace
/// build such as the coverage job has them), else they are refused by name.
const BUILD_DEPENDENT: &[&str] = &[
    "SELECT least(s3, s3), greatest(s3, s3), nullif(s3, s3) FROM tc",
    "SELECT s1 = s2 COLLATE UNICODE FROM tc",
    "SELECT * FROM tc WHERE s1 > 'a' AND s3 < 'Z'",
    "SELECT DISTINCT s3 FROM tc",
    "SELECT s3, count(*) FROM tc GROUP BY s3",
    "SELECT upper(s3), s3 IS NULL FROM tc",
    "SELECT s3 FROM tc ORDER BY s3",
    "SELECT DISTINCT s3, s4 FROM tc",
    "SELECT * FROM tc t1 JOIN tc t2 ON t1.s3 = t2.s3",
    "SELECT s3 FROM tc UNION SELECT s3 FROM tc",
    "SELECT count(DISTINCT s3) FROM tc",
];

/// Statements that lower but fail analysis, with the class they fail with.
const REJECTED: &[(&str, ErrorClass)] = &[
    // The in-memory catalog has no versions.
    (
        "SELECT * FROM t VERSION AS OF 1",
        ErrorClass::UnsupportedFeatureTimeTravel,
    ),
    (
        "SELECT * FROM t TIMESTAMP AS OF '2020-01-01'",
        ErrorClass::UnsupportedFeatureTimeTravel,
    ),
    (
        "SELECT * FROM t@v1",
        ErrorClass::UnsupportedFeatureTimeTravel,
    ),
    // Spark 4.2.0 / 4.3.0 runs (#1195): no aggregate or window in a join condition.
    (
        "SELECT * FROM t JOIN u ON sum(t.a) > 1",
        ErrorClass::UnsupportedExprForOperator,
    ),
    (
        "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts) ON sum(t.a) = 1",
        ErrorClass::UnsupportedExprForOperator,
    ),
    (
        "SELECT * FROM (SELECT a, b FROM t) PIVOT (b FOR a IN (1, 2))",
        ErrorClass::LegacyErrorTemp1006,
    ),
    (
        "SELECT * FROM (SELECT a, b FROM t) PIVOT (sum(b) FOR a IN (x))",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT * FROM (SELECT a, b FROM t) PIVOT (sum(b) FOR zz IN (1))",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT * FROM (SELECT a, b FROM t) PIVOT (sum(b) FOR a IN (rand()))",
        ErrorClass::NonLiteralPivotValues,
    ),
    (
        "SELECT * FROM t UNPIVOT (v FOR k IN (zz))",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT * EXCEPT (zz) FROM t",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT * EXCEPT (a, a) FROM t",
        ErrorClass::ExceptOverlappingColumns,
    ),
    ("SELECT q.* FROM t", ErrorClass::CannotResolveStarExpand),
    ("SELECT zz.* FROM t", ErrorClass::CannotResolveStarExpand),
    ("SELECT a.* FROM t", ErrorClass::LegacyErrorTemp1050),
    (
        "SELECT * FROM t WHERE * > 1",
        ErrorClass::InvalidUsageOfStarOrRegex,
    ),
    ("SELECT count(*), * FROM t", ErrorClass::MissingGroupBy),
    (
        "SELECT array(t.*) FROM t",
        ErrorClass::DatatypeMismatchDataDiffTypes,
    ),
    (
        "SELECT coalesce(*) FROM t",
        ErrorClass::DatatypeMismatchDataDiffTypes,
    ),
    (
        "SELECT window(ts, 'abc') FROM t",
        ErrorClass::CannotParseInterval,
    ),
    (
        "SELECT window(ts, '10 minutes', '20 minutes') FROM t",
        ErrorClass::DatatypeMismatchParameterConstraintViolation,
    ),
    (
        "SELECT window(ts, '-10 minutes') FROM t",
        ErrorClass::DatatypeMismatchValueOutOfRange,
    ),
    (
        "SELECT window(ts, '1 month') FROM t",
        ErrorClass::LegacyErrorTemp3231,
    ),
    (
        "SELECT window(ts, '10 minutes'), session_window(ts, '5 minutes') FROM t",
        ErrorClass::LegacyErrorTemp1039,
    ),
    (
        "SELECT window(ts, '10 minutes'), window(ts, '5 minutes') FROM t",
        ErrorClass::LegacyErrorTemp1039,
    ),
    (
        "SELECT session_window(ts, '5 minutes'), session_window(ts, '6 minutes') FROM t GROUP BY 1, 2",
        ErrorClass::LegacyErrorTemp1039,
    ),
    (
        "SELECT window(ts, INTERVAL 10 MINUTES, INTERVAL 5 MINUTES, INTERVAL 1 MINUTE), count(*) FROM t GROUP BY 1",
        ErrorClass::LegacyErrorTemp1207,
    ),
    (
        "SELECT a, row_number() OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t",
        ErrorClass::LegacyErrorTemp1036,
    ),
    (
        "SELECT a, sum(b) OVER (ORDER BY c RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
        ErrorClass::DatatypeMismatchSpecifiedWindowFrameUnacceptedType,
    ),
    (
        "SELECT a, sum(b) OVER (ORDER BY a, b RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
        ErrorClass::DatatypeMismatchRangeFrameMultiOrder,
    ),
    (
        "SELECT a, sum(b) OVER (ORDER BY a ROWS BETWEEN 3 FOLLOWING AND 1 FOLLOWING) FROM t",
        ErrorClass::DatatypeMismatchSpecifiedWindowFrameWrongComparison,
    ),
    (
        "SELECT a, sum(b) OVER (ORDER BY a RANGE BETWEEN 'x' PRECEDING AND CURRENT ROW) FROM t",
        ErrorClass::CastInvalidInput,
    ),
    (
        "SELECT a, rank() OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
        ErrorClass::LegacyErrorTemp1036,
    ),
    (
        "SELECT a, rank() OVER () FROM t",
        ErrorClass::WindowFunctionFrameNotOrdered,
    ),
    (
        "SELECT a, sum(b) OVER w FROM t",
        ErrorClass::MissingWindowSpecification,
    ),
    (
        "SELECT a, abs(b) OVER (ORDER BY a) FROM t",
        ErrorClass::UnsupportedExprForWindow,
    ),
    (
        "SELECT a, count(DISTINCT b) OVER (PARTITION BY a) FROM t",
        ErrorClass::DistinctWindowFunctionUnsupported,
    ),
    (
        "SELECT a, sum(b) OVER (ORDER BY a) FROM t GROUP BY a",
        ErrorClass::MissingAggregation,
    ),
    (
        "SELECT a, row_number() OVER (ORDER BY a) AS rn FROM t HAVING rn > 1",
        ErrorClass::MissingGroupBy,
    ),
    (
        "SELECT a FROM t WHERE row_number() OVER (ORDER BY a) = 1",
        ErrorClass::WindowFunctionNotAllowedInClause,
    ),
    (
        "SELECT a FROM t GROUP BY a HAVING row_number() OVER (ORDER BY a) > 1",
        ErrorClass::WindowFunctionNotAllowedInClause,
    ),
    (
        "SELECT a, lag(b, a) OVER (ORDER BY a) FROM t",
        ErrorClass::DatatypeMismatchNonFoldableInput,
    ),
    (
        "SELECT a, ntile(0) OVER (ORDER BY a) FROM t",
        ErrorClass::DatatypeMismatchValueOutOfRange,
    ),
    (
        "SELECT a, ntile(b) OVER (ORDER BY a) FROM t",
        ErrorClass::DatatypeMismatchNonFoldableInput,
    ),
    (
        "SELECT a FROM t QUALIFY a > 1",
        ErrorClass::QualifyRequiresWindowFunction,
    ),
    (
        "SELECT DISTINCT a FROM t ORDER BY b",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT DISTINCT ON (a) a FROM t",
        ErrorClass::UnresolvedRoutine,
    ),
    (
        "SELECT a FROM t GROUP BY a ORDER BY b",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT a, b FROM t GROUP BY a",
        ErrorClass::MissingAggregation,
    ),
    (
        "SELECT sum(a) FROM t GROUP BY sum(a)",
        ErrorClass::GroupByAggregate,
    ),
    (
        "SELECT a FROM t GROUP BY 5",
        ErrorClass::GroupByPosOutOfRange,
    ),
    (
        "SELECT a FROM t GROUP BY -1",
        ErrorClass::GroupByPosOutOfRange,
    ),
    (
        "SELECT a FROM t ORDER BY 7",
        ErrorClass::OrderByPosOutOfRange,
    ),
    (
        "SELECT sum(sum(a)) FROM t",
        ErrorClass::NestedAggregateFunction,
    ),
    (
        "SELECT a FROM t WHERE sum(a) > 1",
        ErrorClass::InvalidWhereCondition,
    ),
    (
        "SELECT max(a) FILTER (WHERE sum(b) > 1) FROM t",
        ErrorClass::NestedAggregateFunction,
    ),
    (
        "SELECT max(a) FILTER (WHERE c) FROM t",
        ErrorClass::InvalidAggregateFilterNotBoolean,
    ),
    (
        "SELECT count(DISTINCT a) FILTER (WHERE b > 1), approx_count_distinct(c, b) FROM t",
        ErrorClass::LegacyErrorTemp1104,
    ),
    (
        "SELECT percentile(a, 2.0) FROM t",
        ErrorClass::DatatypeMismatchValueOutOfRange,
    ),
    (
        "SELECT percentile(a, b) FROM t",
        ErrorClass::DatatypeMismatchNonFoldableInput,
    ),
    (
        "SELECT percentile_cont(1.5) WITHIN GROUP (ORDER BY a) FROM t",
        ErrorClass::DatatypeMismatchValueOutOfRange,
    ),
    (
        "SELECT sum(a) WITHIN GROUP (ORDER BY a) FROM t",
        ErrorClass::InvalidSqlSyntaxFunctionWithUnsupportedSyntax,
    ),
    (
        "SELECT round(a, b) FROM t",
        ErrorClass::DatatypeMismatchNonFoldableInput,
    ),
    (
        "SELECT date_part('year', ts), date_part(c, ts), extract(DOW FROM ts) FROM t",
        ErrorClass::NonFoldableArgument,
    ),
    (
        "SELECT date_part('nope', ts) FROM t",
        ErrorClass::InvalidExtractField,
    ),
    (
        "SELECT a FROM t LIMIT a",
        ErrorClass::InvalidLimitLikeExpressionIsUnfoldable,
    ),
    (
        "SELECT a FROM t LIMIT -1",
        ErrorClass::InvalidLimitLikeExpressionIsNegative,
    ),
    (
        "SELECT a FROM t LIMIT 'x'",
        ErrorClass::InvalidLimitLikeExpressionDataType,
    ),
    (
        "SELECT a FROM t LIMIT CAST(NULL AS INT)",
        ErrorClass::InvalidLimitLikeExpressionIsNull,
    ),
    (
        "SELECT e FROM t LATERAL VIEW explode(a) x AS e",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT e FROM t LATERAL VIEW explode(arr) x AS e1, e2",
        ErrorClass::UdtfAliasNumberMismatch,
    ),
    (
        "SELECT explode(arr) + 1 FROM t",
        ErrorClass::UnsupportedGeneratorNestedInExpressions,
    ),
    (
        "SELECT a FROM t WHERE explode(arr) > 1",
        ErrorClass::UnsupportedGeneratorOutsideSelect,
    ),
    (
        "SELECT sum(explode(arr)) FROM t",
        ErrorClass::UnsupportedGeneratorNestedInExpressions,
    ),
    (
        "SELECT * FROM explode(a)",
        ErrorClass::UnresolvedColumnWithoutSuggestion,
    ),
    ("SELECT * FROM range('x')", ErrorClass::CastInvalidInput),
    (
        "SELECT * FROM range(1, 2, 0)",
        ErrorClass::FailedFunctionCall,
    ),
    (
        "SELECT * FROM nope_tvf(1)",
        ErrorClass::UnresolvableTableValuedFunction,
    ),
    (
        "SELECT * FROM t, explode(t.arr) AS e(v)",
        ErrorClass::UnresolvedColumnWithoutSuggestion,
    ),
    (
        "SELECT (SELECT a, x FROM u) FROM t",
        ErrorClass::InvalidSubqueryExpressionScalarSubqueryReturnMoreThanOneOutputColumn,
    ),
    (
        "SELECT (SELECT max(x) + t.b FROM u WHERE u.a = t.a) FROM t",
        ErrorClass::KrishivUnsupportedFeature,
    ),
    (
        "SELECT a FROM t WHERE (a, b) IN (SELECT x FROM u)",
        ErrorClass::DatatypeMismatchInSubqueryLengthMismatch,
    ),
    (
        "SELECT a FROM t WHERE a IN (SELECT x, a FROM u)",
        ErrorClass::DatatypeMismatchInSubqueryLengthMismatch,
    ),
    (
        "WITH q(x, y) AS (SELECT a FROM t) SELECT * FROM q",
        ErrorClass::AssignmentArityMismatch,
    ),
    (
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT 'x' FROM r) SELECT n FROM r",
        ErrorClass::CannotMergeIncompatibleDataType,
    ),
    (
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT sum(n) FROM r) SELECT n FROM r",
        ErrorClass::InvalidRecursiveReferencePlace,
    ),
    (
        "SELECT a FROM t UNION SELECT a, x FROM u",
        ErrorClass::NumColumnsMismatch,
    ),
    (
        "SELECT m FROM t EXCEPT SELECT m FROM t",
        ErrorClass::UnsupportedFeatureSetOperationOnMapType,
    ),
    (
        "SELECT * FROM VALUES (a) AS v(k)",
        ErrorClass::UnresolvedColumnWithoutSuggestion,
    ),
    (
        "SELECT * FROM VALUES (rand()) AS v(k)",
        ErrorClass::InvalidInlineTableCannotEvaluateExpressionInInlineTable,
    ),
    (
        "SELECT /*+ REPARTITION('x') */ a FROM t",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT a FROM t CLUSTER BY m",
        ErrorClass::DatatypeMismatchInvalidOrderingType,
    ),
    (
        "SELECT a FROM t ORDER BY m",
        ErrorClass::DatatypeMismatchInvalidOrderingType,
    ),
    ("SELECT a FROM t GROUP BY m", ErrorClass::MissingAggregation),
    (
        "SELECT DISTINCT m FROM t",
        ErrorClass::UnsupportedFeatureSetOperationOnMapType,
    ),
    (
        "SELECT * FROM t JOIN u ON t.m = u.a",
        ErrorClass::DatatypeMismatchBinaryOpDiffTypes,
    ),
    (
        "SELECT * FROM t JOIN u ON t.a",
        ErrorClass::JoinConditionIsNotBooleanType,
    ),
    (
        "SELECT * FROM t JOIN u USING (zz)",
        ErrorClass::UnresolvedUsingColumnForJoin,
    ),
    (
        "SELECT * FROM t JOIN u USING (c)",
        ErrorClass::UnresolvedUsingColumnForJoin,
    ),
    (
        "SELECT * FROM t JOIN u ON a = 1",
        ErrorClass::AmbiguousReference,
    ),
    (
        "SELECT * FROM t JOIN u ON t.a = u.a AND rand() > 0.5",
        ErrorClass::InvalidNonDeterministicExpressions,
    ),
    (
        "SELECT greatest(a, c) FROM t",
        ErrorClass::DatatypeMismatchDataDiffTypes,
    ),
    (
        "SELECT if(a, 1, 2) FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT CASE WHEN a THEN 1 END FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT coalesce() FROM t",
        ErrorClass::WrongNumArgsWithoutSuggestion,
    ),
    (
        "SELECT map(1) FROM t",
        ErrorClass::WrongNumArgsWithoutSuggestion,
    ),
    (
        "SELECT named_struct('x') FROM t",
        ErrorClass::WrongNumArgsWithoutSuggestion,
    ),
    (
        "SELECT named_struct(c, 1) FROM t",
        ErrorClass::DatatypeMismatchCreateNamedStructWithoutFoldableString,
    ),
    ("SELECT st.zz FROM t", ErrorClass::FieldNotFound),
    (
        "SELECT arr.p FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT arr['x'] FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT a[0] FROM t",
        ErrorClass::InvalidExtractBaseFieldType,
    ),
    (
        "SELECT transform(arr, (x, y, z) -> x) FROM t",
        ErrorClass::InvalidLambdaFunctionCallNumArgsMismatch,
    ),
    (
        "SELECT transform(arr, x -> zz) FROM t",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT transform(a, x -> x) FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT transform(arr, x -> sum(x)) FROM t",
        ErrorClass::KrishivUnsupportedFeature,
    ),
    (
        "SELECT x -> x FROM t",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT abs() FROM t",
        ErrorClass::WrongNumArgsWithoutSuggestion,
    ),
    (
        "SELECT abs(1, 2) FROM t",
        ErrorClass::WrongNumArgsWithoutSuggestion,
    ),
    ("SELECT nope(a) FROM t", ErrorClass::UnresolvedRoutine),
    (
        "SELECT default.nope(a) FROM t",
        ErrorClass::UnresolvedRoutine,
    ),
    (
        "SELECT a.b.c.d FROM t",
        ErrorClass::InvalidExtractBaseFieldType,
    ),
    (
        "SELECT t.zz FROM t",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT u.a FROM t",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT a FROM t JOIN u USING (x)",
        ErrorClass::UnresolvedUsingColumnForJoin,
    ),
    (
        "SELECT a FROM t JOIN u ON t.a = u.a",
        ErrorClass::AmbiguousReference,
    ),
    (
        "SELECT zz FROM t",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    ("SELECT * FROM nope", ErrorClass::TableOrViewNotFound),
    (
        "SELECT * FROM default.nope.deeper",
        ErrorClass::TableOrViewNotFound,
    ),
    (
        "SELECT a FROM t AS x WHERE t.a = 1",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT a FROM t x (p, q)",
        ErrorClass::AssignmentArityMismatch,
    ),
    (
        "SELECT a + 1 AS x FROM t WHERE x > 1",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT a AS x, b AS x FROM t ORDER BY x",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT CAST(arr AS INT) FROM t",
        ErrorClass::DatatypeMismatchCastWithoutSuggestion,
    ),
    (
        "SELECT CAST(st AS STRUCT<p: STRING, q: STRING>), CAST(st AS STRUCT<x: INT>) FROM t",
        ErrorClass::DatatypeMismatchCastWithoutSuggestion,
    ),
    (
        "SELECT a + c, a || c, c + ts, ts - ts, ts + INTERVAL 1 DAY, DATE '2020-01-01' + 1 FROM t",
        ErrorClass::DatatypeMismatchBinaryOpWrongType,
    ),
    (
        "SELECT arr + 1 FROM t",
        ErrorClass::DatatypeMismatchBinaryOpDiffTypes,
    ),
    (
        "SELECT a = c, a <=> c, arr = arr, m = m FROM t",
        ErrorClass::DatatypeMismatchInvalidOrderingType,
    ),
    (
        "SELECT rand(a) FROM t",
        ErrorClass::SeedExpressionIsUnfoldable,
    ),
    (
        "SELECT from_json(c, 'nope nope') FROM t",
        ErrorClass::ParseSyntaxError,
    ),
    (
        "SELECT from_json(c, c) FROM t",
        ErrorClass::InvalidSchemaNonStringLiteral,
    ),
    (
        "SELECT format_string('%d', a), printf('%s', c), sprintf('%x', a), concat_ws(',', c, c), elt(1, c, c) FROM t",
        ErrorClass::UnresolvedRoutine,
    ),
    (
        "SELECT grouping(a) FROM t",
        ErrorClass::UnsupportedGroupingExpression,
    ),
    (
        "SELECT grouping_id() FROM t GROUP BY a",
        ErrorClass::UnsupportedGroupingExpression,
    ),
    (
        "SELECT a, grouping(b) FROM t GROUP BY ROLLUP (a)",
        ErrorClass::GroupingColumnMismatch,
    ),
    (
        "FROM t |> WHERE sum(a) > 1",
        ErrorClass::InvalidWhereCondition,
    ),
    (
        "FROM t |> SET zz = 1",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "FROM t |> DROP zz",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT * FROM parquet.`/tmp/x`",
        ErrorClass::KrishivUnsupportedFeature,
    ),
    (
        "SELECT stack(a, 1) FROM t",
        ErrorClass::DatatypeMismatchNonFoldableInput,
    ),
    (
        "SELECT stack(2, a, c, b, a) FROM t",
        ErrorClass::DatatypeMismatchStackColumnDiffTypes,
    ),
    (
        "SELECT json_tuple(c) FROM t",
        ErrorClass::WrongNumArgsWithoutSuggestion,
    ),
    (
        "SELECT json_tuple(a, 'x') FROM t",
        ErrorClass::DatatypeMismatchNonStringType,
    ),
    (
        "SELECT inline(arr) FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT explode(st) FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT * FROM t ORDER BY ALL DESC",
        ErrorClass::DatatypeMismatchInvalidOrderingType,
    ),
    (
        "SELECT count(arr), max(arr), min(m) FROM t",
        ErrorClass::DatatypeMismatchInvalidOrderingType,
    ),
    (
        "SELECT histogram_numeric(a, 3), approx_percentile(a, array(0.5)), count_min_sketch(a, 0.1, 0.9, 1), hll_sketch_agg(a) FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT try_sum(a), try_avg(a), try_add(a, b), try_divide(a, b), try_multiply(a, 2), try_to_number(c, '999') FROM t",
        ErrorClass::MissingGroupBy,
    ),
    (
        "SELECT a BETWEEN c AND ts FROM t",
        ErrorClass::DatatypeMismatchBinaryOpDiffTypes,
    ),
    (
        "SELECT a IN (c, ts) FROM t",
        ErrorClass::DatatypeMismatchDataDiffTypes,
    ),
    (
        "SELECT least(s1, s4) FROM tc",
        ErrorClass::DatatypeMismatchDataDiffTypes,
    ),
    (
        "SELECT least(s1, s3) FROM tc",
        ErrorClass::DatatypeMismatchDataDiffTypes,
    ),
    (
        "SELECT s1 = s2, s1 < s2, s1 IN ('a', 'B'), s1 LIKE 'a%', contains(s1, 'a'), startswith(s1, s4), endswith(s1, 'Z'), s1 = s4 FROM tc",
        ErrorClass::IndeterminateCollationInExpression,
    ),
    (
        "SELECT max(s1), min(s3), collect_set(s1) FROM tc",
        ErrorClass::DatatypeMismatchUnsupportedInputType,
    ),
    (
        "SELECT s1 FROM tc UNION SELECT s4 FROM tc",
        ErrorClass::IncompatibleColumnType,
    ),
    (
        "SELECT s1 = s3 FROM tc",
        ErrorClass::IndeterminateCollationInExpression,
    ),
    (
        "SELECT array_contains(array(s1), 'A'), array_distinct(array(s1, s2)), array_union(array(s1), array(s2)), array_position(array(s1), 'a') FROM tc",
        ErrorClass::KrishivUnsupportedFeature,
    ),
    (
        "SELECT s1 RLIKE 'a', regexp_extract(s1, 'a', 0), upper(s1), lower(s1), initcap(s1), trim(s1), lpad(s1, 3, 'x') FROM tc",
        ErrorClass::KrishivUnsupportedFeature,
    ),
    (
        "SELECT s3 IN (s1, s4) FROM tc",
        ErrorClass::IndeterminateCollationInExpression,
    ),
    (
        "SELECT a FROM t WHERE c IN (SELECT s3 FROM tc)",
        ErrorClass::DatatypeMismatchInSubqueryDataTypeMismatch,
    ),
    (
        "SELECT s1 IN (SELECT s3 FROM tc) FROM tc",
        ErrorClass::DatatypeMismatchInSubqueryDataTypeMismatch,
    ),
    (
        "SELECT * FROM tc PIVOT (count(*) FOR s1 IN ('a', 'b'))",
        ErrorClass::KrishivUnsupportedFeature,
    ),
    (
        "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.c >= q.ts) ON t.a = q.k",
        ErrorClass::AsofJoinMatchConditionInvalidType,
    ),
    (
        "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.ts >= t.ts) ON t.a = q.k",
        ErrorClass::AsofJoinMatchConditionTableReference,
    ),
    (
        "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (zz >= q.ts) ON t.a = q.k",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.m >= q.ts) ON t.a = q.k",
        ErrorClass::AsofJoinMatchConditionInvalidType,
    ),
    (
        "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.arr >= q.ts) ON t.a = q.k",
        ErrorClass::AsofJoinMatchConditionInvalidType,
    ),
    (
        "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (rand() >= q.a) ON t.a = q.k",
        ErrorClass::AsofJoinMatchConditionInvalidExpression,
    ),
    (
        "SELECT date_sub(DATE '2020-01-01', 1.5) FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT date_add(DATE '2020-01-01', 2L) FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT date_add(arr, 1) FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT date_sub(1, DATE '2020-01-01') FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT DATE '2020-01-01' + 'x' FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT DATE '2020-01-01' - 1.5 FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT DATE '2020-01-01' + c FROM t",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT approx_count_distinct(s3) FROM tc",
        ErrorClass::KrishivUnsupportedFeature,
    ),
    (
        "SELECT /*+ REPARTITION(3, zz) */ a FROM t",
        ErrorClass::UnresolvedColumnWithSuggestion,
    ),
    (
        "SELECT /*+ COALESCE(a) */ a FROM t",
        ErrorClass::LegacyErrorTemp1048,
    ),
    (
        "SELECT /*+ BROADCAST(1) */ * FROM t JOIN u USING (a)",
        ErrorClass::LegacyErrorTemp1046,
    ),
    (
        "SELECT * FROM range(1, 4) AS r(n, m)",
        ErrorClass::NumTableValueAliasesMismatch,
    ),
    (
        "SELECT * FROM explode(array(1)) AS e(x, y)",
        ErrorClass::NumTableValueAliasesMismatch,
    ),
    (
        "SELECT * FROM stack(2, 1) AS s(a, b)",
        ErrorClass::NumTableValueAliasesMismatch,
    ),
    (
        "SELECT * FROM inline(1)",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT * FROM explode(1)",
        ErrorClass::DatatypeMismatchUnexpectedInputType,
    ),
    (
        "SELECT * FROM json_tuple(1, 'a')",
        ErrorClass::DatatypeMismatchNonStringType,
    ),
    (
        "SELECT * FROM stack(0, 1)",
        ErrorClass::DatatypeMismatchValueOutOfRange,
    ),
    (
        "SELECT * FROM range()",
        ErrorClass::WrongNumArgsWithoutSuggestion,
    ),
    (
        "SELECT * FROM range(1, 2, 3, 4, 5)",
        ErrorClass::WrongNumArgsWithoutSuggestion,
    ),
    ("SELECT * FROM range(NULL)", ErrorClass::UnexpectedInputType),
    (
        "SELECT * FROM range(a)",
        ErrorClass::UnresolvedColumnWithoutSuggestion,
    ),
];

/// Statements refused while parsing or lowering, with the class.
const NOT_LOWERED: &[(&str, ErrorClass)] = &[
    (
        "SELECT a, sum(b) OVER (ROWS BETWEEN a PRECEDING AND CURRENT ROW) FROM t",
        // The parser defaults to Spark 4.3, which named this refusal's class.
        ErrorClass::InvalidSqlSyntaxInvalidWindowFrameBound,
    ),
    (
        "SELECT a FROM t WHERE a > ANY (SELECT x FROM u)",
        ErrorClass::ParseSyntaxError,
    ),
    (
        "SELECT a FROM t WHERE a = ALL (SELECT x FROM u)",
        ErrorClass::ParseSyntaxError,
    ),
    (
        "WITH q AS (SELECT a FROM t), q AS (SELECT 1) SELECT * FROM q",
        ErrorClass::DuplicatedCteNames,
    ),
    (
        "WITH RECURSIVE r(n) AS (SELECT n FROM r UNION ALL SELECT 1) SELECT n FROM r",
        ErrorClass::InvalidRecursiveCte,
    ),
    (
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
        ErrorClass::UnionNotSupportedInRecursiveCte,
    ),
    (
        "SELECT a FROM t UNION BY NAME SELECT x AS a FROM u",
        ErrorClass::ParseSyntaxError,
    ),
    (
        "SELECT a, b FROM t UNION ALL BY NAME SELECT a FROM u",
        ErrorClass::ParseSyntaxError,
    ),
    (
        "SELECT * FROM VALUES (1, 'a'), (2) AS v(k, s)",
        ErrorClass::InvalidInlineTableNumColumnsMismatch,
    ),
    (
        "SELECT * FROM VALUES (1, 2) AS v(k)",
        ErrorClass::InvalidInlineTableNumColumnsMismatch,
    ),
    (
        "SELECT 1.0E400 FROM t",
        ErrorClass::InvalidNumericLiteralRange,
    ),
    (
        "SELECT 99999999999999999999999999999999999999.9 FROM t",
        ErrorClass::DecimalPrecisionExceedsMaxPrecision,
    ),
    (
        "SELECT DATE '2020-13-01' FROM t",
        ErrorClass::InvalidTypedLiteral,
    ),
    (
        "FROM t INSERT INTO u SELECT a, b, ts",
        ErrorClass::ParseSyntaxError,
    ),
    ("FROM t |> DISTINCT", ErrorClass::ParseSyntaxError),
    (
        "FROM t |> WINDOW w AS (ORDER BY a) |> SELECT a, rank() OVER w",
        ErrorClass::UnsupportedFeatureClauseWithPipeOperators,
    ),
    ("FROM t |> RENAME a AS aa", ErrorClass::ParseSyntaxError),
    (
        "SELECT * FROM IDENTIFIER('t')",
        ErrorClass::KrishivUnsupportedFeature,
    ),
    (
        "SELECT a IN () FROM t",
        ErrorClass::InvalidSqlSyntaxEmptyInPredicate,
    ),
    (
        "ASOF:SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.ts = q.ts) ON t.a = q.k",
        ErrorClass::AsofJoinMatchConditionInvalidOperator,
    ),
    (
        "ASOF:SELECT t.a, q.v FROM t ASOF JOIN q MATCH_CONDITION (t.a >= q.a) NATURAL",
        ErrorClass::ParseSyntaxError,
    ),
    (
        "ASOF:SELECT * FROM t NATURAL ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts)",
        ErrorClass::ParseSyntaxError,
    ),
    (
        "SELECT /*+ REPARTITION_BY_RANGE(3, a DESC) */ a FROM t",
        ErrorClass::ParseSyntaxError,
    ),
];

#[test]
fn every_statement_hashes_encodes_and_displays_deterministically() {
    // Equal normalized hashes mean equal semantic hashes: the semantic hash only forgets names.
    let mut semantic_of: HashMap<u128, u128> = HashMap::new();
    for sql in ANALYZED {
        check_analyzed(sql, &mut semantic_of);
    }
}

/// `sql` analyzes, and twice gives the same hashes, cache key, encoding, display and lineage.
fn check_analyzed(sql: &str, semantic_of: &mut HashMap<u128, u128>) {
    check_unresolved(sql);
    // A recursive CTE's loop ids come from a process-wide counter; the display shows them raw.
    let looped = sql.contains("RECURSIVE");

    // Analyzed plans: the same, and the cache key agrees with the plan hash.
    let a = analyze(&lower(sql)).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let b = analyze(&lower(sql)).unwrap();
    let h = normalized_plan_hash(&a.plan);
    assert_eq!(h, normalized_plan_hash(&b.plan), "{sql}");
    let semantic = semantic_plan_hash(&a.plan);
    assert_eq!(semantic, semantic_plan_hash(&b.plan), "{sql}");
    assert_eq!(*semantic_of.entry(h).or_insert(semantic), semantic, "{sql}");
    assert_eq!(normalized_subtree_hash(a.plan.root()), h, "{sql}");
    assert_eq!(CacheKey::of(&a), CacheKey::of(&b), "{sql}");
    assert_eq!(CacheKey::of(&a).plan, h, "{sql}");
    let subtrees = |p: &Plan| {
        p.subtree_hashes()
            .into_iter()
            .map(|(_, h)| h)
            .collect::<Vec<_>>()
    };
    assert!(a.plan.structurally_eq_modulo_attr_ids(&b.plan), "{sql}");
    assert_eq!(a.plan.structural_hash(), b.plan.structural_hash(), "{sql}");
    assert!(a.plan.structurally_eq(&b.plan), "{sql}");
    assert_eq!(subtrees(&a.plan), subtrees(&b.plan), "{sql}");
    if !looped {
        assert_eq!(a.plan.to_string(), b.plan.to_string(), "{sql}");
    }
    assert_eq!(subtrees(&a.plan).len(), subtrees(&b.plan).len(), "{sql}");
    // Lineage succeeds, the same way twice.
    let x = lineage(&a).unwrap_or_else(|e| panic!("{sql}: lineage: {e}"));
    let y = lineage(&b).unwrap_or_else(|e| panic!("{sql}: lineage: {e}"));
    assert_eq!(format!("{x:?}"), format!("{y:?}"), "{sql}");
}

#[test]
fn build_dependent_statements_analyze_or_name_the_missing_feature() {
    // Whether this build has ICU collations comes from one collated comparison of literals: then every
    // statement analyzes and passes the full checks; without it every one is refused, naming the missing ICU.
    let icu = match analyze(&lower("SELECT 'a' COLLATE UNICODE = 'b'")) {
        Ok(_) => true,
        Err(e) => {
            assert_eq!(
                e.error.error_class(),
                ErrorClass::KrishivUnsupportedFeature,
                "{}",
                e.error
            );
            assert!(
                e.error.to_string().contains("no ICU collations"),
                "{}",
                e.error
            );
            false
        }
    };
    let mut semantic_of: HashMap<u128, u128> = HashMap::new();
    for sql in BUILD_DEPENDENT {
        match analyze(&lower(sql)) {
            Ok(_) if icu => check_analyzed(sql, &mut semantic_of),
            Ok(_) => panic!("{sql}: analyzed in a build without ICU collations"),
            Err(e) if icu => panic!("{sql}: refused in a build with ICU collations: {}", e.error),
            Err(e) => {
                assert_eq!(
                    e.error.error_class(),
                    ErrorClass::KrishivUnsupportedFeature,
                    "{sql}: {}",
                    e.error
                );
                assert!(
                    e.error.to_string().contains("no ICU collations"),
                    "{sql}: {}",
                    e.error
                );
            }
        }
    }
}

#[test]
fn rejected_statements_fail_analysis_with_their_class() {
    for (sql, class) in REJECTED {
        check_unresolved(sql);
        let Err(e) = analyze(&lower(sql)) else {
            panic!("{sql}: analyzed, expected {class:?}");
        };
        let error = e.error;
        assert_eq!(error.error_class(), *class, "{sql}: {error}");
        assert_ne!(error.error_class(), ErrorClass::InternalError, "{sql}");
    }
}

#[test]
fn statements_refused_before_analysis_name_their_class() {
    for (sql, class) in NOT_LOWERED {
        let error = try_lower(sql).map(|_| ()).unwrap_err();
        assert_eq!(error.error_class(), *class, "{sql}: {error}");
    }
}
