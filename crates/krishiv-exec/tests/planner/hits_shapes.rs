// SPDX-License-Identifier: Apache-2.0
//! Physical-plan snapshots of single-wide-table queries over a `hits`
//! table: an empty table with a part of the web-analytics data set's columns
//! and 100 million rows as its statistics.
//!
//! These queries are Krishiv's own, one per plan shape that such scans and
//! aggregates take. They are not ClickBench's queries, which this repository
//! does not contain (their licence).

use std::collections::HashMap;
use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_exec::planner::{
    DefaultPlanner, MemoryTable, MemoryTables, PhysicalPlanner as _, PlanningContext,
    ProviderStatistics,
};
use krishiv_optimizer::TableStats;
use krishiv_plan::SourceId;
use krishiv_plan::analyzer::testing::{block_on, context};
use krishiv_plan::analyzer::{
    Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
};

const COLUMNS: &[(&str, &str)] = &[
    ("WatchID", "bigint"),
    ("UserID", "bigint"),
    ("EventTime", "bigint"),
    ("EventDate", "int"),
    ("CounterID", "int"),
    ("RegionID", "int"),
    ("ClientIP", "int"),
    ("URL", "string"),
    ("Referer", "string"),
    ("Title", "string"),
    ("SearchPhrase", "string"),
    ("MobilePhoneModel", "string"),
    ("SearchEngineID", "smallint"),
    ("ResolutionWidth", "smallint"),
    ("ResolutionHeight", "smallint"),
    ("IsRefresh", "smallint"),
    ("IsDownload", "smallint"),
    ("JavaEnable", "smallint"),
];

const QUERIES: &[(&str, &str)] = &[
    (
        "global_extremes",
        "SELECT min(ResolutionHeight), max(ResolutionHeight), sum(JavaEnable), count(*) FROM hits",
    ),
    (
        "global_sums_of_one_column",
        "SELECT sum(ResolutionHeight), sum(ResolutionHeight + 7), sum(ResolutionHeight + 11) FROM hits",
    ),
    (
        "global_count_filtered",
        "SELECT count(*) FROM hits WHERE IsDownload = 1",
    ),
    (
        "global_count_distinct",
        "SELECT count(DISTINCT ClientIP), count(DISTINCT Title) FROM hits",
    ),
    (
        "one_key_count_top",
        "SELECT RegionID, count(*) AS n FROM hits GROUP BY RegionID ORDER BY n DESC LIMIT 25",
    ),
    (
        "one_key_distinct_top",
        "SELECT CounterID, count(DISTINCT ClientIP) AS ips FROM hits GROUP BY CounterID \
         ORDER BY ips DESC LIMIT 25",
    ),
    (
        "two_keys_mixed_aggregates",
        "SELECT CounterID, SearchEngineID, count(*) AS n, avg(ResolutionHeight), \
         count(DISTINCT UserID) FROM hits GROUP BY CounterID, SearchEngineID ORDER BY n DESC LIMIT 15",
    ),
    (
        "wide_keys_top",
        "SELECT WatchID, UserID, count(*) AS n, sum(IsDownload) FROM hits \
         GROUP BY WatchID, UserID ORDER BY n DESC LIMIT 5",
    ),
    (
        "keys_derived_from_one_column",
        "SELECT RegionID, RegionID + 1, RegionID * 2, count(*) AS n FROM hits \
         GROUP BY RegionID, RegionID + 1, RegionID * 2 ORDER BY n DESC LIMIT 5",
    ),
    (
        "string_key_having",
        "SELECT Title, avg(length(URL)) AS l, count(*) AS n FROM hits WHERE Title <> '' \
         GROUP BY Title HAVING count(*) > 5000 ORDER BY l DESC LIMIT 20",
    ),
    (
        "computed_time_key",
        "SELECT UserID, (EventTime DIV 3600) % 24 AS h, count(*) AS n FROM hits \
         GROUP BY UserID, (EventTime DIV 3600) % 24 ORDER BY n DESC LIMIT 20",
    ),
    (
        "like_filter_count",
        "SELECT count(*) FROM hits WHERE Referer LIKE '%example%'",
    ),
    (
        "like_filters_grouped",
        "SELECT SearchPhrase, min(Referer), count(*) AS n FROM hits \
         WHERE Title LIKE '%news%' AND Referer NOT LIKE '%.invalid/%' AND SearchPhrase <> '' \
         GROUP BY SearchPhrase ORDER BY n DESC LIMIT 12",
    ),
    (
        "late_fetch_all_columns",
        "SELECT * FROM hits WHERE Referer LIKE '%example%' ORDER BY EventTime DESC LIMIT 20",
    ),
    (
        "order_by_two_columns",
        "SELECT Title FROM hits WHERE Title <> '' ORDER BY EventTime DESC, Title LIMIT 20",
    ),
    (
        "date_and_counter_filters",
        "SELECT Referer, count(*) AS views FROM hits \
         WHERE CounterID = 4242 AND EventDate BETWEEN 20000 AND 20006 AND IsRefresh = 0 \
         AND Referer <> '' GROUP BY Referer ORDER BY views DESC LIMIT 15",
    ),
    (
        "case_key_with_offset",
        "SELECT CASE WHEN SearchEngineID = 0 THEN Referer ELSE '' END AS src, URL, count(*) AS n \
         FROM hits WHERE CounterID = 4242 AND EventDate >= 20000 \
         GROUP BY CASE WHEN SearchEngineID = 0 THEN Referer ELSE '' END, URL \
         ORDER BY n DESC LIMIT 15 OFFSET 30",
    ),
    (
        "in_list_filter",
        "SELECT EventDate, count(*) AS n FROM hits \
         WHERE CounterID = 4242 AND SearchEngineID IN (2, 5) GROUP BY EventDate ORDER BY EventDate",
    ),
];

#[test]
fn hits_physical_plans() {
    let columns: Vec<TableColumn> = COLUMNS
        .iter()
        .map(|(name, ty)| TableColumn {
            name: (*name).to_owned(),
            data_type: krishiv_types::parse_data_type(ty).unwrap(),
            nullable: true,
            char_varchar: None,
        })
        .collect();
    let schema = Arc::new(arrow_schema::Schema::new(
        columns
            .iter()
            .map(|c| c.data_type.to_arrow_field(c.name.clone(), c.nullable))
            .collect::<Vec<_>>(),
    ));
    let stats = TableStats {
        rows: 100_000_000,
        columns: HashMap::new(),
    };
    let catalog =
        MemoryCatalog::new("spark_catalog").with_table(&["default"], "hits", columns, None);
    let tables = Arc::new(MemoryTables::new().with_table(
        &["spark_catalog", "default", "hits"],
        Arc::new(MemoryTable::new(schema, Vec::new()).with_statistics(Some(stats))),
    ));
    let ctx = context(catalog, ResolutionConf::default());
    let stats = ProviderStatistics(Arc::clone(&tables) as _);
    let planning = PlanningContext::new(tables, Arc::new(Config::new()));
    for (name, sql) in QUERIES {
        let parsed =
            krishiv_sql::parse_and_lower(sql, &krishiv_sql::ParserOptions::default(), SourceId(0))
                .unwrap_or_else(|e| panic!("{name}: {e}"));
        let analyzed = block_on(DefaultAnalyzer.analyze(&parsed, &ctx))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let optimized = krishiv_optimizer::optimize_with(&analyzed.plan, &stats)
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let physical = DefaultPlanner
            .plan(&optimized, &planning)
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        insta::assert_snapshot!(*name, physical.to_string());
    }
}
