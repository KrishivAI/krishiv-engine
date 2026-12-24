// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use krishiv_kernels::datetime::{ZoneRef, resolve_zone};

use super::*;

const RECORDED: &str = include_str!("testdata/partition_recorded.tsv");

fn column<'a>(name: &'a str, type_name: &'a str) -> Column<'a> {
    let kind = match type_name {
        "bigint" | "int" => ColumnKind::Numeric,
        "date" => ColumnKind::Date,
        "timestamp" => ColumnKind::Timestamp,
        "timestamp_ntz" => ColumnKind::TimestampNtz,
        _ => ColumnKind::Other,
    };
    Column {
        name,
        kind,
        type_name,
    }
}

/// The clauses joined with `|`, or `!` and the error.
fn run(
    release: Release,
    columns: &[Column<'_>],
    zone: &ZoneRef,
    case_sensitive: bool,
    name: &str,
    [lower, upper]: [&str; 2],
    count: i32,
) -> String {
    let wanted = PartitionColumn {
        name: name.to_owned(),
        lower: lower.to_owned(),
        upper: upper.to_owned(),
    };
    let session = Session {
        release,
        case_sensitive,
        zone,
        today: 20_000,
    };
    match partitions(Some(&wanted), Some(count), columns, &session) {
        Ok(found) => (0..found.count())
            .filter_map(|i| found.clause(i, zone))
            .collect::<Vec<_>>()
            .join("|"),
        Err(error) => format!("!{error}"),
    }
}

#[test]
fn clauses_and_errors_match_the_recorded_runs() {
    let releases = [
        (Release::V4_0, "4.0"),
        (Release::V4_1, "4.1"),
        (Release::V4_2, "4.2"),
        (Release::V4_3, "4.3"),
    ];
    let mut wrong = Vec::new();
    let mut checked = 0;
    for (release, version) in releases {
        // The 4.2 rows hold for every release that has no row of its own.
        let mut rows = BTreeMap::new();
        for wanted in ["4.2", version] {
            for line in RECORDED.lines().filter(|l| !l.starts_with('#')) {
                let (of, rest) = line.split_once('\t').unwrap();
                if of == wanted {
                    let (key, expected) = rest.rsplit_once('\t').unwrap();
                    rows.insert(key, expected);
                }
            }
        }
        for (key, expected) in rows {
            let fields: Vec<&str> = key.split('\t').collect();
            let [type_name, zone, lower, upper, count] = fields[..] else {
                panic!("bad row {key:?}");
            };
            let found = run(
                release,
                &[column("c", type_name)],
                &resolve_zone(zone).unwrap(),
                false,
                "c",
                [lower, upper],
                count.parse().unwrap(),
            );
            checked += 1;
            if found != expected {
                wrong.push(format!(
                    "{version} {key:?}\n  want {expected}\n  got  {found}"
                ));
            }
        }
    }
    assert!(checked > 2_000, "only {checked} rows");
    assert!(
        wrong.is_empty(),
        "{} of {checked} differ:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(8)].join("\n")
    );
}

#[test]
fn the_column_is_found_by_its_name_or_its_quoted_name() {
    let zone = resolve_zone("UTC").unwrap();
    let quoted = [column("a\"b", "int")];
    let two = "\"a\"\"b\" < 5 or \"a\"\"b\" is null|\"a\"\"b\" >= 5";
    for name in ["a\"b", "\"a\"\"b\"", "\"A\"\"B\""] {
        let found = run(Release::V4_2, &quoted, &zone, false, name, ["1", "9"], 2);
        assert_eq!(found, two, "{name}");
    }
    assert_eq!(
        run(
            Release::V4_2,
            &quoted,
            &zone,
            false,
            "\"a\"b\"",
            ["1", "9"],
            2
        ),
        "!User-defined partition column \"a\"b\" not found in the JDBC relation: struct<a\"b: int>."
    );
    assert!(run(Release::V4_2, &quoted, &zone, true, "A\"B", ["1", "9"], 2).starts_with('!'));
}

#[test]
fn a_wide_schema_is_cut_in_the_error() {
    let names: Vec<String> = (0..27).map(|i| format!("c{i}")).collect();
    let columns: Vec<Column<'_>> = names.iter().map(|n| column(n, "int")).collect();
    let text = schema_string(&columns);
    assert!(text.starts_with("struct<c0: int,c1: int,"), "{text}");
    assert!(text.ends_with("c23: int,... 3 more fields>"), "{text}");
}

#[test]
fn no_partition_column_reads_the_whole_table() {
    let zone = resolve_zone("UTC").unwrap();
    let session = Session {
        release: Release::V4_2,
        case_sensitive: false,
        zone: &zone,
        today: 0,
    };
    let whole = partitions(None, Some(8), &[], &session).unwrap();
    assert_eq!(whole.count(), 1);
    assert_eq!(whole.clause(0, &zone), None);
}
