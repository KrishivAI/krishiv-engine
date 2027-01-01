// SPDX-License-Identifier: Apache-2.0
//! `version.rs` against the `reads` group of the Spark + Iceberg 1.12.0 goldens
//! (`tests/fixtures/iceberg-1.12.0/refs-spark-*.json`). The recorded rows name the snapshot read
//! and the recorded columns the schema: `extra` was added after the second snapshot.

use std::collections::BTreeSet;
use std::path::Path;

use krishiv_common::error::ErrorClass;
use krishiv_plan::{TableVersionSpec, WriteBranchRequest};
use serde_json::Value;

use super::snapshot::{MetadataView, RefInfo, RefKind, SnapshotInfo, VersionSpec, resolve};
use super::version::{
    ReadDialect, ReadRequest, RefOptions, Selector, WriteDestination, choose, choose_write_branch,
};

/// Cases another layer answers: the `refs` metadata table, queries over two reads of the table,
/// and an option whose text is no timestamp (the session's cast).
const NOT_HERE: [&str; 6] = [
    "reads.refs",
    "read.three-spellings",
    "read.version-join-current",
    "read.branch-except-current",
    "read.current-and-branch-main",
    "option.timestamp-as-of-bad",
];

/// Snapshots 1 to 4 of the goldens' table, `id * 10` seconds after the epoch.
fn view() -> MetadataView {
    let info = |snapshot_id, kind| RefInfo { snapshot_id, kind };
    MetadataView {
        snapshots: [(1, 0), (2, 0), (3, 1), (4, 1)]
            .into_iter()
            .map(|(id, schema)| {
                let snapshot = SnapshotInfo {
                    snapshot_id: id,
                    sequence_number: id,
                    timestamp_ms: id * 10_000,
                    schema_id: Some(schema),
                    manifest_list: format!("snap-{id}.avro"),
                };
                (id, snapshot)
            })
            .collect(),
        current_snapshot_id: Some(3),
        current_schema_id: 1,
        refs: [
            ("main".to_owned(), info(3, RefKind::Branch)),
            ("b".to_owned(), info(4, RefKind::Branch)),
            ("x".to_owned(), info(2, RefKind::Tag)),
        ]
        .into(),
        log: vec![(10_000, 1), (20_000, 2), (30_000, 3)],
    }
}

fn filled(text: &str) -> String {
    let mut out = text.replace("{T2}", "20000");
    for id in 1..=4 {
        out = out.replace(&format!("{{S{id}}}"), &id.to_string());
    }
    out
}

/// The commit times the goldens quote, oldest first: those of snapshots 1 and 2.
fn quoted_times(cases: &[Value]) -> Vec<String> {
    let text = serde_json::to_string(cases).unwrap();
    let found: BTreeSet<_> = text
        .match_indices("'2026-")
        .map(|(at, _)| text[at + 1..].split('\'').next().unwrap().to_owned())
        .collect();
    assert_eq!(found.len(), 2, "{found:?}");
    found.into_iter().collect()
}

fn micros(text: &str, times: &[String]) -> i64 {
    match text {
        "1970-01-01 00:00:01" => 1_000_000,
        "2999-01-01 00:00:00" => 32_472_144_000_000_000,
        _ => {
            let at = times.iter().position(|t| t == text).expect(text);
            i64::try_from(at + 1).unwrap() * 10_000_000
        }
    }
}

/// The table's last name part when it is not the table itself, and the clause.
fn parse_sql(sql: &str, times: &[String]) -> (String, Option<TableVersionSpec>) {
    let read = sql.strip_prefix("SELECT * FROM ").expect(sql);
    let read = read.strip_suffix(" ORDER BY id").unwrap_or(read);
    let Some((table, clause)) = read.split_once(' ') else {
        return (read.to_owned(), None);
    };
    let clause = clause.strip_prefix("FOR ").unwrap_or(clause);
    let (kind, value) = clause.split_once(" AS OF ").expect(sql);
    let value = value.trim_matches('\'');
    let spec = match kind {
        "VERSION" | "SYSTEM_VERSION" => TableVersionSpec::Version(value.to_owned()),
        "TIMESTAMP" | "SYSTEM_TIME" => TableVersionSpec::TimestampMicros(micros(value, times)),
        other => panic!("{other} in {sql}"),
    };
    (table.to_owned(), Some(spec))
}

/// The request of `case`, or `None` when the name ends in something that is no selector.
#[expect(clippy::unwrap_in_result, reason = "a malformed golden fails the test")]
fn request(case: &Value, spark: &str, times: &[String]) -> Option<ReadRequest> {
    let mut request = ReadRequest::default();
    let table = if case["kind"] == "sql" {
        let (table, clause) = parse_sql(&filled(case["sql"].as_str().unwrap()), times);
        request.clause = clause;
        table
    } else {
        for (key, value) in case["options"].as_object().unwrap() {
            let value = filled(value.as_str().unwrap());
            let options: &mut RefOptions = &mut request.options;
            match key.as_str() {
                // Spark 3.5 does not know these for a catalog's table.
                "versionAsOf" | "timestampAsOf" if spark == "3.5.7" => {}
                "versionAsOf" => request.clause = Some(TableVersionSpec::Version(value)),
                "timestampAsOf" => {
                    let at = micros(&value, times);
                    request.clause = Some(TableVersionSpec::TimestampMicros(at));
                }
                "snapshot-id" => options.snapshot_id = Some(value),
                "as-of-timestamp" => options.as_of_timestamp = Some(value),
                "branch" => options.branch = Some(value),
                "tag" => options.tag = Some(value),
                other => panic!("option {other}"),
            }
        }
        filled(case["table"].as_str().unwrap())
    };
    let suffix = table.strip_prefix("cat.db.t").expect("the goldens' table");
    if let Some(segment) = suffix.strip_prefix('.') {
        request.selector = Some(Selector::parse(segment)?);
    }
    Some(request)
}

/// What the golden recorded: the snapshot and schema read, or the message.
fn recorded(case: &Value) -> Result<(i64, i32), String> {
    if let Some(error) = case.get("error") {
        let class = error.get("error_class").and_then(Value::as_str);
        let message = class.map_or_else(|| error["message"].as_str().unwrap(), |c| c);
        return Err(filled(message));
    }
    let rows = case["result"]["rows"].as_array().unwrap();
    let mut ids: Vec<_> = rows.iter().map(|r| r[0].as_i64().unwrap()).collect();
    ids.sort_unstable();
    let snapshot = match ids.as_slice() {
        [1] => 1,
        [1, 2] => 2,
        [1, 2, 3] => 3,
        [1, 4] => 4,
        other => panic!("rows {other:?}"),
    };
    let columns = case["result"]["schema"].as_array().unwrap().len();
    Ok((snapshot, i32::from(columns == 3)))
}

fn replay(spark: &str, dialect: ReadDialect) {
    let path = format!("../../tests/fixtures/iceberg-1.12.0/refs-spark-{spark}.json");
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(path);
    let golden: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let groups = golden["groups"].as_array().unwrap();
    let group = groups.iter().find(|g| g["name"] == "reads").unwrap();
    let cases = group["cases"].as_array().unwrap();
    let times = quoted_times(cases);
    let view = view();
    let mut wrong = Vec::new();
    let mut skipped = 0;
    for case in cases {
        let id = case["id"].as_str().unwrap();
        if NOT_HERE.contains(&id) {
            skipped += 1;
            continue;
        }
        let chosen = request(case, spark, &times)
            .map_or(Ok(None), |request| choose(&view, dialect, &request));
        let got = match chosen {
            Ok(None) => Err("TABLE_OR_VIEW_NOT_FOUND".to_owned()),
            Ok(Some(version)) => resolve(&view, &version)
                .map(|r| (r.snapshot.unwrap().snapshot_id, r.schema_id))
                .map_err(|e| e.message().to_owned()),
            Err(e) => Err(e.message().to_owned()),
        };
        let want = recorded(case);
        if got != want {
            wrong.push(format!("{id}: got {got:?}, want {want:?}"));
        }
    }
    assert_eq!(skipped, NOT_HERE.len());
    assert!(wrong.is_empty(), "Spark {spark}:\n{}", wrong.join("\n"));
}

#[test]
fn spark_4_1_reads() {
    replay("4.1.0", ReadDialect::Current);
}

#[test]
fn spark_4_0_reads() {
    replay("4.0.0", ReadDialect::Legacy);
}

#[test]
fn spark_3_5_reads() {
    replay("3.5.7", ReadDialect::Legacy);
}

#[test]
fn a_selector_is_case_sensitive_and_numbers_are_digits() {
    for name in [
        "BRANCH_b",
        "Tag_x",
        "snapshot_id_",
        "snapshot_id_-1",
        "snapshot_id_1x",
        "at_timestamp_",
        "at_timestamp_+1",
        "files",
    ] {
        assert_eq!(Selector::parse(name), None, "{name}");
    }
    assert_eq!(
        Selector::parse("branch_tag_x"),
        Some(Selector::Branch("tag_x".to_owned()))
    );
}

#[test]
fn a_number_is_a_snapshot_id_before_it_is_a_ref() {
    let mut view = view();
    let named = RefInfo {
        snapshot_id: 2,
        kind: RefKind::Tag,
    };
    view.refs.insert("1".to_owned(), named);
    let request = ReadRequest {
        clause: Some(TableVersionSpec::Version("1".to_owned())),
        ..ReadRequest::default()
    };
    for dialect in [ReadDialect::Legacy, ReadDialect::Current] {
        let got = choose(&view, dialect, &request).unwrap();
        assert_eq!(got, Some(VersionSpec::Id(1)), "{dialect:?}");
    }
}

#[test]
fn a_combination_without_a_golden_is_refused() {
    let one = || Some("1".to_owned());
    let clause = || Some(TableVersionSpec::Version("2".to_owned()));
    let refused = |dialect, request: &ReadRequest| {
        let e = choose(&view(), dialect, request).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{request:?}"
        );
    };
    let branch = RefOptions {
        branch: Some("b".to_owned()),
        ..RefOptions::default()
    };
    let snapshot = RefOptions {
        snapshot_id: one(),
        ..RefOptions::default()
    };
    let with_clause = |options: &RefOptions| ReadRequest {
        clause: clause(),
        options: options.clone(),
        ..ReadRequest::default()
    };
    let with_tag = |options: &RefOptions| ReadRequest {
        selector: Some(Selector::Tag("x".to_owned())),
        options: options.clone(),
        ..ReadRequest::default()
    };
    refused(ReadDialect::Current, &with_clause(&branch));
    refused(ReadDialect::Current, &with_tag(&branch));
    refused(ReadDialect::Legacy, &with_clause(&branch));
    refused(ReadDialect::Legacy, &with_clause(&snapshot));
    refused(ReadDialect::Legacy, &with_tag(&snapshot));
    let both = RefOptions {
        as_of_timestamp: one(),
        ..snapshot
    };
    let only_options = ReadRequest {
        options: both,
        ..ReadRequest::default()
    };
    refused(ReadDialect::Legacy, &only_options);
}

#[test]
fn main_of_a_table_without_snapshots_is_the_empty_table() {
    let view = MetadataView::default();
    let main = RefOptions {
        branch: Some("main".to_owned()),
        ..RefOptions::default()
    };
    let requests = [
        ReadRequest {
            selector: Some(Selector::Branch("main".to_owned())),
            ..ReadRequest::default()
        },
        ReadRequest {
            options: main,
            ..ReadRequest::default()
        },
    ];
    for dialect in [ReadDialect::Legacy, ReadDialect::Current] {
        for request in &requests {
            let version = choose(&view, dialect, request).unwrap().unwrap();
            assert_eq!(resolve(&view, &version).unwrap().snapshot, None);
        }
    }
}

const DIALECTS: [ReadDialect; 2] = [ReadDialect::Legacy, ReadDialect::Current];

fn write_request(
    option: Option<&str>,
    wap_branch: Option<&str>,
    wap_id: Option<&str>,
) -> WriteBranchRequest {
    WriteBranchRequest {
        option: option.map(str::to_owned),
        wap_branch: wap_branch.map(str::to_owned),
        wap_id: wap_id.map(str::to_owned),
    }
}

fn branch(name: &str) -> WriteDestination {
    WriteDestination::Branch(name.to_owned())
}

#[test]
fn a_write_goes_to_the_branch_its_name_or_option_gives() {
    for dialect in DIALECTS {
        for wap in [false, true] {
            for (named, option, want) in [
                (None, None, WriteDestination::Table),
                (Some("b"), None, branch("b")),
                (None, Some("b"), branch("b")),
                (Some("b"), Some("b"), branch("b")),
            ] {
                let request = write_request(option, None, None);
                let got = choose_write_branch(dialect, named, &request, wap).unwrap();
                assert_eq!(got, want, "{dialect:?} {named:?} {option:?} {wap}");
            }
            let request = write_request(Some("o"), None, None);
            let e = choose_write_branch(dialect, Some("n"), &request, wap).unwrap_err();
            assert!(
                e.to_string().contains(
                    "Explicitly configured branch [n] and write option [o] are in conflict"
                ),
                "{e}"
            );
        }
    }
}

#[test]
fn wap_settings_count_only_for_a_table_that_enables_them() {
    for dialect in DIALECTS {
        let both = write_request(None, Some("w"), Some("id"));
        assert_eq!(
            choose_write_branch(dialect, None, &both, false).unwrap(),
            WriteDestination::Table
        );
        let request = write_request(None, Some("w"), None);
        assert_eq!(
            choose_write_branch(dialect, None, &request, true).unwrap(),
            branch("w")
        );
    }
}

#[test]
fn an_explicit_branch_and_a_wap_branch_conflict_only_before_spark_4_1() {
    for (named, option) in [(Some("b"), None), (None, Some("b"))] {
        let request = write_request(option, Some("w"), None);
        let e = choose_write_branch(ReadDialect::Legacy, named, &request, true).unwrap_err();
        assert!(
            e.to_string().contains(
                "Cannot write to both branch and WAP branch, but got branch [b] and WAP branch [w]"
            ),
            "{e}"
        );
        assert_eq!(
            choose_write_branch(ReadDialect::Current, named, &request, true).unwrap(),
            branch("b")
        );
    }
}

#[test]
fn a_staged_write_names_no_branch() {
    let text = "Cannot set both WAP ID and branch, but got ID [id] and branch [w]";
    let both = write_request(None, Some("w"), Some("id"));
    let staged = write_request(None, None, Some("id"));
    for dialect in DIALECTS {
        let e = choose_write_branch(dialect, None, &both, true).unwrap_err();
        assert!(e.to_string().contains(text), "{e}");
        assert_eq!(
            choose_write_branch(dialect, None, &staged, true).unwrap(),
            WriteDestination::Staged("id".to_owned())
        );
        let e = choose_write_branch(dialect, Some("b"), &staged, true).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{e}"
        );
    }
    let e = choose_write_branch(ReadDialect::Legacy, Some("b"), &both, true).unwrap_err();
    assert!(e.to_string().contains(text), "{e}");
    let e = choose_write_branch(ReadDialect::Current, Some("b"), &both, true).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
}
