// SPDX-License-Identifier: Apache-2.0
//! [`IcebergChanges`] on the Spark-written fixture tables: the rows of a snapshot and the changes after it are
//! the rows of the later snapshot.

use std::collections::BTreeMap;

use arrow_array::ArrayRef;
use arrow_cast::cast;
use arrow_cast::display::array_value_to_string;
use arrow_schema::DataType;
use futures::FutureExt as _;
use krishiv_exec::physical::{ScanId, ScanNode};
use krishiv_exec::planner::TableProvider as _;
use krishiv_plan::{ReadSource, Scan};
use krishiv_types::batch::Weights;

use super::*;
use crate::iceberg_v0::mv_sink_tests::{Fixture, commit, own, snapshot_of};
use crate::iceberg_v0::oracle_tests::{Oracle, expected, open_table};
use crate::iceberg_v0::provider_tests::{ixn_schema, provider_session};
use crate::iceberg_v0::sink_tests::range;

/// Rows as text, each with its weight; none with weight 0.
type Rows = BTreeMap<Vec<String>, i64>;

fn ids(name: &str) -> Vec<i64> {
    let exp = expected();
    let ids = exp[name]["snapshots"].as_array().unwrap();
    ids.iter().map(|id| id.as_i64().unwrap()).collect()
}

fn columns(o: &Oracle) -> Vec<String> {
    let schema = o.table.snapshot(&VersionSpec::Current).unwrap().schema;
    schema
        .fields()
        .iter()
        .map(|f| f.name().to_owned())
        .collect()
}

fn changes(o: &Oracle, columns: &[&str]) -> IcebergChanges {
    let provider =
        o.rt.block_on(IcebergTableProvider::open(
            &o.table,
            &VersionSpec::Current,
            &Config::new(),
            1,
        ))
        .unwrap();
    let projection: Vec<_> = columns.iter().map(|c| ColumnPath::new(*c)).collect();
    let schema = provider
        .scan()
        .unwrap()
        .output_schema(&ScanPushdowns {
            projection: Some(projection.clone()),
            ..ScanPushdowns::default()
        })
        .unwrap();
    let table = o
        .table
        .at_metadata(o.table.table.metadata().clone())
        .unwrap();
    IcebergChanges::new(table, Config::new(), projection, schema)
}

fn add(rows: &mut Rows, data: &RecordBatch, weights: &Weights) {
    // Arrow prints no time zone by name without its `chrono-tz` feature: an instant is its stored number.
    let columns: Vec<ArrayRef> = data
        .columns()
        .iter()
        .map(|c| match c.data_type() {
            DataType::Timestamp(_, Some(_)) => cast(c, &DataType::Int64).unwrap(),
            _ => Arc::clone(c),
        })
        .collect();
    for r in 0..data.num_rows() {
        let key = columns
            .iter()
            .map(|c| array_value_to_string(c, r).unwrap())
            .collect();
        *rows.entry(key).or_default() += match weights {
            Weights::Const(w) => *w,
            Weights::Column(w) => w.value(r),
        };
    }
    rows.retain(|_, w| *w != 0);
}

async fn read_units(
    changes: &dyn ChangeSource,
    from: Option<i64>,
    to: i64,
    impatient: bool,
) -> Result<Rows, KrishivError> {
    let mut rows = Rows::new();
    for unit in changes
        .units(from.map(TableVersion), TableVersion(to))
        .await?
    {
        let mut reader = changes.reader(unit).await?;
        loop {
            // Polled once and dropped, then awaited.
            let polled = impatient.then(|| reader.next().now_or_never()).flatten();
            let batch = match polled {
                Some(batch) => batch?,
                None => reader.next().await?,
            };
            let Some(batch) = batch else { break };
            assert_eq!(batch.data().schema(), changes.schema());
            add(&mut rows, batch.data(), batch.weights());
        }
        assert!(reader.next().await?.is_none());
    }
    Ok(rows)
}

fn read(o: &Oracle, changes: &IcebergChanges, from: Option<i64>, to: i64) -> Rows {
    o.rt.block_on(read_units(changes, from, to, false)).unwrap()
}

/// The rows of snapshot `id` as a query gives them.
fn queried(o: &Oracle, columns: &[&str], id: i64) -> Rows {
    let provider =
        o.rt.block_on(IcebergTableProvider::open(
            &o.table,
            &VersionSpec::Id(id),
            &Config::new(),
            1,
        ))
        .unwrap();
    let sql = format!("SELECT {} FROM t", columns.join(", "));
    let mut rows = Rows::new();
    for batch in provider_session(provider).run(&sql).unwrap() {
        add(&mut rows, &batch, &Weights::Const(1));
    }
    rows
}

/// Every range of `name`'s snapshots applied to its first one gives its last.
fn every_range_applies(name: &str, columns: &[&str]) {
    let o = open_table(name, &expected());
    let changes = changes(&o, columns);
    let ids = ids(name);
    let at: Vec<Rows> = ids.iter().map(|id| queried(&o, columns, *id)).collect();
    assert!(at.iter().any(|rows| !rows.is_empty()));
    for (t, to) in ids.iter().enumerate() {
        assert_eq!(read(&o, &changes, None, *to), at[t], "{name}: all of {t}");
        for (f, from) in ids.iter().enumerate().take(t + 1) {
            let mut rows = at[f].clone();
            for (row, weight) in read(&o, &changes, Some(*from), *to) {
                *rows.entry(row).or_default() += weight;
            }
            rows.retain(|_, w| *w != 0);
            assert_eq!(rows, at[t], "{name}: {f} to {t}");
        }
    }
}

fn all_columns_apply(name: &str) {
    let names = columns(&open_table(name, &expected()));
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    every_range_applies(name, &names);
}

#[test]
fn appends_apply() {
    all_columns_apply("basic");
}

#[test]
fn position_deletes_apply() {
    all_columns_apply("pos_deletes");
}

#[test]
fn deletion_vectors_apply() {
    all_columns_apply("dvs");
}

#[test]
fn a_partitioned_table_applies() {
    all_columns_apply("partitioned");
}

#[test]
fn nested_columns_apply() {
    all_columns_apply("nested");
}

#[test]
fn a_projection_is_read_in_its_order() {
    let mut names = columns(&open_table("pos_deletes", &expected()));
    names.reverse();
    names.truncate(2);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    every_range_applies("pos_deletes", &names);
}

/// The files written before a column was added give it as the current schema reads them.
#[test]
fn a_table_whose_schema_changed_is_read_whole() {
    let o = open_table("evolved", &expected());
    let names = columns(&o);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let last = *ids("evolved").last().unwrap();
    assert_eq!(
        read(&o, &changes(&o, &names), None, last),
        queried(&o, &names, last)
    );
}

#[test]
fn no_column_still_counts_the_rows() {
    let o = open_table("pos_deletes", &expected());
    let changes = changes(&o, &[]);
    let ids = ids("pos_deletes");
    let count = |from, to| -> i64 { read(&o, &changes, from, to).values().sum() };
    let rows = |id| -> i64 { queried(&o, &["*"], id).values().sum() };
    // An insert of 20 rows, a delete of three, an update.
    let counts = [rows(ids[0]), rows(ids[1]), rows(ids[2])];
    assert_eq!(counts, [20, 17, 17]);
    assert_eq!(count(None, ids[2]), 17);
    assert_eq!(count(Some(ids[0]), ids[1]), -3);
    assert_eq!(count(Some(ids[1]), ids[2]), 0);
}

#[test]
fn a_dropped_read_loses_no_rows() {
    for name in ["basic", "dvs"] {
        let o = open_table(name, &expected());
        let names = columns(&o);
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let changes = changes(&o, &names);
        let ids = ids(name);
        let (first, last) = (ids[0], *ids.last().unwrap());
        for from in [None, Some(first)] {
            let whole = read(&o, &changes, from, last);
            assert!(!whole.is_empty());
            let dropped = o.rt.block_on(read_units(&changes, from, last, true));
            assert_eq!(dropped.unwrap(), whole, "{name}");
        }
    }
}

#[test]
fn the_same_range_gives_the_same_units() {
    let o = open_table("pos_deletes", &expected());
    let ids = ids("pos_deletes");
    let units = |from: Option<i64>| {
        let changes = changes(&o, &[]);
        let units = changes.units(from.map(TableVersion), TableVersion(ids[2]));
        o.rt.block_on(units).unwrap()
    };
    for from in [None, Some(ids[0])] {
        assert!(!units(from).is_empty());
        assert_eq!(units(from), units(from));
    }
    assert_eq!(units(Some(ids[2])), []);
}

#[test]
fn a_backward_range_and_an_unknown_snapshot_are_refused() {
    let o = open_table("basic", &expected());
    let changes = changes(&o, &[]);
    let ids = ids("basic");
    for (from, to) in [(ids[1], ids[0]), (ids[0], 1), (1, ids[1])] {
        let units = changes.units(Some(TableVersion(from)), TableVersion(to));
        let e = o.rt.block_on(units).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_TIME_TRAVEL_NOT_FOUND",
            "{e}"
        );
    }
}

/// What `reaches` says of two snapshots is whether their range can be planned.
#[test]
fn a_range_is_reached_when_it_can_be_planned() {
    for name in ["basic", "pos_deletes"] {
        let o = open_table(name, &expected());
        let changes = changes(&o, &[]);
        let mut ids = ids(name);
        ids.push(1);
        for (f, from) in ids.iter().enumerate() {
            for (t, to) in ids.iter().enumerate() {
                let (from, to) = (TableVersion(*from), TableVersion(*to));
                let reached = o.rt.block_on(changes.reaches(from, to)).unwrap();
                let unknown = ids.len() - 1;
                assert_eq!(
                    reached,
                    f == t || (f < t && t != unknown),
                    "{name}: {f} {t}"
                );
                if f != t {
                    let planned = o.rt.block_on(changes.units(Some(from), to));
                    assert_eq!(planned.is_ok(), reached, "{name}: {f} {t}");
                }
            }
        }
    }
}

/// Newer snapshots may have smaller ids; a rolled back or expired one is not reached.
#[test]
fn a_walk_follows_parents_not_numbers() {
    // 9 <- 5 <- 2 is the history now; 7 was made on 5 and rolled back. 4's parent 3 expired.
    let parents = BTreeMap::from([
        (9, None),
        (5, Some(9)),
        (2, Some(5)),
        (7, Some(5)),
        (4, Some(3)),
    ]);
    let reaches = |from, to| descends(from, to, parents.len(), |id| parents.get(&id).copied());
    for (from, to) in [(9, 5), (9, 2), (5, 2), (5, 7), (2, 2)] {
        assert!(reaches(from, to), "{from} {to}");
    }
    for (from, to) in [(2, 5), (5, 9), (7, 2), (2, 7), (9, 4), (3, 4), (9, 8)] {
        assert!(!reaches(from, to), "{from} {to}");
    }
    let circle = BTreeMap::from([(1, Some(2)), (2, Some(1)), (3, None)]);
    assert!(!descends(3, 1, 3, |id| circle.get(&id).copied()));
}

#[test]
fn a_snapshot_with_many_files_is_cut_into_slices() {
    let cut: Vec<_> = slices(7, 5, 2)
        .map(|u| match u {
            Unit::Changes {
                snapshot: 7,
                first,
                count,
            } => (first, count),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(cut, [(0, 2), (2, 2), (4, 1)]);
    assert_eq!(slices(7, 0, 2).count(), 0);
}

/// Slices of one file each read together what the snapshot's one unit reads.
#[test]
fn slices_together_hold_the_snapshots_changes() {
    let o = open_table("partitioned", &expected());
    let names = columns(&o);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let changes = changes(&o, &names);
    let id = ids("partitioned")[0];
    let files = o.rt.block_on(changes.made_by(id)).unwrap().changes.len();
    assert!(files > 1);
    let mut rows = Rows::new();
    for unit in slices(id, files, 1) {
        o.rt.block_on(async {
            let unit = encode(&unit).unwrap();
            let mut reader = changes.reader(unit).await.unwrap();
            while let Some(batch) = reader.next().await.unwrap() {
                add(&mut rows, batch.data(), batch.weights());
            }
        });
    }
    assert_eq!(rows, queried(&o, &names, id));
}

#[test]
fn a_unit_of_another_version_or_past_the_changes_is_refused() {
    let o = open_table("basic", &expected());
    let changes = changes(&o, &[]);
    let past = Unit::Changes {
        snapshot: ids("basic")[1],
        first: 1_000,
        count: 1,
    };
    let past = encode(&past).unwrap();
    let mut newer = past.clone();
    newer.version += 1;
    for (unit, text) in [(past, "not 1 from 1000"), (newer, "of version 2")] {
        let Err(e) = o.rt.block_on(changes.reader(unit)) else {
            panic!("{text}");
        };
        assert!(e.to_string().contains(text), "{e}");
    }
}

/// A scan of the column `id`.
fn scan_of_id() -> ScanNode {
    ScanNode {
        id: ScanId(0),
        scan: Scan {
            source: ReadSource::Table {
                name: vec!["t".to_owned()],
                options: BTreeMap::new(),
                time_travel: None,
            },
            output: Vec::new(),
            version: None,
            variant_requests: Vec::new(),
        },
        projection: vec![ColumnPath::new("id")],
        filter: None,
        runtime_filters: Vec::new(),
        row_stage: krishiv_exec::RowStageSettings::default(),
        row_id: false,
        decided: None,
    }
}

/// A table a catalog commits to gives its changes; one read at a version, or read with files skipped, none.
#[test]
fn a_tables_scan_tells_its_changes() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let [first, second] = [(1, range(0, 3)), (2, range(3, 5))]
        .map(|(epoch, rows)| f.append(&sink, &commit(own(), epoch), vec![rows]).unwrap());
    let (first, second) = (snapshot_of(&first), snapshot_of(&second));
    let source = |version: &VersionSpec, config: &Config| {
        let table = f.table();
        let provider = IcebergTableProvider::open(&table, version, config, 1);
        let provider = f.env.rt.block_on(provider).unwrap();
        provider.change_source(&scan_of_id()).unwrap()
    };

    let changes = source(&VersionSpec::Current, &Config::new()).unwrap();
    let ids = |from, to| -> Vec<String> {
        let read = read_units(&*changes, from, to, false);
        let rows = f.env.rt.block_on(read).unwrap();
        assert!(rows.values().all(|w| *w == 1));
        rows.into_keys().map(|row| row.join(",")).collect()
    };
    assert_eq!(ids(None, first), ["0", "1", "2"]);
    assert_eq!(ids(Some(first), second), ["3", "4"]);
    assert_eq!(ids(None, second), ["0", "1", "2", "3", "4"]);

    assert!(source(&VersionSpec::Id(first), &Config::new()).is_none());
    for key in [
        "spark.sql.files.ignoreMissingFiles",
        "spark.sql.files.ignoreCorruptFiles",
    ] {
        let mut config = Config::new();
        config.set(key, "true").unwrap();
        assert!(source(&VersionSpec::Current, &config).is_none(), "{key}");
    }
}

/// A table whose snapshot 1 is of schema 0, 2 of the current schema 1, and 3 of none. Schema 1 drops `b` and
/// adds it again, widens `c`, renames `d` to `e` and keeps `a`; `s` has one field replaced.
fn evolved() -> TableMetadata {
    let field = |id: i32, name: &str, of: serde_json::Value| serde_json::json!({"id": id, "name": name, "required": false, "type": of});
    let part = |id: i32| {
        serde_json::json!({"type": "struct",
            "fields": [{"id": id, "name": "x", "required": false, "type": "int"}]})
    };
    let snapshot = |id: i64, schema: Option<i32>| {
        let mut snapshot = serde_json::json!({"snapshot-id": id, "sequence-number": id,
            "timestamp-ms": 1_700_000_000_000_i64 + id, "manifest-list": format!("s3://b/t/{id}.avro"),
            "summary": {"operation": "append"}});
        if let Some(schema) = schema {
            snapshot["schema-id"] = schema.into();
        }
        snapshot
    };
    serde_json::from_value(serde_json::json!({
        "format-version": 2, "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": "s3://b/t", "last-sequence-number": 3,
        "last-updated-ms": 1_700_000_000_003_i64, "last-column-id": 8, "current-schema-id": 1,
        "schemas": [
            {"type": "struct", "schema-id": 0, "fields": [
                field(1, "a", "int".into()), field(2, "b", "int".into()), field(3, "c", "int".into()),
                field(4, "d", "int".into()), field(5, "s", part(6))]},
            {"type": "struct", "schema-id": 1, "fields": [
                field(1, "a", "int".into()), field(7, "b", "int".into()), field(3, "c", "long".into()),
                field(4, "e", "int".into()), field(5, "s", part(8))]}],
        "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
        "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}], "properties": {},
        "current-snapshot-id": 2, "refs": {"main": {"snapshot-id": 2, "type": "branch"}},
        "snapshots": [snapshot(1, Some(0)), snapshot(2, Some(1)), snapshot(3, None)],
        "snapshot-log": [], "metadata-log": []
    }))
    .unwrap()
}

#[test]
fn a_column_is_the_same_by_its_id_and_type() {
    let metadata = evolved();
    let same = |from, columns: &[ColumnPath]| same_columns(&metadata, from, columns);
    assert!(same(1, &[]));
    assert!(same(1, &[ColumnPath::new("a")]));
    for changed in ["b", "c", "e", "s"] {
        assert!(!same(1, &[ColumnPath::new("a"), ColumnPath::new(changed)]));
        assert!(same(2, &[ColumnPath::new(changed)]), "{changed}");
    }
    assert!(!same(1, &[ColumnPath::nested(["s", "x"])]));
    assert!(!same(3, &[ColumnPath::new("a")]), "it names no schema");
    assert!(!same(4, &[]), "it is not there");
}
