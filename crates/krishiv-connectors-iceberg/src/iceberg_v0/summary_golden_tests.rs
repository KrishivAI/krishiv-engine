// SPDX-License-Identifier: Apache-2.0
//! Snapshot summaries against Spark's (IF-9): `tests/spark-golden/iceberg-oracle/summaries.json`, recorded from
//! Spark 4.1.0 + Iceberg 1.12.0, holds the operation and summary map of the snapshot each statement added to a
//! four-row table of `(id, x, name)`, for v2/v3 x copy-on-write/merge-on-read x partitioned/unpartitioned.
//! The same statements run here through Krishiv's append sink and row-level tables; every golden key whose value
//! is not masked (`<varies>`) must be Krishiv's, and the operation must match. Keys Krishiv adds
//! (`krishiv.write-id`, ...) are ignored. A difference is listed in [`KNOWN`] with its reason, never loosened. DELETE is planned as the session plans it:
//! metadata-only (`delete_where`) when the table takes the filter whole, else a row-level rewrite. Not yet driven: MERGE,
//! INSERT OVERWRITE (dynamic).

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
use krishiv_exec::planner::RowLevelOperation;
use serde_json::Value;

use super::cow_tests::{Dml, append, create};
use super::delete_where_tests::{delete_where, table, x_is};
use super::provider_tests::env;
use super::sink_tests::provider;
use super::sink_tests::{Catalog, input_schema};
use krishiv_io::{CmpOp, ColumnPath, PushdownExpr, ScalarValue};

/// `(variant/statement, why Krishiv's summary differs)`; filled from a run, each entry a decision.
const REFUSED: &str = "UPDATE of a v3 table through merge-on-read is refused (the rewrite carries no lineage columns)";
const KNOWN: &[(&str, &str)] = &[
    ("v3/merge-on-read/part/update", REFUSED),
    ("v3/merge-on-read/part/update_none", REFUSED),
    ("v3/merge-on-read/unpart/update", REFUSED),
    ("v3/merge-on-read/unpart/update_none", REFUSED),
];

fn goldens() -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/spark-golden/iceberg-oracle/summaries.json");
    serde_json::from_str(&std::fs::read_to_string(path).expect("summaries.json"))
        .expect("summaries.json is JSON")
}

/// The golden's four rows: (1,1,a), (2,1,b), (3,2,c), (4,2,d).
fn base_rows() -> RecordBatch {
    batch(&[(1, 1, "a"), (2, 1, "b"), (3, 2, "c"), (4, 2, "d")])
}

fn batch(rows: &[(i64, i32, &str)]) -> RecordBatch {
    let names: Vec<&str> = rows.iter().map(|r| r.2).collect();
    let names: ArrayRef = match krishiv_types::DataType::String.to_arrow() {
        arrow_schema::DataType::Utf8View => Arc::new(arrow_array::StringViewArray::from(names)),
        _ => Arc::new(arrow_array::StringArray::from(names)),
    };
    RecordBatch::try_new(
        input_schema(),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            names,
        ],
    )
    .unwrap()
}

fn id_is(v: i64) -> PushdownExpr {
    PushdownExpr::cmp(ColumnPath::new("id"), CmpOp::Eq, ScalarValue::Int64(v))
}

use std::sync::Arc;

/// The operation and summary of every snapshot added since `before`.
fn added(catalog: &Catalog, before: &HashSet<i64>) -> Vec<(String, BTreeMap<String, String>)> {
    let m = catalog.metadata();
    let mut snaps: Vec<_> = m
        .snapshots()
        .filter(|s| !before.contains(&s.snapshot_id()))
        .collect();
    snaps.sort_by_key(|s| s.sequence_number());
    snaps
        .into_iter()
        .map(|s| {
            let sm = s.summary();
            (
                // Debug of Operation is `Append`, `Overwrite`, `Delete`, `Replace`.
                format!("{:?}", sm.operation).to_lowercase(),
                sm.additional_properties
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            )
        })
        .collect()
}

/// What differs between Krishiv's snapshots and the golden's, one line each.
fn diff(golden: &Value, got: &[(String, BTreeMap<String, String>)]) -> Vec<String> {
    let want = golden["snapshots"].as_array().expect("snapshots");
    let mut out = Vec::new();
    if want.len() != got.len() {
        out.push(format!("{} snapshots, Spark {}", got.len(), want.len()));
        return out;
    }
    for (i, (w, (op, props))) in want.iter().zip(got).enumerate() {
        if w["operation"].as_str() != Some(op.as_str()) {
            out.push(format!("#{i} operation {op}, Spark {}", w["operation"]));
        }
        for (k, v) in w["summary"].as_object().expect("summary") {
            let v = v.as_str().expect("string values");
            if v == "<varies>" || ["app-name", "engine-name"].contains(&k.as_str()) {
                continue;
            }
            match props.get(k) {
                Some(g) if g == v => {}
                Some(g) => out.push(format!("#{i} {k} = {g}, Spark {v}")),
                None => out.push(format!("#{i} {k} missing, Spark {v}")),
            }
        }
    }
    out
}

/// One golden variant: the statements this crate can drive.
fn variant(key: &str, golden: &Value, bad: &mut BTreeMap<String, Vec<String>>) {
    let mut parts = key.split('/');
    let version: u8 = parts
        .next()
        .unwrap()
        .trim_start_matches('v')
        .parse()
        .unwrap();
    let mor = parts.next().unwrap() == "merge-on-read";
    let partitioned = parts.next().unwrap() == "part";
    let mode = if mor {
        "merge-on-read"
    } else {
        "copy-on-write"
    };
    let props = [
        ("write.delete.mode", mode),
        ("write.update.mode", mode),
        ("write.merge.mode", mode),
    ];
    for name in [
        "ctas",
        "insert",
        "insert_empty",
        "delete_partition",
        "delete_rows",
        "delete_none",
        "update",
        "update_none",
    ] {
        let env = env();
        let t = create(&env, version, partitioned, &props);
        let catalog = Catalog::new(&t);
        // CTAS is the statement that fills the table: its snapshot is the first one.
        if name != "ctas" {
            append(&env, &catalog, base_rows());
        }
        let before: HashSet<i64> = catalog
            .metadata()
            .snapshots()
            .map(|s| s.snapshot_id())
            .collect();
        let result = match name {
            "ctas" => {
                // The oracle's CTAS selects two rows, one per partition.
                append(&env, &catalog, batch(&[(1, 1, "a"), (2, 2, "b")]));
                Ok(())
            }
            "insert_empty" => {
                append(&env, &catalog, batch(&[]));
                Ok(())
            }
            "insert" => {
                append(&env, &catalog, batch(&[(5, 3, "e"), (6, 3, "f")]));
                Ok(())
            }
            "delete_partition" | "delete_rows" | "delete_none" => {
                let cond = match name {
                    "delete_partition" => "x = 2",
                    "delete_rows" => "id = 1",
                    _ => "id = 99",
                };
                // As the session plans a DELETE: metadata-only when the table can take the filter whole.
                let filter = match name {
                    "delete_partition" => x_is(2),
                    "delete_rows" => id_is(1),
                    _ => id_is(99),
                };
                let p = provider(&env, &catalog.location(), &catalog);
                if table(&p).can_delete_where(&filter).unwrap() {
                    delete_where(&env, &p, &filter)
                } else {
                    let d = Dml::open(&env, &catalog, RowLevelOperation::Delete);
                    if mor {
                        d.mor_delete(cond)
                    } else {
                        d.delete(cond)
                    }
                }
            }
            _ => {
                let cond = if name == "update" {
                    "id = 2"
                } else {
                    "id = 99"
                };
                let d = Dml::open(&env, &catalog, RowLevelOperation::Update);
                if mor {
                    d.mor_update(cond, "'z'")
                } else {
                    d.update(cond, "'z'")
                }
            }
        };
        let id = format!("{key}/{name}");
        let lines = match (&result, golden[name].get("error")) {
            (_, Some(_)) => vec!["Spark refuses; not compared".to_owned()],
            (Err(e), None) => vec![format!("Krishiv failed: {e}")],
            (Ok(()), None) => diff(&golden[name], &added(&catalog, &before)),
        };
        if lines
            .first()
            .is_some_and(|l| l.starts_with("Spark refuses"))
        {
            continue;
        }
        if !lines.is_empty() {
            bad.insert(id, lines);
        }
    }
}

#[test]
fn krishiv_summaries_match_sparks() {
    let g = goldens();
    let mut bad = BTreeMap::new();
    for (key, cases) in g.as_object().unwrap() {
        if key.starts_with('v') && key.contains('/') {
            variant(key, cases, &mut bad);
        }
    }
    let known: BTreeSet<&str> = KNOWN.iter().map(|k| k.0).collect();
    let unexpected: Vec<_> = bad
        .iter()
        .filter(|(k, _)| !known.contains(k.as_str()))
        .collect();
    for (k, v) in &bad {
        eprintln!("{k}:\n  {}", v.join("\n  "));
    }
    assert!(
        unexpected.is_empty(),
        "{} statements differ from Spark's summaries",
        unexpected.len()
    );
    for k in known {
        assert!(
            bad.contains_key(k),
            "{k} no longer differs: remove it from KNOWN"
        );
    }
}
