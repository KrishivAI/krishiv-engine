// SPDX-License-Identifier: Apache-2.0
//! Every case of delta-spark's conflict matrix, committed through Krishiv: a transaction that read
//! the base table meets the commit file delta-spark's winner wrote, and must end as delta-spark's
//! own loser did (success, or the same error class and SQLSTATE).
//!
//! The matrix is `tests/fixtures/delta-4.4.1/own-commit/CONFLICT-dv-{false,true}.json`, from
//! `tests/scripts/gen_delta_conflict_matrix.scala` (Spark 4.2.0 + delta-spark 4.4.1). A Krishiv
//! loser rewrites whole files, also where delta-spark's wrote a deletion vector. The OPTIMIZE
//! losers are counted and skipped: Krishiv has no OPTIMIZE yet, and its reads are its input files.

use super::writer::{evolve, metadata_only, read_metadata, upgrade, with_config};
use super::*;

/// The matrix with deletion vectors on (`dv`) or off in the base table.
fn matrix(dv: bool) -> Value {
    let path = fixture()
        .parent()
        .unwrap()
        .join(format!("own-commit/CONFLICT-dv-{dv}.json"));
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// A read of partition `p = value` of the matrix's table, whose `p` is an INT.
fn reads(value: i32) -> ReadSet {
    ReadSet {
        predicates: vec![Arc::new(Predicate::eq(
            Expression::column(["p"]),
            Expression::literal(value),
        ))],
        ..ReadSet::default()
    }
}

/// The live files of `snapshot` that `keep` accepts, `count` of them, as removes.
fn removes(
    env: &Env,
    snapshot: &SnapshotRef,
    count: usize,
    keep: impl Fn(&FileAction) -> bool + Send + 'static,
) -> Vec<StagedRemoves> {
    let snapshot = Arc::clone(snapshot);
    env.rt
        .block_on(env.engine.delta_blocking(move |e| {
            let scan = snapshot.scan_builder().build().unwrap();
            let mut out = Vec::new();
            let mut selected = 0;
            for m in scan.scan_metadata(e).unwrap() {
                let (data, live) = m.unwrap().scan_files.into_parts();
                let scan_rows = KrishivEngineData::from_engine_data(data)
                    .unwrap()
                    .into_batch();
                let selection: Vec<bool> = (0..scan_rows.num_rows())
                    .map(|i| {
                        // Only live rows have a path.
                        live.get(i).copied().unwrap_or(true) && {
                            let mut one = vec![false; scan_rows.num_rows()];
                            one[i] = true;
                            let one = StagedRemoves {
                                scan_rows: scan_rows.clone(),
                                selection: one,
                            };
                            keep(&remove_actions(&one).unwrap()[0])
                        }
                    })
                    .collect();
                let n = selection.iter().filter(|s| **s).count();
                selected += n;
                if n > 0 {
                    out.push(StagedRemoves {
                        scan_rows,
                        selection,
                    });
                }
            }
            assert_eq!(selected, count, "files to remove");
            out
        }))
        .unwrap()
}

fn in_partition(file: &FileAction, p: &str) -> bool {
    file.partition_values.get("p") == Some(&Some(p.to_owned()))
}

/// What the matrix's loser `op` stages: it works on partition 0, and on the file of id 1.
fn loser(env: &Env, s: &SnapshotRef, op: &str, first_file: &str) -> StagedCommit {
    let new_file = || vec![add_values("loser.parquet", &[("p", Some("0"))])];
    let writes = |read_set, removes| StagedCommit {
        removes,
        ..staged("loser", new_file(), read_set)
    };
    match op {
        "delete" | "update" | "merge" => {
            let path = first_file.to_owned();
            writes(reads(0), removes(env, s, 1, move |f| f.path == path))
        }
        "append" => writes(ReadSet::default(), Vec::new()),
        "append_read" => writes(reads(0), Vec::new()),
        "replace_where" => writes(reads(0), removes(env, s, 2, |f| in_partition(f, "0"))),
        "overwrite" => writes(whole_table(), removes(env, s, 4, |_| true)),
        "metadata" => metadata_only(
            "SET TBLPROPERTIES",
            evolve(with_config(&read_metadata(s), &[("krishiv.loser", "x")])),
        ),
        "protocol" => metadata_only("UPGRADE PROTOCOL", upgrade(&["vacuumProtocolCheck"])),
        other => panic!("no loser `{other}`"),
    }
}

/// Runs the matrix; `(cases run, OPTIMIZE losers skipped)`.
fn run(dv: bool) -> (usize, usize) {
    let matrix = matrix(dv);
    let base = matrix["base"].as_array().unwrap();
    let table = tempfile::tempdir().unwrap();
    std::fs::create_dir(table.path().join("_delta_log")).unwrap();
    for (version, actions) in base.iter().enumerate() {
        let text: String = actions
            .as_array()
            .unwrap()
            .iter()
            .map(|a| format!("{a}\n"))
            .collect();
        let name = format!("_delta_log/{version:020}.json");
        std::fs::write(table.path().join(name), text).unwrap();
    }
    // The first insert wrote ids 1 and 2 to one file of partition 0.
    let first_file = base[1]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["add"]["partitionValues"]["p"] == "0")
        .unwrap()["add"]["path"]
        .as_str()
        .unwrap();

    let (mut ran, mut skipped) = (0, 0);
    let mut wrong = Vec::new();
    for case in matrix["cases"].as_array().unwrap() {
        let [op, winner, at] = ["loser", "winner", "at"].map(|k| case[k].as_str().unwrap());
        let name = format!("{op} against {winner} ({at})");
        assert_eq!(case["winner_ran_in_commit"], true, "{name}");
        assert_eq!(case["winner_result"]["ok"], true, "{name}");
        if op == "optimize" {
            skipped += 1;
            continue;
        }
        ran += 1;
        let env = Env::of(table.path(), DeltaLimits::default());
        let s = env.snapshot();
        let read = s.version();
        let staged = loser(&env, &s, op, first_file);
        let won = matrix["winners"][format!("{winner}/{at}")]
            .as_array()
            .unwrap();
        env.write_commit(read + 1, won);
        let got = match env.commit(&s, staged) {
            Ok(done) => {
                assert_eq!(done.version, read + 2, "{name}");
                "ok".to_owned()
            }
            Err(e) => {
                assert_eq!(env.latest(), read + 1, "{name}: a conflict committed");
                let class = e.error_class();
                format!("{} {}", class.name(), class.sql_state().unwrap_or("-"))
            }
        };
        let theirs = &case["loser_result"];
        let want = if theirs["ok"] == true {
            "ok".to_owned()
        } else {
            let [class, state] = ["class", "sqlstate"].map(|k| theirs[k].as_str().unwrap());
            format!("{class} {state}")
        };
        if got != want {
            wrong.push(format!("{name}: delta-spark {want}, Krishiv {got}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    (ran, skipped)
}

#[test]
fn conflicts_as_delta_spark() {
    assert_eq!(run(false), (180, 20));
}

#[test]
fn conflicts_as_delta_spark_with_deletion_vectors() {
    assert_eq!(run(true), (33, 11));
}
