// SPDX-License-Identifier: Apache-2.0
//! The planner against delta-spark 4.4.1's commits (`tests/fixtures/delta-4.4.1/OPTIMIZE.json`),
//! and the rules those tables are too small to reach.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::Value;

use super::*;

const GOLDENS: &str = include_str!("../../../../tests/fixtures/delta-4.4.1/OPTIMIZE.json");
const GIB: u64 = 1 << 30;

fn file(unit: usize, size: u64) -> Candidate {
    Candidate {
        unit,
        partition: 0,
        size,
        records: Some(10),
        deleted: None,
        cube: None,
        foreign_provider: false,
    }
}

fn in_cube(unit: usize, size: u64, id: &str, column: &str) -> Candidate {
    let cube = Cube {
        id: id.to_owned(),
        columns: vec![column.to_owned()],
    };
    Candidate {
        cube: Some(cube),
        ..file(unit, size)
    }
}

fn units(files: &[Candidate]) -> Vec<usize> {
    files.iter().map(|f| f.unit).collect()
}

fn bins(plan: &OptimizePlan) -> Vec<Vec<usize>> {
    plan.bins.iter().map(|b| units(&b.files)).collect()
}

fn compaction() -> Mode {
    Mode::Compaction {
        min_file_size: GIB,
        max_deleted_ratio: 0.05,
    }
}

fn clustering(full: bool, min_cube_size: u64) -> Mode {
    Mode::Clustering {
        columns: vec!["x".to_owned()],
        full,
        min_cube_size,
        target_cube_size: 150 * GIB,
    }
}

/// A golden table's live files, replayed from its commits.
#[derive(Default)]
struct Table {
    live: BTreeMap<String, Value>,
    sizes: HashMap<String, u64>,
    clustered_by: Vec<String>,
    conf: HashMap<String, u64>,
}

impl Table {
    fn conf(&self, key: &str, default: u64) -> u64 {
        self.conf.get(key).copied().unwrap_or(default)
    }

    fn apply(&mut self, step: &Value) {
        let sql = step["sql"].as_str().unwrap_or_default();
        let key = |k: &str| k.trim().rsplit('.').next().unwrap_or_default().to_owned();
        if let Some((k, v)) = sql.strip_prefix("SET ").and_then(|s| s.split_once('=')) {
            if let Ok(v) = v.trim().parse() {
                self.conf.insert(key(k), v);
            }
        } else if let Some(k) = sql.strip_prefix("RESET ") {
            self.conf.remove(&key(k));
        }
        for (path, f) in step["files"].as_object().into_iter().flatten() {
            self.sizes.insert(path.clone(), f["size"].as_u64().unwrap());
        }
        for commit in step["commits"].as_array().into_iter().flatten() {
            let actions = commit["actions"].as_array().unwrap();
            for path in removed(actions) {
                self.live.remove(&path);
            }
            for a in actions {
                if let Some(add) = a.get("add") {
                    let path = add["path"].as_str().unwrap().to_owned();
                    self.live.insert(path, add.clone());
                }
                let domain = &a["domainMetadata"];
                if domain["domain"] == "delta.clustering" {
                    let c = json(&domain["configuration"]);
                    self.clustered_by = c["clusteringColumns"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(|c| strings(c).join("."))
                        .collect();
                }
            }
        }
    }

    /// The files `predicate` selects, and their paths by unit.
    fn candidates(&self, predicate: &str) -> (Vec<Candidate>, Vec<String>) {
        let mut partitions = Vec::new();
        let mut files = Vec::new();
        let mut paths = Vec::new();
        for (path, add) in &self.live {
            let values = &add["partitionValues"];
            let v = values["v"].as_str();
            let selected = match predicate {
                "" | "true" => true,
                "v = 'a'" => v == Some("a"),
                "v = 'zzz'" => v == Some("zzz"),
                "v IN ('b', 'c') OR v IS NULL" => matches!(v, None | Some("b" | "c")),
                other => panic!("no rule for the predicate {other}"),
            };
            if !selected {
                continue;
            }
            let partition = partitions.iter().position(|p| *p == values);
            let partition = partition.unwrap_or_else(|| {
                partitions.push(values);
                partitions.len() - 1
            });
            let tags = &add["tags"];
            files.push(Candidate {
                unit: paths.len(),
                partition,
                size: self.sizes[path],
                records: json(&add["stats"])["numRecords"].as_u64(),
                deleted: add["deletionVector"]["cardinality"].as_u64(),
                cube: tags["ZCUBE_ID"].as_str().map(|id| Cube {
                    id: id.to_owned(),
                    columns: strings(&json(&tags["ZCUBE_ZORDER_BY"])),
                }),
                foreign_provider: false,
            });
            paths.push(path.clone());
        }
        (files, paths)
    }
}

fn json(text: &Value) -> Value {
    serde_json::from_str(text.as_str().unwrap_or("null")).unwrap()
}

fn strings(list: &Value) -> Vec<String> {
    let list = list.as_array().into_iter().flatten();
    list.map(|s| s.as_str().unwrap().to_owned()).collect()
}

fn removed(actions: &[Value]) -> BTreeSet<String> {
    let removes = actions.iter().filter_map(|a| a.get("remove"));
    removes
        .map(|r| r["path"].as_str().unwrap().to_owned())
        .collect()
}

/// The predicate text of an `OPTIMIZE` or `REORG`.
fn predicate(sql: &str) -> &str {
    let text = sql.split_once(" WHERE ").map_or("", |(_, p)| p);
    let text = text.split(" ZORDER BY").next().unwrap_or_default();
    text.split(" APPLY").next().unwrap_or_default().trim()
}

#[test]
fn plans_the_files_spark_rewrites() {
    let goldens: Value = serde_json::from_str(GOLDENS).unwrap();
    let mut checked = 0;
    for case in goldens["cases"].as_array().unwrap() {
        let name = case["case"].as_str().unwrap();
        let mut table = Table::default();
        for step in case["steps"].as_array().unwrap() {
            let sql = step["sql"].as_str().unwrap();
            let reorg = sql.starts_with("REORG");
            if (reorg || sql.starts_with("OPTIMIZE")) && step["error"].is_null() {
                check(name, sql, reorg, &table, step);
                checked += 1;
            }
            table.apply(step);
        }
    }
    assert_eq!(checked, 56);
}

fn check(name: &str, sql: &str, reorg: bool, table: &Table, step: &Value) {
    let at = format!("{name}: {sql}");
    let (files, paths) = table.candidates(predicate(sql));
    let considered = files.len();
    let mode = if !table.clustered_by.is_empty() {
        Mode::Clustering {
            columns: table.clustered_by.clone(),
            full: sql.contains(" FULL"),
            min_cube_size: table.conf("threshold", 100 * GIB),
            target_cube_size: table.conf("targetCubeSize", 150 * GIB),
        }
    } else if sql.contains("ZORDER BY") {
        Mode::ZOrder
    } else if reorg {
        // Only this table has files with a column dropped since.
        let dropped = name == "column_mapping";
        Mode::Purge {
            extra_columns: files.iter().filter(|_| dropped).map(|f| f.unit).collect(),
        }
    } else {
        Mode::Compaction {
            min_file_size: table.conf("minFileSize", GIB),
            max_deleted_ratio: 0.05,
        }
    };
    let plan = plan(&mode, files, table.conf("maxFileSize", GIB));

    let metrics = &step["result"][0]["struct"]["metrics"]["struct"];
    assert_eq!(metrics["totalConsideredFiles"], considered, "{at}");
    assert_eq!(metrics["numBins"], plan.bins.len(), "{at}");
    let stats = &metrics["clusteringStats"]["struct"];
    assert_eq!(stats.is_null(), plan.cubes.is_none(), "{at}");
    if let Some((input, output)) = &plan.cubes {
        let count = |key: &str| {
            let c = &stats[key]["struct"];
            (c["numFiles"].as_u64().unwrap(), c["size"].as_u64().unwrap())
        };
        let (cubes, others) = (input.in_cubes, input.others);
        assert_eq!(count("inputZCubeFiles"), (cubes.files, cubes.bytes), "{at}");
        assert_eq!(
            count("inputOtherFiles"),
            (others.files, others.bytes),
            "{at}"
        );
        assert_eq!(stats["inputNumZCubes"], input.cubes, "{at}");
        let (cubes, others) = (output.in_cubes, output.others);
        let merged = (cubes.files + others.files, cubes.bytes + others.bytes);
        assert_eq!(count("mergedFiles"), merged, "{at}");
    }

    let commits = step["commits"].as_array().into_iter().flatten();
    let spark: BTreeSet<_> = commits
        .map(|c| removed(c["actions"].as_array().unwrap()))
        .collect();
    let batches = batches(plan.bins, table.conf.get("batchSize").copied());
    let ours: BTreeSet<BTreeSet<_>> = batches
        .iter()
        .map(|batch| {
            let files = batch.iter().flat_map(|b| &b.files);
            files.map(|f| paths[f.unit].clone()).collect()
        })
        .filter(|files: &BTreeSet<_>| !files.is_empty())
        .collect();
    assert_eq!(ours, spark, "{at}");
}

#[test]
fn compaction_takes_small_files_and_files_with_many_deleted_rows() {
    let with = |unit, size, records, deleted| Candidate {
        records,
        deleted,
        ..file(unit, size)
    };
    let files = vec![
        with(0, GIB, Some(100), None),
        with(1, GIB, Some(100), Some(5)),
        with(2, GIB, Some(100), Some(6)),
        with(3, GIB, None, Some(1)),
        with(4, GIB, None, None),
        with(5, GIB - 1, None, None),
        with(6, GIB, Some(0), None),
    ];
    // Five of a hundred is Spark's `1.0 - 0.95`, a little more than 0.05.
    assert_eq!(units(&select(&compaction(), files)), [1, 2, 3, 5]);
}

#[test]
fn purge_takes_dropped_columns_first_then_deleted_rows() {
    let with = |unit, records, deleted| Candidate {
        records,
        deleted,
        ..file(unit, 1)
    };
    let mode = Mode::Purge {
        extra_columns: vec![3],
    };
    let files = vec![
        with(0, Some(10), Some(1)),
        with(1, Some(10), Some(0)),
        with(2, None, Some(0)),
        with(3, Some(10), Some(1)),
        with(4, None, None),
    ];
    assert_eq!(units(&select(&mode, files)), [3, 0, 2]);
}

#[test]
fn bins_fill_by_size_within_a_partition() {
    let mut files = vec![file(0, 60), file(1, 10), file(2, 50), file(3, 40)];
    files.push(Candidate {
        partition: 7,
        ..file(4, 10)
    });
    files.push(Candidate {
        partition: 7,
        ..file(5, 10)
    });
    let p = plan(&compaction(), files, 100);
    assert_eq!(bins(&p), [vec![1, 3, 2], vec![4, 5]]);
    assert_eq!(
        p.bins.iter().map(|b| b.partition).collect::<Vec<_>>(),
        [0, 7]
    );
}

#[test]
fn a_first_file_over_the_limit_leaves_an_empty_bin() {
    assert_eq!(pack(vec![file(0, 9), file(1, 9)], 5).len(), 3);
    let mode = Mode::Clustering {
        columns: vec!["x".to_owned()],
        full: false,
        min_cube_size: 5,
        target_cube_size: 5,
    };
    assert_eq!(bins(&plan(&mode, vec![file(0, 9)], GIB)), [vec![], vec![0]]);
}

#[test]
fn clustering_leaves_large_cubes_and_cubes_of_other_columns() {
    let files = vec![
        in_cube(0, 60, "a", "x"),
        in_cube(1, 60, "a", "x"),
        in_cube(2, 10, "b", "x"),
        in_cube(3, 10, "c", "y"),
        file(4, 5),
        Candidate {
            foreign_provider: true,
            ..file(5, 5)
        },
    ];
    let p = plan(&clustering(false, 100), files.clone(), GIB);
    assert_eq!(bins(&p), [vec![4, 2]]);
    let (input, output) = p.cubes.unwrap();
    assert_eq!((input.cubes, input.in_cubes.files), (2, 3));
    assert_eq!(input.others.files, 3);
    assert_eq!((output.cubes, output.in_cubes.files), (1, 1));

    let p = plan(&clustering(true, 100), files, GIB);
    assert_eq!(bins(&p), [vec![4, 2, 5, 3]]);
}

#[test]
fn a_cube_shrinks_with_its_deleted_rows() {
    let mut cube = in_cube(0, 100, "a", "x");
    let files = |cube: &Candidate| vec![cube.clone(), file(1, 1)];
    let p = plan(&clustering(false, 100), files(&cube), GIB);
    assert_eq!(bins(&p), [vec![1]]);
    cube.deleted = Some(1);
    let p = plan(&clustering(false, 100), files(&cube), GIB);
    assert_eq!(bins(&p), [vec![1, 0]]);
}

#[test]
fn one_small_cube_alone_is_not_rewritten() {
    let files = vec![in_cube(0, 1, "a", "x"), in_cube(1, 1, "a", "x")];
    assert!(plan(&clustering(false, 100), files, GIB).bins.is_empty());
    let files = vec![
        in_cube(0, 1, "a", "x"),
        in_cube(1, 1, "b", "x"),
        in_cube(2, 1, "b", "x"),
    ];
    let p = plan(&clustering(false, 100), files, GIB);
    assert_eq!(bins(&p), [vec![0, 1, 2]]);
}

#[test]
fn a_last_cube_of_one_file_comes_before_the_cube_it_closes() {
    let files = vec![
        file(0, 1),
        in_cube(1, 1, "a", "x"),
        in_cube(2, 1, "a", "x"),
        in_cube(3, 1, "b", "x"),
    ];
    assert_eq!(units(&last_cube_first(files.clone())), [0, 3, 1, 2]);
    assert_eq!(units(&last_cube_first(files[..3].to_vec())), [0, 1, 2]);
}

#[test]
fn batches_hold_the_smallest_bins_first() {
    let bin = |unit, size| Bin {
        partition: 0,
        files: vec![file(unit, size)],
    };
    let list = vec![bin(0, 50), bin(1, 10), bin(2, 30), bin(3, 200)];
    let shape = |b: Vec<Vec<Bin>>| -> Vec<Vec<usize>> {
        let units = |b: &Bin| b.files[0].unit;
        b.iter().map(|b| b.iter().map(units).collect()).collect()
    };
    assert_eq!(
        shape(batches(list.clone(), Some(40))),
        [vec![1, 2], vec![0], vec![3]]
    );
    assert_eq!(shape(batches(list, None)), [vec![0, 1, 2, 3]]);
    assert_eq!(batches(Vec::new(), None).len(), 1);
    assert!(batches(Vec::new(), Some(1)).is_empty());
}
