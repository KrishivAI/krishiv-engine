// SPDX-License-Identifier: Apache-2.0
//! Tests of [`super`].

use super::*;

fn opts(pairs: &[(&str, &str)]) -> RewriteOptions {
    let m = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    RewriteOptions::parse_deletes(&m, None).unwrap()
}

/// Rewrites everything, one file per group.
fn each_alone() -> RewriteOptions {
    opts(&[("rewrite-all", "true"), ("max-file-group-input-files", "1")])
}

fn file(partition: &str, length: i64, applies: &[usize]) -> LiveDelete {
    LiveDelete {
        partition: vec![partition.to_owned()],
        length,
        dv: false,
        selected: true,
        applies: applies.to_vec(),
    }
}

fn dv(partition: &str, length: i64, data: usize) -> LiveDelete {
    LiveDelete {
        dv: true,
        ..file(partition, length, &[data])
    }
}

fn unselected(d: LiveDelete) -> LiveDelete {
    LiveDelete {
        selected: false,
        ..d
    }
}

fn out(data_file: usize, sources: &[usize]) -> DvOutput {
    DvOutput {
        data_file,
        sources: sources.to_vec(),
    }
}

/// `(removed, dvs)` of each group.
fn shape(groups: &[DeletesGroup]) -> Vec<(Vec<usize>, Vec<DvOutput>)> {
    groups
        .iter()
        .map(|g| (g.removed.clone(), g.dvs.clone()))
        .collect()
}

#[test]
fn format_2_packs_per_partition_and_keeps_javas_group_rules() {
    let all = [
        file("0", 10, &[0]),
        file("1", 10, &[1]),
        file("0", 10, &[0]),
    ];
    let groups = plan_deletes(&all, &opts(&[("rewrite-all", "true")]), false);
    assert_eq!(shape(&groups), [(vec![0, 2], vec![]), (vec![1], vec![])]);
    // Two small files are below `min-input-files`.
    assert!(plan_deletes(&all, &opts(&[]), false).is_empty());
    let groups = plan_deletes(&all, &opts(&[("min-input-files", "2")]), false);
    assert_eq!(shape(&groups), [(vec![0, 2], vec![])]);
}

#[test]
fn files_outside_the_filter_are_not_planned() {
    let all = [file("0", 10, &[0]), unselected(file("1", 10, &[1]))];
    let groups = plan_deletes(&all, &opts(&[("rewrite-all", "true")]), false);
    assert_eq!(shape(&groups), [(vec![0], vec![])]);
}

#[test]
fn format_3_with_only_dvs_in_scope_plans_nothing() {
    let all = [dv("0", 40, 0), unselected(file("1", 10, &[1]))];
    let options = opts(&[("rewrite-all", "true")]);
    assert!(plan_deletes(&all, &options, true).is_empty());
}

#[test]
fn a_dv_takes_every_position_delete_file_of_its_data_file() {
    // File 1 is outside the size options' choice (here: the filter), but applies to data file 0.
    let all = [file("0", 10, &[0]), unselected(file("0", 10, &[0]))];
    let groups = plan_deletes(&all, &each_alone(), true);
    assert_eq!(shape(&groups), [(vec![0, 1], vec![out(0, &[0, 1])])]);
}

#[test]
fn an_absorbed_file_that_covers_another_data_file_stays_live() {
    let all = [file("0", 10, &[0]), unselected(file("0", 10, &[0, 1]))];
    let groups = plan_deletes(&all, &each_alone(), true);
    assert_eq!(shape(&groups), [(vec![0], vec![out(0, &[0, 1])])]);
    // Unless that data file has a live DV, which already replaces the file there.
    let all = [
        file("0", 10, &[0]),
        unselected(file("0", 10, &[0, 1])),
        unselected(dv("0", 40, 1)),
    ];
    let groups = plan_deletes(&all, &each_alone(), true);
    assert_eq!(shape(&groups), [(vec![0, 1], vec![out(0, &[0, 1])])]);
}

#[test]
fn a_live_dv_is_rewritten_from_itself_or_left_alone() {
    let options = opts(&[("rewrite-all", "true")]);
    let all = [file("0", 10, &[0]), dv("0", 40, 0)];
    let groups = plan_deletes(&all, &options, true);
    assert_eq!(shape(&groups), [(vec![0, 1], vec![out(0, &[1])])]);
    // The DV is not in the group: the stale file goes, no DV is written.
    let all = [file("0", 10, &[0]), unselected(dv("0", 40, 0))];
    let groups = plan_deletes(&all, &options, true);
    assert_eq!(shape(&groups), [(vec![0], vec![])]);
}

#[test]
fn a_file_whose_data_files_are_gone_is_only_removed() {
    let groups = plan_deletes(&[file("0", 10, &[])], &each_alone(), true);
    assert_eq!(shape(&groups), [(vec![0], vec![])]);
}

#[test]
fn groups_sharing_a_data_file_are_joined_transitively() {
    // 0 and 3 share nothing directly; 2 ties them. 1 stands alone between them.
    let all = [
        file("0", 10, &[0]),
        file("0", 10, &[5]),
        file("0", 10, &[0, 1]),
        file("0", 10, &[1]),
    ];
    let groups = plan_deletes(&all, &each_alone(), true);
    assert_eq!(
        shape(&groups),
        [
            (vec![0, 2, 3], vec![out(0, &[0, 2]), out(1, &[2, 3])]),
            (vec![1], vec![out(5, &[1])]),
        ]
    );
}

#[test]
fn groups_sharing_only_a_data_file_with_a_live_dv_stay_apart() {
    let all = [file("0", 10, &[0]), file("0", 10, &[0]), dv("0", 40, 0)];
    let groups = plan_deletes(&all, &each_alone(), true);
    assert_eq!(
        shape(&groups),
        [
            (vec![0], vec![]),
            (vec![1], vec![]),
            (vec![2], vec![out(0, &[2])]),
        ]
    );
}

/// The two rules over every small case: 3 data files, 4 deletes, any selection.
#[test]
fn every_plan_writes_one_dv_per_data_file_and_loses_no_position() {
    let options = each_alone();
    for applies in 0..8_usize.pow(3) {
        for flags in 0..32_usize {
            let set = |n: usize| -> Vec<usize> {
                (0..3)
                    .filter(|d| (applies >> (3 * n + d)) & 1 == 1)
                    .collect()
            };
            let mut all: Vec<LiveDelete> = (0..3).map(|n| file("0", 10, &set(n))).collect();
            if flags & 16 != 0 {
                all.push(dv("0", 40, 0));
            }
            for (i, d) in all.iter_mut().enumerate() {
                d.selected = (flags >> i) & 1 == 1;
            }
            let groups = plan_deletes(&all, &options, true);
            let mut written = BTreeSet::new();
            let mut removed = BTreeSet::new();
            // After each commit, every data file keeps the positions it had.
            for g in &groups {
                for f in &g.removed {
                    assert!(removed.insert(*f), "{all:?}: {f} removed twice");
                }
                for o in &g.dvs {
                    assert!(written.insert(o.data_file), "{all:?}: two DVs");
                }
                for data in 0..3 {
                    let live_dv = all.iter().position(|d| d.dv && d.applies.contains(&data));
                    let before: Vec<usize> = live_dv.map_or_else(
                        || {
                            (0..all.len())
                                .filter(|&f| all[f].applies.contains(&data))
                                .collect()
                        },
                        |f| vec![f],
                    );
                    if let Some(o) = groups
                        .iter()
                        .flat_map(|g| &g.dvs)
                        .find(|o| o.data_file == data && written.contains(&data))
                    {
                        assert_eq!(o.sources, before, "{all:?}: data file {data}");
                    } else {
                        assert!(
                            before.iter().all(|f| !removed.contains(f)),
                            "{all:?}: data file {data} lost a delete"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn partial_progress_splits_joined_groups_into_at_most_max_commits() {
    let all: Vec<LiveDelete> = (0..5).map(|n| file("0", 10, &[n])).collect();
    let count = |pairs: &[(&str, &str)]| -> Vec<usize> {
        let mut p = vec![("rewrite-all", "true"), ("max-file-group-input-files", "1")];
        p.extend_from_slice(pairs);
        let options = opts(&p);
        batches(plan_deletes(&all, &options, true), &options)
            .iter()
            .map(Vec::len)
            .collect()
    };
    assert_eq!(count(&[]), [5]);
    let on = ("partial-progress.enabled", "true");
    assert_eq!(count(&[on, ("partial-progress.max-commits", "2")]), [3, 2]);
    assert_eq!(count(&[on]), [1, 1, 1, 1, 1]);
    assert!(batches(Vec::<DeletesGroup>::new(), &opts(&[])).is_empty());
}
