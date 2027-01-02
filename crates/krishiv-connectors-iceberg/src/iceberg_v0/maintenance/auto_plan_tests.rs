// SPDX-License-Identifier: Apache-2.0
//! Tests of the automatic run's choice of files.

use super::*;

const MIB: i64 = 1024 * 1024;
const GIB: i64 = 1024 * MIB;

fn opts() -> RewriteOptions {
    auto_options(128 * MIB, 2 * GIB, None).unwrap()
}

fn file(path: &str, part: &str, length: i64) -> CandidateFile {
    CandidateFile {
        path: path.into(),
        partition: vec![part.into()],
        default_spec: true,
        length,
        record_count: 1000,
        delete_files: 0,
        file_scoped_deleted_records: 0,
    }
}

fn sized(part: &str, mib: &[i64]) -> Vec<CandidateFile> {
    mib.iter()
        .enumerate()
        .map(|(i, m)| file(&format!("{part}{i}"), part, m * MIB))
        .collect()
}

fn touched(parts: &[&str]) -> Vec<Vec<String>> {
    parts.iter().map(|p| vec![(*p).to_owned()]).collect()
}

fn run(files: Vec<CandidateFile>, parts: &[&str], max: i64) -> AutoPlan {
    plan_auto(files, &touched(parts), &opts(), max)
}

/// The sizes in MiB of each group's files.
fn sizes(p: &AutoPlan) -> Vec<Vec<i64>> {
    p.groups
        .iter()
        .map(|g| g.files.iter().map(|f| f.length / MIB).collect())
        .collect()
}

#[test]
fn a_file_larger_than_all_smaller_ones_together_stays() {
    assert_eq!(
        sizes(&run(sized("a", &[60, 1, 1, 1, 1, 1]), &["a"], GIB)),
        [[1; 5]]
    );
    // 60 goes, then 20 goes: each outweighs what is left.
    assert_eq!(
        sizes(&run(sized("a", &[1, 20, 1, 60, 1, 1, 1]), &["a"], GIB)),
        [[1; 5]]
    );
    // 5 against 5 is not larger.
    assert_eq!(
        sizes(&run(sized("a", &[5, 1, 1, 1, 1, 1]), &["a"], GIB)),
        [[5, 1, 1, 1, 1, 1]]
    );
}

#[test]
fn too_few_files_are_no_group() {
    assert_eq!(
        run(sized("a", &[1, 1, 1, 1]), &["a"], GIB),
        AutoPlan::default()
    );
    assert_eq!(run(Vec::new(), &["a"], GIB), AutoPlan::default());
}

#[test]
fn files_at_or_above_the_target_are_neither_rewritten_nor_weighed() {
    // 512 MiB is the table's own full file, above this run's size range.
    assert_eq!(
        sizes(&run(
            sized("a", &[512, 128, 100, 40, 10, 10, 10, 10]),
            &["a"],
            GIB
        )),
        [[40, 10, 10, 10, 10]]
    );
}

#[test]
fn only_touched_partitions_of_the_current_spec_in_the_order_given() {
    let mut files = sized("a", &[1; 5]);
    files.extend(sized("b", &[2; 5]));
    files.extend(sized("c", &[3; 5]));
    files.extend(sized("c", &[4; 5]).into_iter().map(|f| CandidateFile {
        default_spec: false,
        ..f
    }));
    let p = run(files, &["c", "a", "c"], GIB);
    assert_eq!(sizes(&p), [[3; 5], [1; 5]]);
    assert_eq!(p.groups[1].global_index, 2);
    assert!(p.rest.is_empty());
}

#[test]
fn the_byte_limit_leaves_later_partitions_for_the_next_run() {
    let mut files = sized("a", &[10; 5]);
    files.extend(sized("b", &[20; 5]));
    // Would still fit, but the older `b` goes first next time.
    files.extend(sized("c", &[1; 5]));
    let p = run(files, &["a", "b", "c"], 100 * MIB);
    assert_eq!(sizes(&p), [[10; 5]]);
    assert_eq!(p.rest, touched(&["b", "c"]));
}

#[test]
fn a_partition_above_the_limit_is_taken_in_parts() {
    let options = auto_options(128 * MIB, 100 * MIB, None).unwrap();
    let p = plan_auto(sized("a", &[10; 25]), &touched(&["a"]), &options, 100 * MIB);
    assert_eq!(sizes(&p), [[10; 10]]);
    assert_eq!(p.rest, touched(&["a"]));
}

#[test]
fn a_file_with_many_deletes_is_taken_whatever_its_size() {
    let mut files = sized("a", &[120, 60]);
    for f in &mut files {
        f.delete_files = 1;
    }
    files[0].file_scoped_deleted_records = 300;
    files[1].file_scoped_deleted_records = 299;
    assert_eq!(sizes(&run(files.clone(), &["a"], GIB)), [[120]]);
    // One that never fits does not hold the partition back.
    assert_eq!(run(files, &["a"], 100 * MIB), AutoPlan::default());
}

#[test]
fn the_target_is_never_above_the_tables_own() {
    let own = (32 * MIB).to_string();
    assert_eq!(
        auto_options(128 * MIB, GIB, Some(&own))
            .unwrap()
            .target_file_size,
        32 * MIB
    );
    assert_eq!(opts().target_file_size, 128 * MIB);
    assert!(auto_options(0, GIB, None).is_err());
}

/// 500 appends of one 1 MiB file, a run after every 50: the cost and the file count the design
/// promises.
#[test]
fn many_small_appends_are_rewritten_a_bounded_number_of_times() {
    let options = opts();
    let mut table: Vec<CandidateFile> = Vec::new();
    let (mut added, mut rewritten, mut most_small) = (0, 0, 0);
    for i in 0..500 {
        table.push(file(&format!("new{i}"), "a", MIB));
        added += 1;
        let small = |t: &[CandidateFile]| {
            t.iter()
                .filter(|f| f.length < options.min_file_size)
                .count()
        };
        most_small = most_small.max(small(&table));
        if added < 50 {
            continue;
        }
        added = 0;
        for g in plan_auto(table.clone(), &touched(&["a"]), &options, 2 * GIB).groups {
            let input = g.input_bytes();
            rewritten += input;
            table.retain(|f| !g.files.contains(f));
            let n = i64::try_from(g.expected_output_files).unwrap();
            for k in 0..n {
                table.push(file(&format!("run{i}-{k}"), "a", input / n));
            }
        }
    }
    assert!(rewritten <= 7 * 500 * MIB, "{} MiB", rewritten / MIB);
    assert!(rewritten >= 500 * MIB, "{} MiB", rewritten / MIB);
    assert!(most_small <= 60, "{most_small}");
}
