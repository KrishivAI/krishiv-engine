// SPDX-License-Identifier: Apache-2.0
//! Which files one compaction step takes.

use super::{GROWTH, LOWEST, MAX_INPUT, MAX_MERGED, SETTLED, step, tier};
use crate::optimize::plan::Candidate;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;

fn file(unit: usize, size: u64) -> Candidate {
    Candidate {
        unit,
        partition: 0,
        size,
        records: Some(1_000),
        deleted: None,
        cube: None,
        foreign_provider: false,
    }
}

fn files(sizes: &[(usize, u64)]) -> Vec<Candidate> {
    let sizes = sizes
        .iter()
        .flat_map(|(n, size)| std::iter::repeat_n(*size, *n));
    sizes.enumerate().map(|(i, s)| file(i, s)).collect()
}

fn units(step: Option<Vec<Candidate>>) -> Option<Vec<usize>> {
    step.map(|files| files.iter().map(|f| f.unit).collect())
}

#[test]
fn tiers_grow_up_to_the_settled_size() {
    assert_eq!(tier(0), 0);
    assert_eq!(tier(LOWEST - 1), 0);
    assert_eq!(tier(LOWEST), 1);
    assert_eq!(tier(LOWEST * GROWTH), 2);
    assert_eq!(tier(SETTLED - 1), 3);
}

#[test]
fn nothing_is_due_below_the_number_of_files() {
    assert_eq!(step(files(&[(31, KIB)]), 32), None);
    assert_eq!(step(Vec::new(), 32), None);
    // Settled files do not count.
    assert_eq!(step(files(&[(31, KIB), (100, SETTLED)]), 32), None);
}

#[test]
fn one_step_merges_the_fullest_tier_only() {
    let due = step(files(&[(20, KIB), (12, 2 * MIB), (50, SETTLED)]), 32);
    assert_eq!(units(due), Some((0..20).collect()));
    let due = step(files(&[(8, KIB), (24, 2 * MIB)]), 32);
    assert_eq!(units(due), Some((8..32).collect()));
    // Of equal tiers, the cheapest.
    let due = step(files(&[(16, 2 * MIB), (16, KIB)]), 32);
    assert_eq!(units(due), Some((16..32).collect()));
}

#[test]
fn one_step_reads_a_bounded_number_of_bytes() {
    let due = step(files(&[(40, 60 * MIB)]), 32).unwrap();
    assert_eq!(due.len() as u64, MAX_INPUT / (60 * MIB));
}

#[test]
fn files_that_share_no_tier_are_left() {
    assert_eq!(step(files(&[(1, KIB), (1, 2 * MIB)]), 2), None);
}

#[test]
fn a_file_is_as_large_as_its_live_rows() {
    let mut all = files(&[(32, SETTLED)]);
    for f in &mut all {
        f.deleted = Some(999);
    }
    // 64 KiB of live rows each: all in the lowest tier, read up to the limit by their size on disk.
    let due = step(all, 32).unwrap();
    assert_eq!(due.len() as u64, MAX_INPUT / SETTLED);
}

#[test]
fn a_settled_file_of_mostly_deleted_rows_is_rewritten() {
    let mut all = files(&[(3, 1_000 * MIB)]);
    all[1].deleted = Some(600);
    all[2].deleted = Some(500);
    assert_eq!(units(step(all.clone(), 32)), Some(vec![1]));
    all[1].deleted = Some(500);
    assert_eq!(step(all, 32), None);
}

/// A file of few live rows can be large on disk: it stops neither the files after it nor itself from being rewritten.
#[test]
fn files_large_on_disk_do_not_stop_the_merges() {
    // One live row in ten thousand, so these are the smallest files of the lowest tier.
    let mut all = files(&[(3, 250 * MIB), (29, 100 * KIB)]);
    for f in &mut all[..3] {
        f.records = Some(10_000);
        f.deleted = Some(9_999);
        f.size -= 160 * MIB * u64::from(f.unit == 2);
    }
    // 90 MiB and 250 MiB fit, the next 250 MiB do not, and the small files still do.
    let due = units(step(all.clone(), 32)).unwrap();
    assert_eq!(due.len(), 31);
    assert!(due.contains(&2) && due.contains(&31));

    // Larger than any merge may read: not one of the small files, and rewritten on its own.
    all[0].size = MAX_INPUT + 1;
    assert_eq!(units(step(all.clone(), 32)), Some(vec![0]));
    all[0].size = MAX_MERGED + 1;
    assert_eq!(units(step(all.clone(), 32)), Some(vec![0]));
    all[0].size = MAX_MERGED;
    assert_eq!(units(step(all, 32)).unwrap().len(), 31);
}

/// The rows of refreshes of one file each are rewritten a few times, whatever their number.
#[test]
fn many_refreshes_rewrite_each_row_a_few_times() {
    let mut live: Vec<Candidate> = Vec::new();
    let (mut written, mut rewritten) = (0u64, 0u64);
    for unit in 0..20_000 {
        live.push(file(unit, 16 * KIB));
        written += 16 * KIB;
        if let Some(merge) = step(live.clone(), 32) {
            let size: u64 = merge.iter().map(|f| f.size).sum();
            rewritten += size;
            live.retain(|f| !merge.iter().any(|m| m.unit == f.unit));
            live.push(file(1_000_000 + unit, size));
        }
        let small = live.iter().filter(|f| f.size < SETTLED).count();
        assert!(small < 33, "{small} files after refresh {unit}");
    }
    assert!(
        rewritten < 8 * written,
        "{rewritten} bytes rewritten of {written}"
    );
}
