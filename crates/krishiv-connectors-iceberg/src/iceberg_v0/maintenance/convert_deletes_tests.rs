// SPDX-License-Identifier: Apache-2.0
//! Grouping of `convert_equality_deletes`. Whole calls: `krishiv-catalogs`' `convert_equality_deletes_tests.rs`.

use std::collections::{BTreeMap, BTreeSet};

use super::{Group, groups, superseded};

fn applies(of: &[(usize, &[usize])]) -> BTreeMap<usize, BTreeSet<usize>> {
    of.iter()
        .map(|(d, t)| (*d, t.iter().copied().collect()))
        .collect()
}

fn group(equality: &[usize], tasks: &[usize], records: u64) -> Group {
    Group {
        equality: equality.to_vec(),
        tasks: tasks.iter().copied().collect(),
        records,
    }
}

#[test]
fn files_that_share_a_data_file_are_one_group_whatever_its_size() {
    // 0 and 2 meet only through 4; 1 is apart; 5 applies to nothing.
    let applies = applies(&[(0, &[10]), (1, &[11]), (2, &[12]), (4, &[10, 12])]);
    let equality = [(0, 50), (1, 50), (2, 50), (4, 50), (5, 50)];
    assert_eq!(
        groups(&equality, &applies, 100),
        [group(&[0, 2, 4], &[10, 12], 150), group(&[1], &[11], 50)]
    );
}

#[test]
fn small_groups_are_packed_up_to_the_limit() {
    let applies = applies(&[(0, &[0]), (1, &[1]), (2, &[2])]);
    let equality = [(0, 40), (1, 60), (2, 1)];
    assert_eq!(
        groups(&equality, &applies, 100),
        [group(&[0, 1], &[0, 1], 100), group(&[2], &[2], 1)]
    );
}

#[test]
fn a_position_delete_file_stays_until_every_data_file_it_applies_to_has_a_vector() {
    let applies = applies(&[(7, &[0, 1]), (8, &[1])]);
    let covered = BTreeSet::from([1]);
    assert_eq!(superseded(&[7, 8], &applies, &covered), [8]);
    let covered = BTreeSet::from([0, 1]);
    assert_eq!(superseded(&[7, 8], &applies, &covered), [7, 8]);
}
