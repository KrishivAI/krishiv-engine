// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn a_refusal_is_a_rollback() {
    // Unique and foreign key violation (deferred), serialization failure, deadlock, cancel.
    for state in ["23505", "23503", "40001", "40P01", "57014"] {
        assert_eq!(judge(Some(state)), CommitResult::RolledBack, "{state}");
    }
}

#[test]
fn a_lost_server_leaves_the_result_unknown() {
    assert_eq!(judge(None), CommitResult::Unknown);
    for state in ["08006", "40003", "57P01", "57P02", "58030", "XX000"] {
        assert_eq!(judge(Some(state)), CommitResult::Unknown, "{state}");
    }
}
