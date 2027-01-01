// SPDX-License-Identifier: Apache-2.0
//! Tests of the inbox's file names.

use krishiv_common::error::ErrorClass;

use super::*;

#[test]
fn paths_are_the_documented_ones() {
    let paths = InboxPaths::new(SourceId(3));
    assert_eq!(paths.lanes(), "sources/3/inbox");
    assert_eq!(
        paths.segment(2, 17),
        "sources/3/inbox/2/00000000000000000017.seg"
    );
}

#[test]
fn segment_names_sort_as_their_numbers_and_read_back() {
    for seq in [0, 9, 10, u64::MAX] {
        assert_eq!(parse_segment_name(&segment_name(seq)), Some(seq));
    }
    assert!(segment_name(9) < segment_name(10));
    assert!(segment_name(10) < segment_name(u64::MAX));
    for other in [
        "1.seg",
        "00000000000000000001.tmp",
        "+0000000000000000001.seg",
        "99999999999999999999.seg",
        "",
    ] {
        assert_eq!(parse_segment_name(other), None, "{other}");
    }
}

#[test]
fn only_plain_numbers_are_lanes() {
    assert_eq!(parse_lane_name("0"), Some(0));
    assert_eq!(parse_lane_name("12"), Some(12));
    for other in ["", "01", "+1", "-1", "a", "4294967296"] {
        assert_eq!(parse_lane_name(other), None, "{other}");
    }
}

#[test]
fn a_lost_segment_has_its_own_error_class() {
    let e = InboxPaths::new(SourceId(3)).data_loss(0, 1, "is missing");
    assert_eq!(e.error_class(), ErrorClass::KrishivStreamInboxDataLoss);
    assert!(
        e.to_string()
            .contains("sources/3/inbox/0/00000000000000000001.seg is missing")
    );
}
