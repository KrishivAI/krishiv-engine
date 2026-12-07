// SPDX-License-Identifier: Apache-2.0
//! The count limits are checked before the plan's tables are built (CR-4).

fn peak_rss_kib() -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|l| l.trim().trim_end_matches(" kB").parse().ok())
}

#[test]
fn the_node_limit_applies_before_the_nodes_are_built() {
    // Header fields, then 4M empty `nodes` entries (field 3).
    let mut bytes = vec![0x08, 0x05, 0x10, 0x02];
    for _ in 0..(4 << 20) {
        bytes.extend([0x1a, 0x00]);
    }
    let before = peak_rss_kib();
    let got = krishiv_plan_codec::decode(&bytes);
    assert!(
        matches!(got, Err(krishiv_plan_codec::CodecError::Limit(_))),
        "{:?}",
        got.map(|_| ())
    );
    if let (Some(before), Some(after)) = (before, peak_rss_kib()) {
        assert!(
            after.saturating_sub(before) < 200_000,
            "grew {} KiB",
            after - before
        );
    }
}

fn assert_limit_cheaply(bytes: &[u8]) {
    let before = peak_rss_kib();
    let got = krishiv_plan_codec::decode(bytes);
    assert!(
        matches!(got, Err(krishiv_plan_codec::CodecError::Limit(_))),
        "{:?}",
        got.map(|_| ())
    );
    if let (Some(before), Some(after)) = (before, peak_rss_kib()) {
        assert!(
            after.saturating_sub(before) < 200_000,
            "grew {} KiB",
            after - before
        );
    }
}

#[test]
fn an_unknown_group_is_refused_not_skipped_past() {
    // Field 99 as an empty group, then 4M empty nodes.
    let mut bytes = vec![0x08, 0x05, 0x10, 0x02, 0x9b, 0x06, 0x9c, 0x06];
    for _ in 0..(4 << 20) {
        bytes.extend([0x1a, 0x00]);
    }
    let got = krishiv_plan_codec::decode(&bytes);
    assert!(
        matches!(got, Err(krishiv_plan_codec::CodecError::Corrupt(_))),
        "{:?}",
        got.map(|_| ())
    );
}

#[test]
fn the_shared_plans_explain_count_applies_before_it_is_built() {
    // One `SharedPlan` (field 13) holding 4M empty `explain` entries (its field 3).
    let mut inner = Vec::new();
    for _ in 0..(4 << 20) {
        inner.extend([0x1a, 0x00]);
    }
    let mut bytes = vec![0x08, 0x05, 0x10, 0x02, 0x6a];
    let mut n = inner.len();
    while n >= 0x80 {
        bytes.push(u8::try_from(n & 0x7f).expect("masked") | 0x80);
        n >>= 7;
    }
    bytes.push(u8::try_from(n).expect("below 0x80"));
    bytes.extend(inner);
    assert_limit_cheaply(&bytes);
}

fn limited(max_nodes: usize) -> krishiv_plan_codec::Limits {
    krishiv_plan_codec::Limits {
        max_nodes,
        ..krishiv_plan_codec::Limits::default()
    }
}

#[test]
fn the_node_count_is_refused_before_the_rest_is_parsed() {
    // Three empty nodes with `max_nodes = 2`, then a truncated varint: only a count taken before
    // the parse returns the count error rather than a corrupt-message one.
    let bytes = [
        0x08, 0x05, 0x10, 0x02, 0x1a, 0x00, 0x1a, 0x00, 0x1a, 0x00, 0x80,
    ];
    let got = krishiv_plan_codec::decode_with(
        &bytes,
        &limited(2),
        &krishiv_plan_codec::ReaderFeatures::default(),
    );
    match got {
        Err(krishiv_plan_codec::CodecError::Limit(m)) => assert_eq!(m, "3 nodes (at most 2)"),
        other => panic!("{:?}", other.map(|_| ())),
    }
}

#[test]
fn the_shared_explain_count_is_refused_before_the_rest_is_parsed() {
    // A `SharedPlan` (field 13) with three empty `explain` entries and `max_nodes = 2`, then a
    // truncated varint after it.
    let bytes = [
        0x08, 0x05, 0x10, 0x02, 0x6a, 0x06, 0x1a, 0x00, 0x1a, 0x00, 0x1a, 0x00, 0x80,
    ];
    let got = krishiv_plan_codec::decode_with(
        &bytes,
        &limited(2),
        &krishiv_plan_codec::ReaderFeatures::default(),
    );
    match got {
        Err(krishiv_plan_codec::CodecError::Limit(m)) => {
            assert_eq!(m, "3 explain nodes (at most 2)");
        }
        other => panic!("{:?}", other.map(|_| ())),
    }
}
