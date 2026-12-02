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
