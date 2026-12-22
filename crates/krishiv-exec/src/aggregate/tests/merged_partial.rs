// SPDX-License-Identifier: Apache-2.0
//! A merged partial (design F-C2b): a hash aggregate whose output is partial
//! states with one row per key over its whole input. Nothing above it merges
//! again (the rollup chain finalises each row as it is), so a key the disk
//! phase or a second driver left twice would be a duplicate result row.

use super::*;

/// The first cell (the key) of each row is unique.
fn assert_one_row_per_key(out: &[String], what: &str) {
    let keys: std::collections::BTreeSet<&str> = out
        .iter()
        .map(|r| r.split('|').next().unwrap_or(""))
        .collect();
    assert_eq!(
        keys.len(),
        out.len(),
        "{what}: a key emitted more than once"
    );
}

/// The partial states of `grouped_input(60_000, 30_000)` from one driver with
/// no memory limit: the expected rows.
async fn unlimited(s: &SchemaRef, b: &[Vec<ArrayRef>], sp: &AggregateSpec) -> Vec<String> {
    let o = Opts {
        slots: 1,
        ..Opts::default()
    };
    rows(
        &exec(node(scan(s, b.to_vec()), sp.clone()), o)
            .await
            .unwrap()
            .0,
    )
}

/// The single-phase form (input already clustered on the keys): a hash
/// aggregate with partial output under a limit that forces the disk phase,
/// on one and on three drivers. (30,000 keys: the direct-key tables, for tiny
/// key domains, do not apply.)
#[tokio::test]
async fn a_merged_partial_spills_and_keeps_one_row_per_key() {
    let (s, b) = grouped_input(60_000, 30_000);
    let mut sp = spec(&s, vec![0], grouped_aggs(&s));
    sp.output = AggregateOutput::Partial;
    let want = unlimited(&s, &b, &sp).await;
    assert_eq!(want.len(), 30_000);
    assert_one_row_per_key(&want, "unlimited");
    for slots in [1, 3] {
        let (_m, scope) = spill_dir();
        let mut spilled = sp.clone();
        spilled.spill = Some(scope);
        let o = Opts {
            slots,
            limit: 1 << 20,
            ..Opts::default()
        };
        let (out, metrics) = exec_each(|| node(scan(&s, b.clone()), spilled.clone()), o).await;
        for m in &metrics {
            assert!(
                extra(m, "HashAggregate", "spill_runs") > 0,
                "slots {slots}: no disk phase"
            );
        }
        assert_eq!(out, want, "slots {slots}");
    }
}

/// The two-phase form (partial phase, then a merge phase with partial
/// output): the partial phase emits a key once per driver and flush, the
/// merge phase spills and still leaves one row per key with the states the
/// single aggregate gives.
#[tokio::test]
async fn a_merge_phase_with_partial_output_spills_and_keeps_one_row_per_key() {
    let (s, b) = grouped_input(60_000, 30_000);
    let mut first = spec(&s, vec![0], grouped_aggs(&s));
    first.output = AggregateOutput::Partial;
    let want = unlimited(&s, &b, &first).await;
    for slots in [1, 3] {
        let (_m, scope) = spill_dir();
        let mut merge = second_phase(&first, Some(scope));
        merge.output = AggregateOutput::Partial;
        let make = || {
            let p = PartialAggregate::new(first.clone(), BypassPolicy::default(), Some(7)).unwrap();
            node(PartialNode::new(scan(&s, b.clone()), p), merge.clone())
        };
        let o = Opts {
            slots,
            limit: 1 << 20,
            ..Opts::default()
        };
        let (out, metrics) = exec_each(make, o).await;
        for m in &metrics {
            assert!(
                extra(m, "HashAggregate", "spill_runs") > 0,
                "slots {slots}: no disk phase"
            );
        }
        assert_one_row_per_key(&out, "merge phase");
        assert_eq!(out, want, "slots {slots}");
    }
}
