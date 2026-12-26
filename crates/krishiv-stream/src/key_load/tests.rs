// SPDX-License-Identifier: Apache-2.0
//! Building and folding key loads.

use super::*;

fn hot(key: &'static str, count: u64, error: u64) -> HotKey {
    HotKey {
        key: Bytes::from_static(key.as_bytes()),
        count,
        error,
    }
}

fn wide(key: &'static str, rows: u64, bytes: u64) -> WideKey {
    WideKey {
        prefix: Bytes::from_static(key.as_bytes()),
        rows,
        bytes,
    }
}

fn load(operator: StatefulOpId, rows: u64, hot: Vec<HotKey>, wide: Vec<WideKey>) -> KeyLoad {
    KeyLoad {
        operator,
        rows,
        hot,
        wide,
    }
}

#[test]
fn a_report_becomes_a_sorted_load() {
    let report = BarrierReport {
        rows: 9,
        hot: vec![hot("b", 2, 0), hot("c", 5, 1), hot("a", 2, 0)],
        wide: vec![wide("x", 9, 10), wide("y", 1, 20)],
        moved_inline: 3,
    };
    assert_eq!(
        KeyLoad::new(7, report),
        load(
            7,
            9,
            vec![hot("c", 5, 1), hot("a", 2, 0), hot("b", 2, 0)],
            vec![wide("y", 1, 20), wide("x", 9, 10)],
        )
    );
}

#[test]
fn tasks_fold_per_operator_in_any_order() {
    let a = load(2, 10, vec![hot("k", 6, 1)], vec![wide("k", 5, 50)]);
    let b = load(1, 3, vec![hot("k", 3, 0)], vec![]);
    let c = load(
        2,
        u64::MAX,
        vec![hot("j", 8, 0), hot("k", 4, 2)],
        vec![wide("k", 1, 5), wide("j", 1, 90)],
    );
    let expected = vec![
        b.clone(),
        load(
            2,
            u64::MAX,
            vec![hot("k", 10, 3), hot("j", 8, 0)],
            vec![wide("j", 1, 90), wide("k", 6, 55)],
        ),
    ];
    assert_eq!(fold([&a, &b, &c]), expected);
    assert_eq!(fold([&c, &b, &a]), expected);
    assert_eq!(fold([]), []);
}

#[test]
fn a_fold_keeps_the_top_keys() {
    let key = |i: usize| Bytes::from(format!("{i:03}"));
    let loads: Vec<KeyLoad> = (0..TOP_K + 5)
        .map(|i| {
            let n = i as u64;
            KeyLoad {
                operator: 1,
                rows: n,
                hot: vec![HotKey {
                    key: key(i),
                    count: n,
                    error: 0,
                }],
                wide: vec![WideKey {
                    prefix: key(i),
                    rows: 1,
                    bytes: n,
                }],
            }
        })
        .collect();
    let folded = fold(&loads);
    assert_eq!(folded.len(), 1);
    assert_eq!((folded[0].hot.len(), folded[0].wide.len()), (TOP_K, TOP_K));
    assert_eq!(folded[0].hot[0].key, key(TOP_K + 4));
    assert_eq!(folded[0].wide[TOP_K - 1].prefix, key(5));
}
