// SPDX-License-Identifier: Apache-2.0
//! Tests for the state size and its warning.

use krishiv_state::StateNamespace;
use krishiv_types::stream::{EpochId, QueryId};

use super::*;

fn snapshot(operator: u32, bytes: Option<u64>) -> StateSnapshot {
    let namespace = StateNamespace {
        query: QueryId(7),
        operator: StateOperatorId(operator),
    };
    let snapshot = StateSnapshot::new(namespace, 0..16, EpochId(1), "test", 1, b"h");
    match bytes {
        Some(bytes) => snapshot.with_stored_bytes(bytes),
        None => snapshot,
    }
}

/// The report after a checkpoint whose one snapshot takes `bytes`.
fn at(sizes: &mut StateSizes, bytes: u64) -> (u64, bool) {
    sizes.note(&[snapshot(1, Some(bytes))]);
    let size = sizes.take().unwrap_or_else(|| panic!("no size"));
    (size.bytes, size.warning.is_some())
}

#[test]
fn sums_the_known_sizes_and_reports_each_once() {
    let mut sizes = StateSizes::default();
    sizes.note(&[]);
    assert_eq!(sizes.take(), None, "a stateless query has no size");
    sizes.note(&[snapshot(1, None)]);
    assert_eq!(sizes.take(), None, "the backend does not know it");
    sizes.note(&[
        snapshot(1, Some(10)),
        snapshot(2, Some(5)),
        snapshot(1, Some(20)),
        snapshot(3, None),
    ]);
    let size = StateSize {
        bytes: 35,
        warning: None,
    };
    assert_eq!(sizes.take(), Some(size));
    assert_eq!(sizes.take(), None);
}

#[test]
fn a_known_empty_state_is_zero_bytes() {
    let mut sizes = StateSizes::default();
    assert_eq!(at(&mut sizes, 0), (0, false));
}

#[test]
fn warns_once_per_crossing() {
    let mut sizes = StateSizes::default();
    sizes.set_limit(Some(100));
    assert_eq!(at(&mut sizes, 99), (99, false));
    assert_eq!(at(&mut sizes, 100), (100, true), "at the limit");
    assert_eq!(at(&mut sizes, 300), (300, false), "still above");
    assert_eq!(at(&mut sizes, 50), (50, false));
    assert_eq!(at(&mut sizes, 120), (120, false), "not below half");
    assert_eq!(at(&mut sizes, 49), (49, false));
    assert_eq!(at(&mut sizes, 120), (120, true), "a new crossing");
}

/// Half of an odd limit is not a whole number of bytes: everything below it counts.
#[test]
fn an_odd_limit_warns_again_from_just_below_half() {
    for (limit, below) in [(101, 50), (1, 0)] {
        let mut sizes = StateSizes::default();
        sizes.set_limit(Some(limit));
        assert!(at(&mut sizes, limit).1, "{limit}");
        assert!(!at(&mut sizes, below).1, "{limit}");
        assert!(at(&mut sizes, limit).1, "{limit}: a new crossing");
    }
    let mut sizes = StateSizes::default();
    sizes.set_limit(Some(101));
    assert!(at(&mut sizes, 101).1);
    assert!(!at(&mut sizes, 51).1);
    assert!(!at(&mut sizes, 101).1, "51 is not below half");
}

#[test]
fn the_warning_names_the_setting_and_the_largest_operator() {
    let mut sizes = StateSizes::default();
    sizes.set_limit(Some(100));
    sizes.note(&[snapshot(1, Some(40)), snapshot(4, Some(70))]);
    // A later checkpoint does not drop a warning that no one took.
    sizes.note(&[snapshot(1, Some(40)), snapshot(4, Some(71))]);
    let size = sizes.take().unwrap_or_else(|| panic!("no size"));
    assert_eq!(size.bytes, 111);
    assert_eq!(
        size.warning.as_deref(),
        Some(
            "The state of this streaming query takes about 110 bytes of storage, at or above \
             krishiv.stream.stateSize.warnBytes = 100. The largest part, 70 bytes, belongs to \
             stateful operator 4."
        )
    );
}

#[test]
fn the_setting_is_off_by_default_and_above_zero() {
    let conf =
        |raw: &str| BTreeMap::from([(STREAM_STATE_SIZE_WARN_BYTES.key.to_owned(), raw.to_owned())]);
    let read = |conf| state_size_warn_bytes(&conf).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(read(BTreeMap::new()), None);
    assert_eq!(read(conf("2g")), Some(2 << 30));
    for bad in ["0", "much"] {
        let Err(e) = state_size_warn_bytes(&conf(bad)) else {
            panic!("{bad} is taken");
        };
        assert!(e.to_string().contains("stateSize.warnBytes"), "{e}");
    }
}
