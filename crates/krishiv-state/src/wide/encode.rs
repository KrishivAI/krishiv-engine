// SPDX-License-Identifier: Apache-2.0
//! The wide-key layout (S8 design D1): `(kg)(slot)(key)0x00` -> header,
//! `(kg)(slot)(key)0x01(sort)(seq)` -> row.
//! `key` and byte-string `sort` values are escaped and terminated, so they are prefix-free and keep
//! their byte order; a `sort` is cut at [`SORT_CUT_BYTES`] encoded bytes. Sort encoders for Spark's
//! ordering of numbers (NaN largest, -0.0 equal to 0.0) are here too.

use bytes::Bytes;

use crate::key::{KEY_HEAD_BYTES, StateSlot, ordered_i64, push_head};
use crate::snapshot::KeyGroup;

/// The longest `sort` kept in a row key, in encoded bytes (design D1 ⚗); a longer one is cut and the
/// full value kept in the row.
pub const SORT_CUT_BYTES: usize = 256;

/// The tag after `(kg)(slot)(key)` of the header entry.
pub const HEADER_TAG: u8 = 0x00;
/// The tag after `(kg)(slot)(key)` of every row entry.
pub const ROW_TAG: u8 = 0x01;
/// The byte after a row key that makes its matched marker (join sides only; design D1).
pub const MARKER_TAG: u8 = 0x01;

/// Appends `raw` escaped and terminated: `0x00` -> `0x00 0xFF`, then `0x00 0x01`. The result is
/// prefix-free (no encoding is a prefix of another) and orders as `raw` does.
pub fn push_escaped(out: &mut Vec<u8>, raw: &[u8]) {
    for &b in raw {
        out.push(b);
        if b == 0 {
            out.push(0xFF);
        }
    }
    out.extend_from_slice(&[0x00, 0x01]);
}

/// The inverse of [`push_escaped`] on the front of `enc`: the raw bytes and the bytes it used, or
/// `None` when `enc` does not start with a complete escaped value.
#[must_use]
pub fn take_escaped(enc: &[u8]) -> Option<(Vec<u8>, usize)> {
    let mut raw = Vec::new();
    let mut i = 0;
    loop {
        match *enc.get(i)? {
            0 => match *enc.get(i + 1)? {
                0xFF => {
                    raw.push(0);
                    i += 2;
                }
                0x01 => return Some((raw, i + 2)),
                _ => return None,
            },
            b => {
                raw.push(b);
                i += 1;
            }
        }
    }
}

/// An escaped byte string as a `sort` value: orders as the bytes do, prefix-free.
#[must_use]
pub fn sort_bytes(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len() + 2);
    push_escaped(&mut out, raw);
    out
}

/// An `i64` `sort` value (event time, integers): sign-flipped big-endian.
#[must_use]
pub fn sort_i64(v: i64) -> Vec<u8> {
    ordered_i64(v).to_vec()
}

/// An `f64` `sort` value in Spark's order: -0.0 equals 0.0, every NaN is one value, larger than
/// `+inf`.
#[must_use]
pub fn sort_f64(v: f64) -> Vec<u8> {
    let bits = if v.is_nan() {
        0x7FF8_0000_0000_0000_u64
    } else if v == 0.0 {
        0_u64
    } else {
        v.to_bits()
    };
    // Positive: flip the sign bit; negative: flip every bit. A canonical NaN has sign 0 and the
    // largest exponent with a mantissa, so it sorts after +inf.
    let ordered = if bits >> 63 == 0 {
        bits | (1 << 63)
    } else {
        !bits
    };
    ordered.to_be_bytes().to_vec()
}

/// The encoded `(kg)(slot)(key)` prefix of a key's entries.
#[must_use]
pub fn key_prefix(group: KeyGroup, slot: StateSlot, key: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(KEY_HEAD_BYTES + key.len() + 3 + 1);
    push_head(&mut k, group, slot);
    push_escaped(&mut k, key);
    k
}

/// The header entry's key, `(kg)(slot)(key)0x00`.
#[must_use]
pub fn header_key(group: KeyGroup, slot: StateSlot, key: &[u8]) -> Bytes {
    let mut k = key_prefix(group, slot, key);
    k.push(HEADER_TAG);
    Bytes::from(k)
}

/// A `sort` value as it goes into a row key, and whether it was cut.
#[must_use]
pub fn cut_sort(sort: &[u8]) -> (&[u8], bool) {
    match sort.get(..SORT_CUT_BYTES) {
        Some(head) if sort.len() > SORT_CUT_BYTES => (head, true),
        _ => (sort, false),
    }
}

/// The row entry's key, `(kg)(slot)(key)0x01(sort, cut)(seq u64 BE)`.
#[must_use]
pub fn row_key(prefix: &[u8], sort: &[u8], seq: u64) -> Bytes {
    let (sort, _) = cut_sort(sort);
    let mut k = Vec::with_capacity(prefix.len() + 1 + sort.len() + 8);
    k.extend_from_slice(prefix);
    k.push(ROW_TAG);
    k.extend_from_slice(sort);
    k.extend_from_slice(&seq.to_be_bytes());
    Bytes::from(k)
}

/// The matched marker of a join-side row (design D1; fixed-length `sort` only).
#[must_use]
pub fn marker_key(row_key: &[u8]) -> Bytes {
    let mut k = Vec::with_capacity(row_key.len() + 1);
    k.extend_from_slice(row_key);
    k.push(MARKER_TAG);
    Bytes::from(k)
}

/// The start of a key's rows whose (cut) `sort` is at least `sort`: `(kg)(key)0x01(sort)`.
#[must_use]
pub fn rows_from(prefix: &[u8], sort: &[u8]) -> Vec<u8> {
    let (sort, _) = cut_sort(sort);
    let mut k = Vec::with_capacity(prefix.len() + 1 + sort.len());
    k.extend_from_slice(prefix);
    k.push(ROW_TAG);
    k.extend_from_slice(sort);
    k
}

/// The end (exclusive) of all of a key's rows: `(kg)(key)0x02`.
#[must_use]
pub fn rows_end(prefix: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(prefix.len() + 1);
    k.extend_from_slice(prefix);
    k.push(ROW_TAG + 1);
    k
}

/// The `seq` of a row key (its last eight bytes).
#[must_use]
pub fn row_seq(row_key: &[u8]) -> Option<u64> {
    let at = row_key.len().checked_sub(8)?;
    Some(u64::from_be_bytes(row_key.get(at..)?.try_into().ok()?))
}

/// The (cut) `sort` of a row key of the key whose prefix is `prefix`.
#[must_use]
pub fn row_sort<'a>(prefix: &[u8], row_key: &'a [u8]) -> Option<&'a [u8]> {
    let end = row_key.len().checked_sub(8)?;
    row_key.get(prefix.len() + 1..end)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const S: StateSlot = StateSlot(5);

    fn g(n: u32) -> KeyGroup {
        KeyGroup::new(n).unwrap_or_else(|| unreachable!("valid key group"))
    }

    #[test]
    fn keys_are_prefix_free() {
        let a = key_prefix(g(3), S, b"a");
        let ab = key_prefix(g(3), S, b"ab");
        assert!(!ab.starts_with(&a));
        assert!(
            rows_end(&a) <= ab,
            "every entry of \"a\" sorts before \"ab\""
        );
        let h = header_key(g(3), S, b"a");
        let r = row_key(&a, &sort_i64(5), 1);
        assert!(h < r && r.as_ref() < rows_end(&a).as_slice());
    }

    #[test]
    fn doubles_sort_as_spark() {
        let vals = [
            f64::NEG_INFINITY,
            -1.5,
            -f64::MIN_POSITIVE,
            0.0,
            f64::MIN_POSITIVE,
            2.0,
            f64::INFINITY,
            f64::NAN,
        ];
        for w in vals.windows(2) {
            assert!(sort_f64(w[0]) < sort_f64(w[1]), "{} < {}", w[0], w[1]);
        }
        assert_eq!(sort_f64(-0.0), sort_f64(0.0));
        assert_eq!(sort_f64(f64::NAN), sort_f64(-f64::NAN));
        assert_eq!(
            sort_f64(f64::NAN),
            sort_f64(f64::from_bits(0x7FF8_0000_0000_0001))
        );
    }

    #[test]
    fn cut_sort_keeps_the_prefix() {
        let long = vec![7_u8; 300];
        assert_eq!(cut_sort(&long), (&long[..SORT_CUT_BYTES], true));
        assert_eq!(
            cut_sort(&long[..SORT_CUT_BYTES]),
            (&long[..SORT_CUT_BYTES], false)
        );
        let p = key_prefix(g(1), S, b"k");
        let k = row_key(&p, &long, 9);
        assert_eq!(row_seq(&k), Some(9));
        assert_eq!(row_sort(&p, &k), Some(&long[..SORT_CUT_BYTES]));
    }

    proptest! {
        #[test]
        fn escaping_keeps_order_and_round_trips(a in prop::collection::vec(any::<u8>(), 0..12),
                                                 b in prop::collection::vec(any::<u8>(), 0..12),
                                                 tail in prop::collection::vec(any::<u8>(), 0..4)) {
            let ea = sort_bytes(&a);
            let eb = sort_bytes(&b);
            prop_assert_eq!(a.cmp(&b), ea.cmp(&eb));
            if a != b {
                prop_assert!(!eb.starts_with(&ea));
            }
            let mut with_tail = ea.clone();
            with_tail.extend_from_slice(&tail);
            prop_assert_eq!(take_escaped(&with_tail), Some((a, ea.len())));
        }

        #[test]
        fn i64_and_f64_sort_numerically(x in any::<i64>(), y in any::<i64>(), p in any::<f64>(), q in any::<f64>()) {
            prop_assert_eq!(x.cmp(&y), sort_i64(x).cmp(&sort_i64(y)));
            if !p.is_nan() && !q.is_nan() {
                let ord = p.partial_cmp(&q).unwrap_or(std::cmp::Ordering::Equal);
                prop_assert_eq!(ord, sort_f64(p).cmp(&sort_f64(q)));
            }
        }
    }
}
