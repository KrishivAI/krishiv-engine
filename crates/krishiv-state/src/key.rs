// SPDX-License-Identifier: Apache-2.0
//! State key layout (S0 §4, ADR 0019 §3): `(key_group: u16 BE, user key bytes)`; windowed state is
//! window-first, `(key_group, window_end_us, key)`. Signed key parts are order-preserving:
//! big-endian with the sign bit flipped, so negative values sort before positive ones.

use std::ops::Range;

use bytes::Bytes;

use crate::snapshot::KeyGroup;

/// The longest encoded state key (key group, window prefix and user key), in bytes. SlateDB stores
/// key lengths as `u16` in SST rows and block first keys and panics at flush on a longer key that
/// its write path accepted, so a handle refuses one first, with `KRISHIV_STATE_KEY_TOO_LARGE`.
pub const MAX_KEY_BYTES: usize = 65_535;

/// A borrowed state key (the encoded bytes, key group first).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyRef<'a>(pub &'a [u8]);

impl<'a> KeyRef<'a> {
    /// The key's bytes.
    #[must_use]
    pub const fn as_bytes(self) -> &'a [u8] {
        self.0
    }

    /// The key group of the key, or `None` when the key is shorter than two bytes or its first
    /// two bytes are not a key group.
    #[must_use]
    pub fn key_group(self) -> Option<KeyGroup> {
        key_group_of(self.0)
    }
}

/// The key group of an encoded key (its first two bytes, big-endian), or `None` when the key is
/// too short or names no key group.
#[must_use]
pub fn key_group_of(key: &[u8]) -> Option<KeyGroup> {
    match key {
        [a, b, ..] => KeyGroup::new(u32::from(u16::from_be_bytes([*a, *b]))),
        _ => None,
    }
}

/// Whether `key` belongs to one of the key groups `groups`.
#[must_use]
pub fn in_groups(key: &[u8], groups: &Range<u32>) -> bool {
    key_group_of(key).is_some_and(|g| groups.contains(&u32::from(g.get())))
}

/// An `i64` encoded so that the byte order of the encodings is the numeric order.
#[must_use]
pub const fn ordered_i64(v: i64) -> [u8; 8] {
    (v.cast_unsigned() ^ (1 << 63)).to_be_bytes()
}

/// The inverse of [`ordered_i64`].
#[must_use]
pub const fn decode_ordered_i64(b: [u8; 8]) -> i64 {
    (u64::from_be_bytes(b) ^ (1 << 63)).cast_signed()
}

/// The key `(group, user)`.
#[must_use]
pub fn encode_key(group: KeyGroup, user: &[u8]) -> Bytes {
    let mut k = Vec::with_capacity(2 + user.len());
    k.extend_from_slice(&group.get().to_be_bytes());
    k.extend_from_slice(user);
    Bytes::from(k)
}

/// The windowed key `(group, window_end_us, user)`.
#[must_use]
pub fn encode_window_key(group: KeyGroup, window_end_us: i64, user: &[u8]) -> Bytes {
    let mut k = Vec::with_capacity(10 + user.len());
    k.extend_from_slice(&group.get().to_be_bytes());
    k.extend_from_slice(&ordered_i64(window_end_us));
    k.extend_from_slice(user);
    Bytes::from(k)
}

/// The prefix of every windowed key of `group` whose window ends before `window_end_us`: the end
/// of the `delete_range` that evicts the windows a watermark passed (its start is
/// [`group_start`]).
#[must_use]
pub fn window_bound(group: KeyGroup, window_end_us: i64) -> Bytes {
    encode_window_key(group, window_end_us, &[])
}

/// The smallest key of `group` (inclusive lower end of its keys).
#[must_use]
pub fn group_start(group: KeyGroup) -> Bytes {
    encode_key(group, &[])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_i64_sorts_numerically() {
        let vals = [
            i64::MIN,
            -86_400_000_000,
            -1,
            0,
            1,
            1_700_000_000_000_000,
            i64::MAX,
        ];
        for w in vals.windows(2) {
            assert!(ordered_i64(w[0]) < ordered_i64(w[1]), "{} < {}", w[0], w[1]);
        }
        for v in vals {
            assert_eq!(decode_ordered_i64(ordered_i64(v)), v);
        }
    }

    #[test]
    fn window_keys_are_window_first() {
        let g = KeyGroup::new(7).unwrap_or_else(|| unreachable!());
        let pre1970 = encode_window_key(g, -5, b"zzz");
        let later = encode_window_key(g, 5, b"aaa");
        assert!(pre1970 < later);
        assert!(window_bound(g, 5) <= later);
        assert!(pre1970 < window_bound(g, 5));
        assert!(group_start(g) <= pre1970);
        assert_eq!(KeyRef(&later).key_group(), Some(g));
        assert_eq!(key_group_of(&[0x10]), None);
        assert_eq!(key_group_of(&[0xFF, 0xFF]), None);
    }
}
