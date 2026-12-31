// SPDX-License-Identifier: Apache-2.0
//! The Bloom filter parts of a data file: ten bits a key, one part for about 64 KiB of rows, so that a
//! lookup in cold state reads a small part and not the filter of the whole file. A part is its bits
//! and their CRC32C. The key's hash is XXH64 (hash id 1 of the footer).

use krishiv_kernels::hash::routing::xxh64;

use super::FormatError;
use super::wire::{check_crc, put_crc};

const BITS_PER_KEY: usize = 10;
/// The best number of probes for ten bits a key is 10 ln 2.
const PROBES: u32 = 7;
/// A smaller part would answer wrongly more often: for one key in as many as it has bits, all probes hit one bit.
const MIN_BYTES: usize = 64;

/// The hash of a full key that the filter parts are built from and asked with.
pub(super) fn key_hash(key: &[u8]) -> u64 {
    xxh64(key)
}

/// The bits a key sets among `bits`.
fn probes(hash: u64, bits: u64) -> impl Iterator<Item = u64> {
    // Double hashing: the step comes from the other half of the hash, and is odd so that it is never zero.
    let step = hash.rotate_left(32) | 1;
    (0..PROBES).scan(hash, move |h, _| {
        let bit = (u128::from(*h) * u128::from(bits)) >> 64;
        *h = h.wrapping_add(step);
        u64::try_from(bit).ok()
    })
}

fn place(bit: u64) -> Option<(usize, u8)> {
    Some((usize::try_from(bit / 8).ok()?, 1 << (bit % 8)))
}

/// The framed filter part of the keys with `hashes`.
pub(super) fn build(hashes: &[u64]) -> Vec<u8> {
    let bytes = (hashes.len() * BITS_PER_KEY).div_ceil(8).max(MIN_BYTES);
    let bits = bit_count(bytes);
    let mut part = Vec::with_capacity(bytes + 4);
    part.resize(bytes, 0u8);
    for (at, mask) in hashes
        .iter()
        .flat_map(|h| probes(*h, bits))
        .filter_map(place)
    {
        if let Some(b) = part.get_mut(at) {
            *b |= mask;
        }
    }
    put_crc(&mut part);
    part
}

fn bit_count(bytes: usize) -> u64 {
    u64::try_from(bytes).unwrap_or(u64::MAX / 8) * 8
}

/// Checks a framed part and gives its bits.
pub(super) fn open(framed: &[u8]) -> Result<&[u8], FormatError> {
    let bits = check_crc(framed, "a filter part")?;
    if bits.is_empty() {
        return Err(FormatError::damaged("a filter part", "it is empty"));
    }
    Ok(bits)
}

/// Whether the key with `hash` may be among the keys of the part with these bits.
pub(super) fn may_contain(part: &[u8], hash: u64) -> bool {
    probes(hash, bit_count(part.len()))
        .all(|bit| place(bit).is_none_or(|(at, mask)| part.get(at).is_none_or(|b| b & mask != 0)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_part_finds_its_keys_and_few_others() {
        let hash = |i: u32| key_hash(&i.to_be_bytes());
        for n in [0u32, 1, 7, 40, 60, 650, 5_000] {
            let hashes: Vec<u64> = (0..n).map(hash).collect();
            let framed = build(&hashes);
            let part = open(&framed).unwrap();
            assert!(hashes.iter().all(|h| may_contain(part, *h)));
            let wrong = (1_000_000..1_020_000u32)
                .filter(|i| may_contain(part, hash(*i)))
                .count();
            // 0.8 % in theory.
            assert!(wrong < 300, "{wrong} of 20,000 wrong with {n} keys");
        }
    }

    #[test]
    fn a_changed_byte_is_damage() {
        let framed = build(&[1, 2, 3]);
        for i in 0..framed.len() {
            let mut bad = framed.clone();
            bad[i] ^= 1;
            assert!(matches!(open(&bad), Err(FormatError::Damaged { .. })));
        }
    }
}
