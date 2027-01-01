// SPDX-License-Identifier: Apache-2.0
//! CRC32C (Castagnoli), the checksum of Krishiv's own binary and file formats: shuffle frames and
//! streaming checkpoint files (S0 §5.1).

/// The checksum of a byte, and of a byte followed by 1 to 7 zero bytes.
static TABLES: [[u32; 256]; 8] = tables();

#[expect(
    clippy::indexing_slicing,
    clippy::cast_possible_truncation,
    reason = "evaluated at compile time, where a wrong index is a build error; indexes are below 256"
)]
const fn tables() -> [[u32; 256]; 8] {
    let mut t = [[0_u32; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut bit = 0;
        while bit < 8 {
            c = if c & 1 == 1 {
                (c >> 1) ^ 0x82F6_3B78
            } else {
                c >> 1
            };
            bit += 1;
        }
        t[0][i] = c;
        i += 1;
    }
    let mut n = 1;
    while n < 8 {
        let mut i = 0;
        while i < 256 {
            let c = t[n - 1][i];
            t[n][i] = (c >> 8) ^ t[0][(c & 0xFF) as usize];
            i += 1;
        }
        n += 1;
    }
    t
}

/// CRC32C (Castagnoli) of `bytes`.
#[must_use]
pub fn crc32c(bytes: &[u8]) -> u32 {
    crc32c_append(0, bytes)
}

/// CRC32C of some bytes with the checksum `crc` and `bytes` behind them, so that parts need not be joined first.
#[must_use]
pub fn crc32c_append(crc: u32, bytes: &[u8]) -> u32 {
    let [t0, t1, t2, t3, t4, t5, t6, t7] = &TABLES;
    let at = |t: &[u32; 256], b: u8| t[usize::from(b)];
    let (words, rest) = bytes.as_chunks::<8>();
    let crc = words.iter().fold(!crc, |crc, word| {
        let [a, b, c, d, e, f, g, h] = *word;
        let [w, x, y, z] = (crc ^ u32::from_le_bytes([a, b, c, d])).to_le_bytes();
        at(t7, w)
            ^ at(t6, x)
            ^ at(t5, y)
            ^ at(t4, z)
            ^ at(t3, e)
            ^ at(t2, f)
            ^ at(t1, g)
            ^ at(t0, h)
    });
    !rest.iter().fold(crc, |crc, b| {
        let [low, ..] = crc.to_le_bytes();
        at(t0, low ^ b) ^ (crc >> 8)
    })
}

/// CRC32C (Castagnoli) of the concatenation of `parts`, without building it.
#[must_use]
pub fn crc32c_of_parts(parts: &[&[u8]]) -> u32 {
    parts.iter().fold(0, |crc, part| crc32c_append(crc, part))
}

#[cfg(test)]
mod tests {
    use super::{crc32c, crc32c_append, crc32c_of_parts};

    #[test]
    fn crc32c_matches_the_standard_check_value() {
        // RFC 3720 B.4 / the CRC catalogue's check value for "123456789".
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
    }

    #[test]
    fn any_split_and_length_gives_the_checksum_bit_by_bit() {
        let bytes: Vec<u8> = (0_u32..100)
            .map(|i| (i * 37 + 11).to_le_bytes()[0])
            .collect();
        for len in 0..bytes.len() {
            let slow = !bytes[..len].iter().fold(!0_u32, |crc, b| {
                (0..8).fold(crc ^ u32::from(*b), |c, _| {
                    (c >> 1) ^ if c & 1 == 1 { 0x82F6_3B78 } else { 0 }
                })
            });
            assert_eq!(crc32c(&bytes[..len]), slow);
            for at in 0..=len {
                let first = crc32c(&bytes[..at]);
                assert_eq!(crc32c_append(first, &bytes[at..len]), slow);
            }
        }
    }

    #[test]
    fn the_parts_checksum_is_that_of_their_concatenation() {
        assert_eq!(crc32c_of_parts(&[b"1234", b"", b"56789"]), 0xE306_9283);
        assert_eq!(crc32c_of_parts(&[]), 0);
    }
}
