// SPDX-License-Identifier: Apache-2.0
//! CRC32C (Castagnoli), the checksum of Krishiv's own binary and file formats: shuffle frames and
//! streaming checkpoint files (S0 §5.1).

use std::sync::OnceLock;

/// CRC32C (Castagnoli) of `bytes`.
#[must_use]
pub fn crc32c(bytes: &[u8]) -> u32 {
    crc32c_of_parts(&[bytes])
}

/// CRC32C (Castagnoli) of the concatenation of `parts`, without building it.
#[must_use]
pub fn crc32c_of_parts(parts: &[&[u8]]) -> u32 {
    static TABLE: OnceLock<[u32; 256]> = OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut t = [0_u32; 256];
        for (i, slot) in (0_u32..).zip(t.iter_mut()) {
            let mut c = i;
            for _ in 0..8 {
                c = if c & 1 == 1 {
                    (c >> 1) ^ 0x82F6_3B78
                } else {
                    c >> 1
                };
            }
            *slot = c;
        }
        t
    });
    !parts.iter().copied().flatten().fold(!0_u32, |crc, &b| {
        table[((crc ^ u32::from(b)) & 0xFF) as usize] ^ (crc >> 8)
    })
}

#[cfg(test)]
mod tests {
    use super::{crc32c, crc32c_of_parts};

    #[test]
    fn crc32c_matches_the_standard_check_value() {
        // RFC 3720 B.4 / the CRC catalogue's check value for "123456789".
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
    }

    #[test]
    fn the_parts_checksum_is_that_of_their_concatenation() {
        assert_eq!(crc32c_of_parts(&[b"1234", b"", b"56789"]), 0xE306_9283);
        assert_eq!(crc32c_of_parts(&[]), 0);
    }
}
