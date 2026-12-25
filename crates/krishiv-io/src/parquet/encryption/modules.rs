// SPDX-License-Identifier: Apache-2.0

//! Structural checks of the encrypted parts of a file, before the parquet
//! crate decrypts them.
//!
//! The crate trusts the lengths an encrypted module states: a short module
//! makes it slice out of bounds and a long one makes it allocate up to 4 GiB.
//! [`walk_chunk`] and [`FooterCrypto::parse`] check them against the bytes
//! that are there.

use zeroize::Zeroizing;

use super::cipher;

/// The nonce in front of a module's ciphertext.
pub(super) const NONCE: usize = 12;
/// The authentication tag behind it.
pub(super) const TAG: usize = 16;
/// The little-endian length in front of a module.
const LENGTH: usize = 4;
/// Structs and lists nested deeper than in any footer: not a Parquet file.
const MAX_DEPTH: usize = 16;
/// The module type of a footer, the last byte of its additional data.
const FOOTER_MODULE: u8 = 0;

/// Checks that `chunk`, the bytes of one encrypted column chunk, is a whole
/// number of modules, each long enough to hold its nonce and tag.
pub(crate) fn walk_chunk(mut chunk: &[u8]) -> Result<(), &'static str> {
    while !chunk.is_empty() {
        let (_, rest) = module(chunk)?;
        chunk = rest;
    }
    Ok(())
}

/// Splits the first module (without its length) off `bytes`.
fn module(bytes: &[u8]) -> Result<(&[u8], &[u8]), &'static str> {
    let (length, rest) = bytes
        .split_first_chunk::<LENGTH>()
        .ok_or("an encrypted module is cut off")?;
    let length = usize::try_from(u32::from_le_bytes(*length))
        .map_err(|_| "an encrypted module is too long")?;
    if length < NONCE + TAG {
        return Err("an encrypted module is shorter than its nonce and tag");
    }
    rest.split_at_checked(length)
        .ok_or("an encrypted module runs past its end")
}

/// The clear-text start of an encrypted footer (`FileCryptoMetaData`).
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct FooterCrypto {
    /// The key material of the footer key; empty when the file states none.
    pub(crate) key_metadata: Vec<u8>,
    /// The additional data of the footer module.
    aad: Vec<u8>,
    /// Where the encrypted footer module starts.
    module_at: usize,
}

impl FooterCrypto {
    /// Reads the crypto metadata at the start of `footer`, the bytes between
    /// the last page and the footer length of a `PARE` file.
    pub(crate) fn parse(footer: &[u8]) -> Result<Self, FooterRefusal> {
        let mut r = Compact { rest: footer };
        let (mut algorithm, mut key_metadata) = (None, Vec::new());
        let mut id = 0;
        while let Some(kind) = r.field(&mut id)? {
            match (id, kind) {
                (1, STRUCT) => algorithm = Some(r.algorithm()?),
                (2, BINARY) => key_metadata = r.binary()?.to_vec(),
                _ => r.skip(kind, 0)?,
            }
        }
        let mut aad = algorithm.ok_or("the crypto metadata names no algorithm")?;
        aad.push(FOOTER_MODULE);
        let module_at = footer.len() - r.rest.len();
        module(r.rest)?;
        Ok(Self {
            key_metadata,
            aad,
            module_at,
        })
    }

    /// The decrypted footer, or `None` when `key` is not its key or the footer
    /// was changed.
    pub(crate) fn decrypt(&self, footer: &[u8], key: &[u8]) -> Option<Zeroizing<Vec<u8>>> {
        let (module, _) = module(footer.get(self.module_at..)?).ok()?;
        cipher::open(key, module, &self.aad)
    }
}

/// Checks that a plain footer (`FileMetaData`) names an encryption algorithm
/// that is implemented, so that no key is asked for in vain.
pub(crate) fn check_plain_footer(footer: &[u8]) -> Result<(), FooterRefusal> {
    /// `FileMetaData.encryption_algorithm`.
    const ENCRYPTION_ALGORITHM: u64 = 8;
    let mut r = Compact { rest: footer };
    let mut id = 0;
    while let Some(kind) = r.field(&mut id)? {
        if (id, kind) == (ENCRYPTION_ALGORITHM, STRUCT) {
            return r.algorithm().map(drop);
        }
        r.skip(kind, 0)?;
    }
    Err(FooterRefusal::Malformed(
        "it has encrypted columns and names no algorithm",
    ))
}

/// Why the crypto metadata of a footer was not accepted.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FooterRefusal {
    /// The bytes are not valid crypto metadata.
    Malformed(&'static str),
    /// The file uses a part of the format that is not implemented.
    Unsupported(&'static str),
}

impl From<&'static str> for FooterRefusal {
    fn from(why: &'static str) -> Self {
        Self::Malformed(why)
    }
}

const TRUE: u8 = 1;
const FALSE: u8 = 2;
const BYTE: u8 = 3;
const DOUBLE: u8 = 7;
const BINARY: u8 = 8;
const LIST: u8 = 9;
const SET: u8 = 10;
const STRUCT: u8 = 12;

/// A bounded reader of the Thrift compact protocol, as much as a footer needs
/// (it has no maps).
struct Compact<'a> {
    rest: &'a [u8],
}

impl<'a> Compact<'a> {
    fn byte(&mut self) -> Result<u8, &'static str> {
        let (b, rest) = self
            .rest
            .split_first()
            .ok_or("the crypto metadata is cut off")?;
        self.rest = rest;
        Ok(*b)
    }

    fn varint(&mut self) -> Result<u64, &'static str> {
        let mut value = 0;
        for shift in (0..63).step_by(7) {
            let b = self.byte()?;
            value |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err("a number in the crypto metadata is too long")
    }

    fn binary(&mut self) -> Result<&'a [u8], &'static str> {
        let length = usize::try_from(self.varint()?).unwrap_or(usize::MAX);
        let (taken, rest) = self
            .rest
            .split_at_checked(length)
            .ok_or("a value in the crypto metadata runs past its end")?;
        self.rest = rest;
        Ok(taken)
    }

    /// The type of the next field, with its number in `id`; `None` at the end
    /// of the struct.
    fn field(&mut self, id: &mut u64) -> Result<Option<u8>, &'static str> {
        let head = self.byte()?;
        if head == 0 {
            return Ok(None);
        }
        *id = match head >> 4 {
            // The number itself, zigzag encoded; a negative one matches no field.
            0 => {
                let raw = self.varint()?;
                if raw & 1 == 0 { raw >> 1 } else { u64::MAX }
            }
            delta => id.saturating_add(u64::from(delta)),
        };
        Ok(Some(head & 0x0f))
    }

    /// The `EncryptionAlgorithm` union as the file's additional data (prefix,
    /// then the file's own part).
    fn algorithm(&mut self) -> Result<Vec<u8>, FooterRefusal> {
        let (mut id, mut found) = (0, None);
        while let Some(kind) = self.field(&mut id)? {
            match (id, kind) {
                (1, STRUCT) => found = Some(self.aes_gcm()?),
                (2, STRUCT) => return Err(FooterRefusal::Unsupported("AES_GCM_CTR_V1")),
                _ => self.skip(kind, 0)?,
            }
        }
        found.ok_or(FooterRefusal::Malformed(
            "the crypto metadata names no algorithm",
        ))
    }

    fn aes_gcm(&mut self) -> Result<Vec<u8>, FooterRefusal> {
        let (mut prefix, mut unique): (&[u8], &[u8]) = (&[], &[]);
        let mut id = 0;
        while let Some(kind) = self.field(&mut id)? {
            match (id, kind) {
                (1, BINARY) => prefix = self.binary()?,
                (2, BINARY) => unique = self.binary()?,
                (3, TRUE) => {
                    return Err(FooterRefusal::Unsupported("an AAD prefix the file omits"));
                }
                _ => self.skip(kind, 0)?,
            }
        }
        Ok([prefix, unique].concat())
    }

    fn skip(&mut self, kind: u8, depth: usize) -> Result<(), &'static str> {
        match kind {
            TRUE | FALSE => {}
            BYTE => {
                self.byte()?;
            }
            4..=6 => {
                self.varint()?;
            }
            DOUBLE => {
                self.rest = self.rest.get(8..).ok_or("the crypto metadata is cut off")?;
            }
            BINARY => {
                self.binary()?;
            }
            STRUCT if depth < MAX_DEPTH => {
                let mut id = 0;
                while let Some(kind) = self.field(&mut id)? {
                    self.skip(kind, depth + 1)?;
                }
            }
            LIST | SET if depth < MAX_DEPTH => {
                let head = self.byte()?;
                let count = match head >> 4 {
                    15 => self.varint()?,
                    short => u64::from(short),
                };
                // Every element takes a byte at least, so the bytes end the
                // loop whatever the count says.
                for _ in 0..count {
                    match head & 0x0f {
                        TRUE | FALSE => {
                            self.byte()?;
                        }
                        kind => self.skip(kind, depth + 1)?,
                    }
                }
            }
            _ => return Err("the crypto metadata holds an unknown field"),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sealed(key: &[u8], aad: &[u8], plain: &[u8]) -> Vec<u8> {
        let module = cipher::seal(key, plain, aad).unwrap();
        let mut out = u32::try_from(module.len()).unwrap().to_le_bytes().to_vec();
        out.extend(module);
        out
    }

    /// `{1: {1: {1: "pre", 2: "uniq"}}, 2: "km"}`.
    fn crypto() -> Vec<u8> {
        let mut b = vec![0x1c, 0x1c, 0x18, 3];
        b.extend(b"pre");
        b.extend([0x18, 4]);
        b.extend(b"uniq");
        b.extend([0, 0, 0x18, 2]);
        b.extend(b"km");
        b.push(0);
        b
    }

    #[test]
    fn a_footer_is_split_and_decrypted_with_its_own_key_only() {
        let key = [7; 16];
        let mut footer = crypto();
        footer.extend(sealed(&key, b"preuniq\0", b"the footer"));
        let parsed = FooterCrypto::parse(&footer).unwrap();
        assert_eq!(parsed.key_metadata, b"km");
        assert_eq!(&**parsed.decrypt(&footer, &key).unwrap(), b"the footer");
        assert!(parsed.decrypt(&footer, &[8; 16]).is_none());
        let last = footer.len() - 1;
        footer[last] ^= 1;
        assert!(parsed.decrypt(&footer, &key).is_none());
    }

    #[test]
    fn every_cut_of_a_footer_is_refused() {
        let mut footer = crypto();
        footer.extend(sealed(&[7; 16], b"preuniq\0", b"the footer"));
        for end in 0..footer.len() {
            assert!(
                matches!(
                    FooterCrypto::parse(&footer[..end]),
                    Err(FooterRefusal::Malformed(_))
                ),
                "{end}"
            );
        }
    }

    #[test]
    fn unsupported_algorithms_are_named() {
        let ctr = [0x1c, 0x2c, 0, 0, 0];
        assert_eq!(
            FooterCrypto::parse(&ctr),
            Err(FooterRefusal::Unsupported("AES_GCM_CTR_V1"))
        );
        let prefix = [0x1c, 0x1c, 0x31, 0, 0, 0];
        assert_eq!(
            FooterCrypto::parse(&prefix),
            Err(FooterRefusal::Unsupported("an AAD prefix the file omits"))
        );
    }

    /// `{1: 2, 2: [{4: "a"}, {}], 7: [true, false], 8: algorithm}`.
    fn plain_footer(algorithm: &[u8]) -> Vec<u8> {
        let mut b = vec![0x15, 4, 0x19, 0x2c, 0x48, 1, b'a', 0, 0];
        b.extend([0x59, 0x21, 1, 2, 0x1c]);
        b.extend(algorithm);
        b.push(0);
        b
    }

    #[test]
    fn a_plain_footer_must_name_an_implemented_algorithm() {
        let gcm = plain_footer(&[0x1c, 0x28, 1, b'u', 0, 0]);
        assert_eq!(check_plain_footer(&gcm), Ok(()));
        for cut in 0..gcm.len() - 1 {
            assert!(check_plain_footer(&gcm[..cut]).is_err(), "{cut}");
        }
        assert_eq!(
            check_plain_footer(&plain_footer(&[0x2c, 0, 0])),
            Err(FooterRefusal::Unsupported("AES_GCM_CTR_V1"))
        );
        assert!(check_plain_footer(&[0x15, 4, 0]).is_err());
        // Nested lists, and a list that states 2^60 elements.
        assert!(check_plain_footer(&[0x19; 4096]).is_err());
        let mut long = vec![0x19, 0xf5];
        long.extend([0x80; 8]);
        long.push(0x10);
        assert!(check_plain_footer(&long).is_err());
    }

    #[test]
    fn deep_and_endless_metadata_is_refused() {
        assert!(FooterCrypto::parse(&[0x5c; 4096]).is_err());
        assert!(FooterCrypto::parse(&[0x18, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]).is_err());
        assert!(FooterCrypto::parse(&[0xff; 64]).is_err());
    }

    #[test]
    fn a_chunk_is_a_whole_number_of_modules() {
        let one = sealed(&[1; 16], b"", b"header");
        let two = [one.clone(), sealed(&[1; 16], b"", b"")].concat();
        assert_eq!(walk_chunk(&two), Ok(()));
        assert_eq!(walk_chunk(&[]), Ok(()));
        for end in (1..two.len()).filter(|&e| e != one.len()) {
            assert!(walk_chunk(&two[..end]).is_err(), "{end}");
        }
        let mut short = 27u32.to_le_bytes().to_vec();
        short.extend([0; 27]);
        assert!(walk_chunk(&short).is_err());
        let mut long = u32::MAX.to_le_bytes().to_vec();
        long.extend([0; 64]);
        assert!(walk_chunk(&long).is_err());
    }
}
