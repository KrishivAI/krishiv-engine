// SPDX-License-Identifier: Apache-2.0
//! Kerberos keys and the tokens that carry a message once a GSS-API context is established (RFC 4121, section 4.2).
//! AES with SHA-1 only, which is what `picky-krb` implements.

use std::{fmt, io};

use picky_krb::constants::key_usages::{ACCEPTOR_SEAL, INITIATOR_SEAL};
use picky_krb::crypto::CipherSuite;

use super::keytab::KeyType;
use super::sasl::Unwrapped;

/// The bytes of a token's header.
const HEADER: usize = 16;
/// The bytes of a checksum: HMAC-SHA1 cut to 96 bits.
const CHECKSUM: usize = 12;
/// The bytes a sealed token adds: its header twice, a random block and the checksum.
pub(crate) const SEALED_OVERHEAD: usize = 2 * HEADER + 16 + CHECKSUM;

const WRAP: [u8; 2] = [5, 4];
const SENT_BY_ACCEPTOR: u8 = 1;
const SEALED: u8 = 2;
const ACCEPTOR_SUBKEY: u8 = 4;

pub(crate) fn invalid(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

/// Fills `N` bytes from the system's random source.
pub(crate) fn random<const N: usize>() -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes)
        .map_err(|_| io::Error::other("the system gives no random numbers"))?;
    Ok(bytes)
}

/// A key and what it is used with. `Debug` does not show the key, and dropping it wipes it.
#[derive(Clone)]
pub(crate) struct Key {
    suite: CipherSuite,
    bytes: Vec<u8>,
}

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Key")
            .field("suite", &self.suite)
            .finish_non_exhaustive()
    }
}

impl Drop for Key {
    fn drop(&mut self) {
        krishiv_common::secret::wipe_bytes(&mut self.bytes);
    }
}

impl Key {
    /// Whether this client can use a key of type `kind`.
    pub(crate) fn supports(kind: KeyType) -> bool {
        matches!(kind, KeyType::Aes128Sha1 | KeyType::Aes256Sha1)
    }

    /// The key of the encryption type numbered `kind`.
    pub(crate) fn new(kind: u32, bytes: Vec<u8>) -> io::Result<Self> {
        let (suite, length) = match kind {
            17 => (CipherSuite::Aes128CtsHmacSha196, 16),
            18 => (CipherSuite::Aes256CtsHmacSha196, 32),
            _ => {
                return Err(invalid(
                    "a Kerberos key is of a type this client cannot use",
                ));
            }
        };
        // Built first, so that a refused key is wiped too.
        let key = Self { suite, bytes };
        if key.bytes.len() == length {
            Ok(key)
        } else {
            Err(invalid("a Kerberos key has the wrong length"))
        }
    }

    /// A new random key of the same type.
    pub(crate) fn fresh(&self) -> io::Result<Self> {
        let mut random = random::<32>()?;
        let bytes = random
            .get(..self.bytes.len())
            .map(<[u8]>::to_vec)
            .ok_or_else(|| invalid("a Kerberos key has the wrong length"))?;
        random.fill(0);
        Self::new(self.kind(), bytes)
    }

    /// The number of its encryption type.
    pub(crate) fn kind(&self) -> u32 {
        u32::from(&self.suite)
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn encrypt(&self, usage: i32, plain: &[u8]) -> io::Result<Vec<u8>> {
        self.suite
            .cipher()
            .encrypt(&self.bytes, usage, plain)
            .map_err(|_| io::Error::other("cannot encrypt a Kerberos message"))
    }

    /// The text of `sealed`, checked against its checksum.
    pub(crate) fn decrypt(&self, usage: i32, sealed: &[u8]) -> io::Result<Vec<u8>> {
        self.suite
            .cipher()
            .decrypt(&self.bytes, usage, sealed)
            .map_err(|_| invalid("a Kerberos message does not decrypt with the key it should"))
    }

    /// The number of this key's checksum type and the checksum of `data`.
    pub(crate) fn checksum(&self, usage: i32, data: &[u8]) -> io::Result<(u32, Vec<u8>)> {
        let suite = self.suite.cipher().checksum_type();
        let sum = suite
            .hasher()
            .checksum(&self.bytes, usage, data)
            .map_err(|_| io::Error::other("cannot sign a Kerberos message"))?;
        Ok((u32::from(&suite), sum))
    }
}

/// Which end of the context sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    Initiator,
    Acceptor,
}

impl Side {
    fn usage(self) -> i32 {
        match self {
            Self::Initiator => INITIATOR_SEAL,
            Self::Acceptor => ACCEPTOR_SEAL,
        }
    }
}

/// What protects the messages of an established context.
#[derive(Debug)]
pub(crate) struct Channel {
    pub(crate) key: Key,
    /// The acceptor chose `key`, so every token says so.
    pub(crate) acceptor_key: bool,
}

impl Channel {
    fn flags(&self, from: Side) -> u8 {
        let sender = if from == Side::Acceptor {
            SENT_BY_ACCEPTOR
        } else {
            0
        };
        sender
            | if self.acceptor_key {
                ACCEPTOR_SUBKEY
            } else {
                0
            }
    }

    /// `data` as the message numbered `sequence` of `from`: signed, and encrypted when `seal`.
    pub(crate) fn wrap(
        &self,
        from: Side,
        sequence: u64,
        data: &[u8],
        seal: bool,
    ) -> io::Result<Vec<u8>> {
        let flags = self.flags(from) | if seal { SEALED } else { 0 };
        let inner = header(flags, 0, 0, sequence);
        let signed = [data, &inner].concat();
        if seal {
            let body = self.key.encrypt(from.usage(), &signed)?;
            return Ok([inner.as_slice(), &body].concat());
        }
        let (_, sum) = self.key.checksum(from.usage(), &signed)?;
        let length = u16::try_from(sum.len()).map_err(io::Error::other)?;
        Ok([
            header(flags, length, 0, sequence).as_slice(),
            data,
            sum.as_slice(),
        ]
        .concat())
    }

    /// The data of `token`, which must be the message numbered `sequence` of `from`.
    pub(crate) fn unwrap(&self, from: Side, sequence: u64, token: &[u8]) -> io::Result<Unwrapped> {
        let malformed = || invalid("a protected message of the metastore is malformed");
        let (head, body) = token.split_first_chunk::<HEADER>().ok_or_else(malformed)?;
        let [id0, id1, flags, filler, e0, e1, r0, r1, number @ ..] = *head;
        if [id0, id1] != WRAP || filler != 0xff {
            return Err(malformed());
        }
        let sealed = flags & SEALED != 0;
        if flags & !SEALED != self.flags(from) {
            return Err(invalid(
                "a protected message is not from the metastore, or is under another key",
            ));
        }
        let extra = u16::from_be_bytes([e0, e1]);
        let mut body = body.to_vec();
        // The sender may have rotated everything after the header to the right.
        let turned = usize::from(u16::from_be_bytes([r0, r1]))
            .checked_rem(body.len())
            .ok_or_else(malformed)?;
        body.rotate_left(turned);
        let data = if sealed {
            let mut plain = self.key.decrypt(from.usage(), &body)?;
            let (rest, inner) = plain.split_last_chunk::<HEADER>().ok_or_else(malformed)?;
            if *inner != header(flags, extra, 0, u64::from_be_bytes(number)) {
                return Err(malformed());
            }
            let length = rest
                .len()
                .checked_sub(usize::from(extra))
                .ok_or_else(malformed)?;
            plain.truncate(length);
            plain
        } else {
            let (data, sum) = body.split_last_chunk::<CHECKSUM>().ok_or_else(malformed)?;
            if usize::from(extra) != CHECKSUM {
                return Err(malformed());
            }
            let inner = header(flags, 0, 0, u64::from_be_bytes(number));
            let (_, wanted) = self.key.checksum(from.usage(), &[data, &inner].concat())?;
            // Every byte is compared, so the time taken does not tell how many were right.
            let differ = sum.iter().zip(&wanted).fold(0, |d, (a, b)| d | (a ^ b));
            if wanted.len() != CHECKSUM || differ != 0 {
                return Err(invalid("a message of the metastore has a wrong signature"));
            }
            data.to_vec()
        };
        // Checked last: until here the number was only a claim.
        if u64::from_be_bytes(number) != sequence {
            return Err(invalid(
                "a message of the metastore is repeated, missing or out of order",
            ));
        }
        Ok(Unwrapped { data, sealed })
    }
}

fn header(flags: u8, extra: u16, rotation: u16, sequence: u64) -> [u8; HEADER] {
    let [e0, e1] = extra.to_be_bytes();
    let [r0, r1] = rotation.to_be_bytes();
    let [a, b, c, d, e, f, g, h] = sequence.to_be_bytes();
    let [id0, id1] = WRAP;
    [
        id0, id1, flags, 0xff, e0, e1, r0, r1, a, b, c, d, e, f, g, h,
    ]
}

#[cfg(test)]
#[path = "gss_tokens_tests.rs"]
mod tests;
