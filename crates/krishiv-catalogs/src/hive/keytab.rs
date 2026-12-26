// SPDX-License-Identifier: Apache-2.0
//! The keys of a Kerberos keytab file (MIT's version 2 format, which `ktutil`, `kadmin` and Java's `ktab` write).
//! Only AES keys are taken: DES and RC4 entries are skipped, so a keytab that holds nothing else is refused.

use std::fmt;

/// The longest file accepted: a keytab holds about a hundred bytes for each key.
pub(crate) const MAX_KEYTAB: usize = 1 << 20;

/// An AES encryption type of Kerberos (RFC 3962 and RFC 8009), weakest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum KeyType {
    /// `aes128-cts-hmac-sha1-96`.
    Aes128Sha1,
    /// `aes256-cts-hmac-sha1-96`.
    Aes256Sha1,
    /// `aes128-cts-hmac-sha256-128`.
    Aes128Sha256,
    /// `aes256-cts-hmac-sha384-192`.
    Aes256Sha384,
}

impl KeyType {
    fn of(number: u16) -> Option<Self> {
        Some(match number {
            17 => Self::Aes128Sha1,
            18 => Self::Aes256Sha1,
            19 => Self::Aes128Sha256,
            20 => Self::Aes256Sha384,
            _ => return None,
        })
    }

    fn length(self) -> usize {
        match self {
            Self::Aes128Sha1 | Self::Aes128Sha256 => 16,
            Self::Aes256Sha1 | Self::Aes256Sha384 => 32,
        }
    }
}

/// One key of a principal. `Debug` does not show the key.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct KeytabKey {
    /// `name/instance@REALM`.
    pub(crate) principal: String,
    pub(crate) version: u32,
    pub(crate) key_type: KeyType,
    pub(crate) key: Vec<u8>,
}

impl fmt::Debug for KeytabKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeytabKey")
            .field("principal", &self.principal)
            .field("version", &self.version)
            .field("key_type", &self.key_type)
            .finish_non_exhaustive()
    }
}

/// Why a keytab gives no key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeytabError {
    /// Not a version 2 keytab, one that is cut off, or one far too long.
    Malformed,
    /// It holds no AES key of the principal.
    NoKey,
}

impl fmt::Display for KeytabError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Malformed => "the keytab file is not a complete version 2 keytab",
            Self::NoKey => "the keytab holds no AES key of the principal",
        })
    }
}

impl std::error::Error for KeytabError {}

/// Reads big-endian fields off the front of a slice; `None` when it is too short.
struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
    fn bytes(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, tail) = self.0.split_at_checked(n)?;
        self.0 = tail;
        Some(head)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.bytes(N)?.try_into().ok()
    }

    fn u16(&mut self) -> Option<u16> {
        self.array().map(u16::from_be_bytes)
    }

    fn u32(&mut self) -> Option<u32> {
        self.array().map(u32::from_be_bytes)
    }

    /// A 16-bit length and that many bytes.
    fn counted(&mut self) -> Option<&'a [u8]> {
        let n = self.u16()?;
        self.bytes(usize::from(n))
    }

    fn text(&mut self) -> Option<&'a str> {
        std::str::from_utf8(self.counted()?).ok()
    }
}

/// One entry; `Some(None)` when its key is of a type this client does not use.
fn entry(bytes: &[u8]) -> Option<Option<KeytabKey>> {
    let mut f = Fields(bytes);
    let parts = f.u16()?;
    let realm = f.text()?;
    let mut names = Vec::new();
    for _ in 0..parts {
        names.push(f.text()?);
    }
    let _name_type = f.u32()?;
    let _written_at = f.u32()?;
    let [short_version] = f.array()?;
    let number = f.u16()?;
    let key = f.counted()?;
    // A 32-bit version follows when there is room; zero means that it is not used.
    let version = f
        .u32()
        .filter(|v| *v != 0)
        .unwrap_or_else(|| u32::from(short_version));
    let Some(key_type) = KeyType::of(number) else {
        return Some(None);
    };
    if key.len() != key_type.length() {
        return None;
    }
    Some(Some(KeytabKey {
        principal: format!("{}@{realm}", names.join("/")),
        version,
        key_type,
        key: key.to_vec(),
    }))
}

/// The AES keys of the file, in its order.
fn keys(file: &[u8]) -> Option<Vec<KeytabKey>> {
    if file.len() > MAX_KEYTAB {
        return None;
    }
    let mut f = Fields(file);
    if f.array()? != [5, 2] {
        return None;
    }
    let mut found = Vec::new();
    while !f.0.is_empty() {
        let size = i32::from_be_bytes(f.array()?);
        // A negative size is the hole a removed entry left.
        let body = f.bytes(usize::try_from(size.unsigned_abs()).ok()?)?;
        if size > 0 {
            found.extend(entry(body)?);
        }
    }
    Some(found)
}

/// The key to log in with as `principal`: its newest version, and of that the strongest type `usable` takes.
///
/// # Errors
/// [`KeytabError`].
pub(crate) fn key_of(
    file: &[u8],
    principal: &str,
    usable: impl Fn(KeyType) -> bool,
) -> Result<KeytabKey, KeytabError> {
    keys(file)
        .ok_or(KeytabError::Malformed)?
        .into_iter()
        .filter(|k| k.principal == principal && usable(k.key_type))
        .max_by_key(|k| (k.version, k.key_type))
        .ok_or(KeytabError::NoKey)
}

#[cfg(test)]
#[path = "keytab_tests.rs"]
mod tests;
