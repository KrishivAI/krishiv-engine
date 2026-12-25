// SPDX-License-Identifier: Apache-2.0

//! AES-GCM with a fresh nonce in front of the ciphertext and the tag behind
//! it: the layout of Parquet's modules and of parquet-java's wrapped keys.

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes128Gcm, Aes256Gcm, Nonce};
use zeroize::Zeroizing;

use super::modules::{NONCE, TAG};

/// `len` random bytes from the operating system.
pub(super) fn random(len: usize) -> Result<Zeroizing<Vec<u8>>, &'static str> {
    let mut bytes = Zeroizing::new(vec![0; len]);
    getrandom::fill(&mut bytes).map_err(|_| "the system's random source failed")?;
    Ok(bytes)
}

/// Whether `len` bytes are a key this module takes.
pub(super) const fn is_key_length(len: usize) -> bool {
    matches!(len, 16 | 32)
}

/// `nonce || ciphertext || tag` of `plain`.
pub(super) fn seal(key: &[u8], plain: &[u8], aad: &[u8]) -> Result<Vec<u8>, &'static str> {
    const LENGTH: &str = "the key is not 16 or 32 bytes long";
    let nonce = random(NONCE)?;
    let at = Nonce::try_from(nonce.as_slice()).map_err(|_| "the nonce has a wrong length")?;
    let payload = Payload { msg: plain, aad };
    let sealed = match key.len() {
        16 => Aes128Gcm::new_from_slice(key)
            .map_err(|_| LENGTH)?
            .encrypt(&at, payload),
        32 => Aes256Gcm::new_from_slice(key)
            .map_err(|_| LENGTH)?
            .encrypt(&at, payload),
        _ => return Err(LENGTH),
    }
    .map_err(|_| "the value is too long to encrypt")?;
    Ok([nonce.as_slice(), &sealed].concat())
}

/// The plaintext of [`seal`]'s output; `None` when the key, the additional
/// data or a byte of it is another.
pub(super) fn open(key: &[u8], sealed: &[u8], aad: &[u8]) -> Option<Zeroizing<Vec<u8>>> {
    let (nonce, msg) = sealed.split_at_checked(NONCE)?;
    if msg.len() < TAG {
        return None;
    }
    let nonce = Nonce::try_from(nonce).ok()?;
    let payload = Payload { msg, aad };
    let plain = match key.len() {
        16 => Aes128Gcm::new_from_slice(key)
            .ok()?
            .decrypt(&nonce, payload),
        32 => Aes256Gcm::new_from_slice(key)
            .ok()?
            .decrypt(&nonce, payload),
        _ => return None,
    };
    plain.ok().map(Zeroizing::new)
}
