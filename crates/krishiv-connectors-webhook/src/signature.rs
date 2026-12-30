// SPDX-License-Identifier: Apache-2.0
//! Signing and checking a webhook request: HMAC-SHA256 over the time and the raw body.
//!
//! The header is `t=<unix seconds>,v1=<hex tag>`, and the tag covers `<t>.<body>`. A sender that
//! is changing its secret may send several `v1` tags.

use std::fmt;
use std::time::Duration;

use aws_lc_rs::constant_time::verify_slices_are_equal;
use aws_lc_rs::digest::SHA256_OUTPUT_LEN;
use aws_lc_rs::hmac;
use krishiv_common::error::{KrishivError, KrishivWebhookSignatureInvalid};

/// The request header that carries the signature.
pub const HEADER: &str = "krishiv-signature";

/// How far the time of a request may be from the time of the check.
pub const TOLERANCE: Duration = Duration::from_secs(300);

/// The most `v1` tags one header may carry.
const MAX_TAGS: usize = 4;

/// The secret an endpoint shares with its sender.
#[derive(Clone)]
pub struct Secret(hmac::Key);

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}

impl Secret {
    /// The secret, or `None` when it is empty: an endpoint without one must not start.
    #[must_use]
    pub fn new(secret: &[u8]) -> Option<Self> {
        (!secret.is_empty()).then(|| Self(hmac::Key::new(hmac::HMAC_SHA256, secret)))
    }

    /// The header value for `body` sent at `at` (seconds since the Unix epoch).
    #[must_use]
    pub fn sign(&self, at: u64, body: &[u8]) -> String {
        let tag = self.tag(&at.to_string(), body);
        let mut header = format!("t={at},v1=");
        for byte in tag.as_ref() {
            header.extend([hex_char(byte >> 4), hex_char(byte & 0xf)]);
        }
        header
    }

    /// Checks `header` for `body` at time `now` (seconds since the Unix epoch).
    ///
    /// # Errors
    /// `KRISHIV_WEBHOOK_SIGNATURE_INVALID` when the header is malformed, no tag matches, or the
    /// request is older or newer than [`TOLERANCE`].
    pub fn verify(&self, header: &str, body: &[u8], now: u64) -> Result<(), KrishivError> {
        let mut time = None;
        let mut tags = Vec::new();
        for part in header.split(',') {
            match part.trim().split_once('=') {
                Some(("t", value)) if time.is_none() => time = Some(value),
                Some(("v1", value)) if tags.len() < MAX_TAGS => {
                    tags.push(from_hex(value).ok_or_else(|| invalid("a tag is not hex"))?);
                }
                _ => return Err(invalid("the header is malformed")),
            }
        }
        let time = time.ok_or_else(|| invalid("the header has no time"))?;
        let at = time
            .bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| time.parse::<u64>().ok())
            .flatten()
            .ok_or_else(|| invalid("the time is not a number"))?;
        let wanted = self.tag(time, body);
        if !tags
            .iter()
            .any(|tag| verify_slices_are_equal(wanted.as_ref(), tag).is_ok())
        {
            return Err(invalid("no tag matches"));
        }
        if now.abs_diff(at) > TOLERANCE.as_secs() {
            return Err(invalid("the time is outside the tolerance"));
        }
        Ok(())
    }

    /// The tag over `<time>.<body>`, without a copy of the body.
    fn tag(&self, time: &str, body: &[u8]) -> hmac::Tag {
        let mut context = hmac::Context::with_key(&self.0);
        for part in [time.as_bytes(), b".", body] {
            context.update(part);
        }
        context.sign()
    }
}

fn invalid(reason: &str) -> KrishivError {
    KrishivWebhookSignatureInvalid {
        reason: reason.to_owned(),
    }
    .into()
}

fn hex_char(nibble: u8) -> char {
    char::from(if nibble < 10 {
        b'0' + nibble
    } else {
        b'a' + nibble - 10
    })
}

fn from_hex(text: &str) -> Option<Vec<u8>> {
    let nibble = |c: u8| {
        char::from(c)
            .to_digit(16)
            .and_then(|d| u8::try_from(d).ok())
    };
    let (pairs, rest) = text.as_bytes().as_chunks::<2>();
    // The length of a tag, so that a long value takes no memory.
    if !rest.is_empty() || pairs.len() != SHA256_OUTPUT_LEN {
        return None;
    }
    pairs
        .iter()
        .map(|&[high, low]| Some(nibble(high)? << 4 | nibble(low)?))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secret() -> Option<Secret> {
        Secret::new(b"key")
    }

    #[test]
    fn a_signed_request_verifies_within_the_tolerance() {
        let secret = secret().unwrap();
        let header = secret.sign(1_000, b"{}");
        for now in [700, 1_000, 1_300] {
            secret.verify(&header, b"{}", now).unwrap();
        }
        for now in [699, 1_301] {
            assert!(secret.verify(&header, b"{}", now).is_err(), "{now}");
        }
    }

    #[test]
    fn the_tag_is_hmac_sha256_of_time_dot_body() {
        // echo -n '1.body' | openssl dgst -sha256 -hmac key
        let header = secret().unwrap().sign(1, b"body");
        let tag = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, b"key"), b"1.body");
        assert_eq!(
            from_hex(header.strip_prefix("t=1,v1=").unwrap()).unwrap(),
            tag.as_ref()
        );
    }

    #[test]
    fn a_changed_body_time_or_secret_does_not_verify() {
        let secret = secret().unwrap();
        let header = secret.sign(1_000, b"{}");
        assert!(secret.verify(&header, b"{ }", 1_000).is_err());
        assert!(
            secret
                .verify(&header.replace("t=1000", "t=1001"), b"{}", 1_000)
                .is_err()
        );
        let other = Secret::new(b"other").unwrap();
        assert!(other.verify(&header, b"{}", 1_000).is_err());
    }

    #[test]
    fn any_of_several_tags_may_match() {
        let old = Secret::new(b"old").unwrap().sign(1_000, b"{}");
        let new = secret().unwrap().sign(1_000, b"{}");
        let both = format!("{old},{}", new.strip_prefix("t=1000,").unwrap());
        secret().unwrap().verify(&both, b"{}", 1_000).unwrap();
    }

    #[test]
    fn a_malformed_header_is_refused() {
        let secret = secret().unwrap();
        let good = secret.sign(1_000, b"{}");
        let tag = good.strip_prefix("t=1000,").unwrap();
        for header in [
            "",
            "t=1000",
            tag,
            "t=1000,v1=",
            "t=1000,v1=abc",
            "t=1000,v1=zz",
            &format!("{good}00"),
            &good[..good.len() - 2],
            &format!("t=+1000,{tag}"),
            &format!("t=1000,t=1000,{tag}"),
            &format!("{good},v2=00"),
            &format!("t=1000,{tag},{tag},{tag},{tag},{tag}"),
        ] {
            let error = secret.verify(header, b"{}", 1_000).unwrap_err();
            assert_eq!(
                error.error_class().name(),
                "KRISHIV_WEBHOOK_SIGNATURE_INVALID",
                "{header}"
            );
        }
    }

    #[test]
    fn an_empty_secret_is_refused_and_a_secret_is_not_printed() {
        assert!(Secret::new(b"").is_none());
        assert_eq!(format!("{:?}", secret().unwrap()), "Secret(..)");
    }
}
