// SPDX-License-Identifier: Apache-2.0
//! The read-only request header (ON-E1): a caller that sends
//! `x-krishiv-read-only: true` gets a session that only reads. Any caller may ask for less than
//! its role allows, so the header needs no trust decision; it is read per RPC beside the act-as
//! metadata ([`super::act_as`]).
//!
//! - The value must be exactly `true`. Any other value, a value that is not text, or the header
//!   twice is unreadable and refused, never read as "writable" (fail closed, as act-as).
//! - No header: the session is the caller's ordinary one.

use krishiv_common::error::{KrishivError, KrishivMcpStatementNotAllowed};
use krishiv_session::{Session, StatementClass};
use tonic::codegen::http::HeaderMap;

use super::Check;

/// The header that asks for a read-only session.
pub(crate) const READ_ONLY: &str = "x-krishiv-read-only";

/// The header's one accepted value.
const TRUE: &[u8] = b"true";

/// Whether `headers` ask for a read-only session: `Ok(false)` without the header, `Ok(true)` for
/// exactly one `true`, `Err(())` for anything else (another value, not text, two entries).
pub(super) fn asks(headers: &HeaderMap) -> Result<bool, ()> {
    let mut values = headers.get_all(READ_ONLY).iter();
    match (values.next(), values.next()) {
        (None, _) => Ok(false),
        (Some(value), None) if value.as_bytes() == TRUE => Ok(true),
        _ => Err(()),
    }
}

/// Whether a read-only `session` may run a request of class `check` (ON-E1): a plan (its
/// statements are refused by the session itself unless they read) and the requests on the session's
/// own bookkeeping pass; a write, a side effect, client code and any privilege check are refused
/// with `KRISHIV_MCP_STATEMENT_NOT_ALLOWED`, before the policy is asked. A writable session passes.
///
/// # Errors
/// `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` naming the class refused.
pub(crate) fn allows(check: &Check, session: &Session) -> Result<(), KrishivError> {
    if !session.is_read_only() {
        return Ok(());
    }
    let class = match check {
        Check::Plan | Check::OwnSession | Check::Unsupported(_) => return Ok(()),
        Check::Write => StatementClass::Write,
        Check::SideEffect => StatementClass::Session,
        Check::Privilege { class, .. } => *class,
    };
    Err(KrishivMcpStatementNotAllowed {
        statement_class: class.name().to_owned(),
    }
    .into())
}

#[cfg(test)]
mod tests {
    use tonic::codegen::http::{HeaderMap, HeaderValue};

    use super::{READ_ONLY, asks};

    fn headers(values: &[&[u8]]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for v in values {
            if let Ok(value) = HeaderValue::from_bytes(v) {
                map.append(READ_ONLY, value);
            }
        }
        map
    }

    #[test]
    fn no_header_is_an_ordinary_session() {
        assert_eq!(asks(&HeaderMap::new()), Ok(false));
    }

    #[test]
    fn exactly_true_asks_for_read_only() {
        assert_eq!(asks(&headers(&[b"true"])), Ok(true));
    }

    #[test]
    fn any_other_value_or_a_repeat_is_refused() {
        for bad in [
            &[&b"false"[..]][..],
            &[b"TRUE"],
            &[b" true"],
            &[b"1"],
            &[b""],
            &[b"tru\xe9"],
            &[b"true", b"true"],
        ] {
            assert_eq!(asks(&headers(bad)), Err(()), "{bad:?}");
        }
    }
}
