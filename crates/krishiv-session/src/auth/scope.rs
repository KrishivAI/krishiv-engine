// SPDX-License-Identifier: Apache-2.0
//! The surface a login token was made for (`krishiv.auth.oidc.scopeCheck`).
//!
//! An issuer that hands out tokens for one surface names it in the token's `scope` claim: the
//! words `connect`, `flight_sql`, `endpoints` and `gateway`. A token that carries any of them is
//! for those surfaces only: `flight_sql` for Arrow Flight SQL, `connect` for everything else this
//! server listens on. `endpoints` and `gateway` name other servers, so a token that holds only
//! these is for nothing here. A token without `scope`, or with none of the four words, is not
//! restricted: identity providers put words of their own there (`openid`, `profile`).
//!
//! The words are compared exactly and only the `scope` claim is read, not `scp`.

#[cfg(feature = "oidc")]
use std::collections::HashMap;
#[cfg(feature = "oidc")]
use std::hash::{BuildHasher, RandomState};
#[cfg(feature = "oidc")]
use std::sync::{Mutex, PoisonError};
#[cfg(feature = "oidc")]
use std::time::{Duration, Instant};

#[cfg(feature = "oidc")]
use super::{Credentials, Surface};

/// What happens to a token whose `scope` names other surfaces than the one it is used on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum ScopeCheck {
    /// The scope is not looked at.
    Off,
    /// The token is accepted, and an audit record says that `enforce` would refuse it.
    #[default]
    Log,
    /// The token is refused, with an audit record.
    Enforce,
}

impl ScopeCheck {
    /// The configuration spelling: `off`, `log` or `enforce`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Log => "log",
            Self::Enforce => "enforce",
        }
    }

    /// Parses the configuration spelling, ignoring ASCII case.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        [Self::Off, Self::Log, Self::Enforce]
            .into_iter()
            .find(|m| m.as_str().eq_ignore_ascii_case(s))
    }
}

/// The scope words that name a surface.
#[cfg(feature = "oidc")]
const SURFACE_WORDS: [&str; 4] = ["connect", "flight_sql", "endpoints", "gateway"];

/// Whether a token with this `scope` claim may be used on `surface`.
#[cfg(feature = "oidc")]
fn covers(scope: Option<&str>, surface: Surface) -> bool {
    let words = || scope.unwrap_or_default().split_ascii_whitespace();
    let wanted = match surface {
        Surface::FlightSql => "flight_sql",
        _ => "connect",
    };
    !words().any(|w| SURFACE_WORDS.contains(&w)) || words().any(|w| w == wanted)
}

/// One audit record per token in this time.
#[cfg(feature = "oidc")]
const RECORD_EVERY: Duration = Duration::from_mins(1);
/// Most tokens remembered for [`RECORD_EVERY`]; past it a new token gets no record until an old
/// one is forgotten (its refusal is still counted).
#[cfg(feature = "oidc")]
const MAX_REMEMBERED: usize = 1024;

/// Applies [`ScopeCheck`] to verified tokens.
#[cfg(feature = "oidc")]
#[derive(Debug)]
pub(super) struct ScopeGuard {
    mode: ScopeCheck,
    /// When each token was last recorded, by a keyed hash of it (never the token).
    recorded: Mutex<HashMap<u64, Instant>>,
    hasher: RandomState,
}

#[cfg(feature = "oidc")]
impl ScopeGuard {
    pub(super) fn new(mode: ScopeCheck) -> Self {
        Self {
            mode,
            recorded: Mutex::new(HashMap::new()),
            hasher: RandomState::new(),
        }
    }

    /// Whether `token`, which names `principal` and carries `scope`, is accepted on the surface
    /// of `credentials`. A mismatch is recorded in both `log` and `enforce`.
    pub(super) fn admits(
        &self,
        credentials: &Credentials<'_>,
        token: &str,
        principal: &str,
        token_id: Option<&str>,
        scope: Option<&str>,
        now: Instant,
    ) -> bool {
        if self.mode == ScopeCheck::Off || covers(scope, credentials.surface) {
            return true;
        }
        let refused = self.mode == ScopeCheck::Enforce;
        if self.should_record(token, now) {
            tracing::info!(
                target: "krishiv::audit",
                listener = credentials.surface.as_str(),
                principal = %principal,
                jti = token_id,
                remote_addr = %credentials.peer,
                decision = if refused { "refused" } else { "would refuse" },
                reason_code = "token_scope",
                "token scope"
            );
        }
        !refused
    }

    /// Whether `token` has had no record in the last [`RECORD_EVERY`]; remembers it if so.
    fn should_record(&self, token: &str, now: Instant) -> bool {
        let key = self.hasher.hash_one(token);
        let mut recorded = self.recorded.lock().unwrap_or_else(PoisonError::into_inner);
        let fresh = |at: &Instant| now.saturating_duration_since(*at) < RECORD_EVERY;
        if recorded.get(&key).is_some_and(fresh) {
            return false;
        }
        if recorded.len() >= MAX_REMEMBERED {
            recorded.retain(|_, at| fresh(at));
            if recorded.len() >= MAX_REMEMBERED {
                return false;
            }
        }
        recorded.insert(key, now);
        true
    }
}

#[cfg(all(test, feature = "oidc"))]
mod tests {
    use super::*;

    #[test]
    fn a_scope_that_names_a_surface_is_for_that_surface_only() {
        let every = Surface::ALL.into_iter().chain([Surface::Statement]);
        for surface in every {
            let flight = surface == Surface::FlightSql;
            for free in [
                None,
                Some(""),
                Some("openid profile"),
                Some("Connect x-connect"),
            ] {
                assert!(covers(free, surface), "{free:?} on {surface:?}");
            }
            assert_eq!(covers(Some("openid connect"), surface), !flight);
            assert_eq!(covers(Some("flight_sql"), surface), flight);
            assert!(covers(Some("connect  flight_sql"), surface));
            assert!(!covers(Some("gateway"), surface));
            assert!(!covers(Some("endpoints openid"), surface));
        }
    }

    #[test]
    fn a_token_is_recorded_once_a_minute_and_the_memory_is_bounded() {
        let guard = ScopeGuard::new(ScopeCheck::Log);
        let start = Instant::now();
        assert!(guard.should_record("a", start));
        assert!(!guard.should_record("a", start + Duration::from_secs(59)));
        assert!(guard.should_record("a", start + Duration::from_mins(1)));
        let later = start + Duration::from_mins(5);
        for i in 0..MAX_REMEMBERED {
            assert!(guard.should_record(&format!("t{i}"), later));
        }
        assert!(!guard.should_record("one more", later));
        assert!(guard.should_record("one more", later + RECORD_EVERY));
    }

    #[test]
    fn the_modes_parse_as_they_print() {
        for mode in [ScopeCheck::Off, ScopeCheck::Log, ScopeCheck::Enforce] {
            assert_eq!(ScopeCheck::parse(mode.as_str()), Some(mode));
        }
        assert_eq!(ScopeCheck::parse("ENFORCE"), Some(ScopeCheck::Enforce));
        assert_eq!(ScopeCheck::parse("on"), None);
        assert_eq!(ScopeCheck::default(), ScopeCheck::Log);
    }
}
