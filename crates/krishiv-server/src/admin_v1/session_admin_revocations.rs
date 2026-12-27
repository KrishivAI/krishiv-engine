// SPDX-License-Identifier: Apache-2.0
//! The revocation RPCs of [`SessionAdmin`] (HTTP-E24): refusing tokens and principals before they expire, lifting
//! an entry, and listing the entries. They work on the one list of this process, which `/mcp`, Spark Connect,
//! Flight SQL and the HTTP surfaces all check.

use std::time::{SystemTime, UNIX_EPOCH};

use krishiv_session::auth::{Revoke, RevokeError, RevokedEntry, RevokedKind, ServerAuth};
use krishiv_session::{CancelReason, Privilege};

use super::page::Page;
use super::session_admin::{SessionAdmin, Who, timestamp};
use super::{
    AdminError, AdminResult, Call, ErrorKind, LiftRevocationRequest, LiftRevocationResponse,
    ListRevocationsRequest, ListRevocationsResponse, Revocation, RevokeCredentialsRequest,
    RevokeCredentialsResponse,
};

/// The most token ids and principals one call names.
const MAX_NAMES: usize = 1000;

/// `token_ids` and `principals` as one list; a call that names nothing, or too much, is refused.
fn named<'a>(token_ids: &'a [String], principals: &'a [String]) -> AdminResult<Vec<Revoke<'a>>> {
    let count = token_ids.len().saturating_add(principals.len());
    if count == 0 {
        return Err(AdminError::invalid_argument(
            "give at least one entry in `token_ids` or `principals`",
        ));
    }
    if count > MAX_NAMES {
        return Err(AdminError::invalid_argument(format!(
            "one call takes at most {MAX_NAMES} token ids and principals"
        )));
    }
    let tokens = token_ids.iter().map(|id| Revoke::Token(id));
    let principals = principals.iter().map(|name| Revoke::Principal(name));
    Ok(tokens.chain(principals).collect())
}

/// `until` in whole Unix seconds, rounded up; one that is not in the future is refused.
fn end_of(until: &prost_types::Timestamp) -> AdminResult<u64> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    let seconds = until.seconds.saturating_add(i64::from(until.nanos > 0));
    match u64::try_from(seconds) {
        Ok(end) if end > now => Ok(end),
        _ => Err(AdminError::invalid_argument(
            "`until` must be in the future",
        )),
    }
}

/// A failure of the list as the admin API answers it.
fn list_error(error: &RevokeError) -> AdminError {
    match error {
        RevokeError::Name(_) => AdminError::invalid_argument(error.to_string()),
        RevokeError::Full => AdminError::new(
            ErrorKind::FailedPrecondition,
            "KRISHIV_ADMIN_PRECONDITION_FAILED",
            "55000",
            error.to_string(),
        ),
        // Active in memory only, or not lifted: the caller has to know, so neither is a success.
        _ => AdminError::internal(error.to_string()),
    }
}

/// What an action record names: ids and names, never a token.
fn target(token_ids: &[String], principals: &[String]) -> String {
    format!("token_ids={token_ids:?} principals={principals:?}")
}

/// The place of an entry in the listing: token ids first, then principals, each by name.
fn place(entry: &RevokedEntry) -> i64 {
    match entry.kind {
        RevokedKind::Token => 0,
        RevokedKind::Principal => 1,
    }
}

fn time(seconds: u64) -> prost_types::Timestamp {
    timestamp(i64::try_from(seconds).map_or(i64::MAX, |s| s.saturating_mul(1000)))
}

impl SessionAdmin {
    /// The authentication of this server; without it there is no credential to revoke.
    fn credentials(&self, rpc: &str) -> AdminResult<&ServerAuth> {
        self.auth.as_deref().ok_or_else(|| {
            AdminError::new(
                ErrorKind::FailedPrecondition,
                "KRISHIV_UNSUPPORTED_FEATURE",
                "0A000",
                format!(
                    "{rpc} is not available on this server: it has no authentication configured."
                ),
            )
        })
    }

    pub(super) fn do_revoke_credentials(
        &self,
        call: &Call,
        request: &RevokeCredentialsRequest,
    ) -> AdminResult<RevokeCredentialsResponse> {
        const RPC: &str = "RevokeCredentials";
        let who = Who::of(call);
        self.require(call, who.manage, Privilege::Manage, RPC, "cluster")?;
        let target = target(&request.token_ids, &request.principals);
        let outcome = self.revoke(&who, request);
        match &outcome {
            Ok(_) => self.log(call, RPC, &target, false, "ok", ""),
            Err(e) => self.log(call, RPC, &target, false, "failed", &e.error_class),
        }
        outcome
    }

    fn revoke(
        &self,
        who: &Who,
        request: &RevokeCredentialsRequest,
    ) -> AdminResult<RevokeCredentialsResponse> {
        let auth = self.credentials("RevokeCredentials")?;
        let what = named(&request.token_ids, &request.principals)?;
        // An administrator who locks themselves out cannot lift the entry again.
        let own = |name: &String| {
            *name == who.principal.name || who.principal.delegated_by.as_ref() == Some(name)
        };
        if request.principals.iter().any(own) {
            return Err(AdminError::invalid_argument(
                "a caller cannot revoke its own principal: another administrator has to",
            ));
        }
        if request.end_live_work && request.principals.is_empty() {
            return Err(AdminError::invalid_argument(
                "`end_live_work` ends the sessions of `principals`: a session does not record the token that opened it",
            ));
        }
        let until = request.until.as_ref().map(end_of).transpose()?;
        let saved = auth.revoke(&what, until);
        // A revocation that is active but not saved still ends the work it was asked to end.
        let (sessions_ended, queries_cancelled) = match &saved {
            Ok(()) | Err(RevokeError::NotSaved(_)) if request.end_live_work => {
                self.end_sessions_of(&request.principals)
            }
            _ => (0, 0),
        };
        saved.map_err(|e| list_error(&e))?;
        Ok(RevokeCredentialsResponse {
            revoked_count: i32::try_from(what.len()).unwrap_or(i32::MAX),
            sessions_ended,
            queries_cancelled,
        })
    }

    /// Ends the open sessions of `principals`, and those they opened for somebody else, as `KillSession` does; how
    /// many sessions and queries that ended.
    fn end_sessions_of(&self, principals: &[String]) -> (i64, i64) {
        let named = |name: &String| principals.contains(name);
        let (mut sessions, mut queries) = (0_i64, 0_i64);
        for session in self.runtime().session_infos() {
            let theirs =
                named(&session.principal) || session.delegated_by.as_ref().is_some_and(named);
            if session.state != "active" || !theirs {
                continue;
            }
            if let Some(cancelled) = self
                .runtime()
                .kill_session(&session.session_id, CancelReason::Admin)
            {
                sessions = sessions.saturating_add(1);
                queries = queries.saturating_add(i64::try_from(cancelled).unwrap_or(i64::MAX));
            }
        }
        (sessions, queries)
    }

    pub(super) fn do_lift_revocation(
        &self,
        call: &Call,
        request: &LiftRevocationRequest,
    ) -> AdminResult<LiftRevocationResponse> {
        const RPC: &str = "LiftRevocation";
        let who = Who::of(call);
        self.require(call, who.manage, Privilege::Manage, RPC, "cluster")?;
        let target = target(&request.token_ids, &request.principals);
        let outcome = self.credentials(RPC).and_then(|auth| {
            let what = named(&request.token_ids, &request.principals)?;
            auth.lift(&what).map_err(|e| list_error(&e))
        });
        match &outcome {
            Ok(_) => self.log(call, RPC, &target, false, "ok", ""),
            Err(e) => self.log(call, RPC, &target, false, "failed", &e.error_class),
        }
        Ok(LiftRevocationResponse {
            lifted_count: i32::try_from(outcome?).unwrap_or(i32::MAX),
        })
    }

    pub(super) fn do_list_revocations(
        &self,
        call: &Call,
        request: &ListRevocationsRequest,
    ) -> AdminResult<ListRevocationsResponse> {
        const RPC: &str = "ListRevocations";
        let who = Who::of(call);
        self.require(call, who.monitor, Privilege::Monitor, RPC, "system")?;
        let auth = self.credentials(RPC)?;
        let page = Page::parse(request.page_size, &request.page_token, "")?;
        let after = page.after.as_ref().map(|(kind, name)| {
            let kind = if *kind == 0 {
                RevokedKind::Token
            } else {
                RevokedKind::Principal
            };
            (kind, name.as_str())
        });
        // One more than the page, so the last page has no token.
        let mut entries = auth.revocations(after, page.size.saturating_add(1));
        let more = entries.len() > page.size;
        entries.truncate(page.size);
        let next_page_token = match entries.last() {
            Some(last) if more => Page::token((place(last), &last.name), ""),
            _ => String::new(),
        };
        let revocations = entries
            .into_iter()
            .map(|entry| Revocation {
                kind: match entry.kind {
                    RevokedKind::Token => "token_id",
                    RevokedKind::Principal => "principal",
                }
                .to_owned(),
                name: entry.name,
                revoked: Some(time(entry.revoked_at)),
                until: entry.until.map(time),
            })
            .collect();
        Ok(ListRevocationsResponse {
            revocations,
            next_page_token,
        })
    }
}
