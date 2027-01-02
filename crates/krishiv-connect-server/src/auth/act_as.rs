// SPDX-License-Identifier: Apache-2.0
//! Trusted impersonation on the Connect listener (P3-T061 I2/I3, design
//! `design/P3-T061-impersonation-jwt-hardening.md` §4, amendment A12): the act-as metadata of
//! one RPC, read from its headers before the body is decoded, and handed to the server's
//! [`ServerAuth`].
//!
//! - **Only explicit metadata asks** (security review requirement 1): `x-krishiv-act-as-user`
//!   names the end user, `x-krishiv-act-as-groups` (comma separated) and
//!   `x-krishiv-act-as-tenant` go with it, each value URL-encoded; `x-krishiv-act-as-token`
//!   carries a signed assertion instead. A request with none of them acts for its caller.
//!   `UserContext.user_id` never asks: it stays the unverified client claim (ADR 0046 §5).
//! - **Never ignored** (§4.2 rule 1): metadata that cannot be read (twice the same header, not
//!   text, a bad `%` escape, groups or a tenant without a user) is refused like any other
//!   refusal (`KRISHIV_AUTH_IMPERSONATION_DENIED`, 42501, one audit record), and so is
//!   act-as on a server without authentication or without an impersonating authenticator.
//! - **Per RPC** (requirement 4): the layer runs on every RPC, so a service whose `expires`
//!   passed, or an assertion past its lifetime, stops acting at its next call.
//! - The peer is the connection's own TCP peer (`PeerInfo`, requirement 2), never a header.
//!   **Plain act-as trusts a loopback peer**, so behind a TLS-terminating proxy on the same
//!   host every client is loopback and anyone holding the service's token could act for its
//!   users from the network: such a deployment needs client certificates (mTLS) or signed
//!   assertions (`krishiv.auth.impersonation.signedAssertion`).
//! - **Plain metadata beside an assertion** goes to the server as an [`ActAsHint`]: a part
//!   that disagrees with the assertion is refused there, as one audited decision (requirement
//!   5); only the [`ActAs`] and [`Authenticated`] the server returns are used afterwards
//!   (requirement 6), so the end user's role is the capped one.
//! - `x-krishiv-act-as-actor` and `x-krishiv-token-id` are a confirmed program's metadata
//!   (MCP-E3): any other caller that sends one is refused.
//! - `x-krishiv-pipeline-run` names the pipeline run a `StartRun` starts. It counts only beside act-as metadata, from
//!   a caller that may act for that user, and on the Spark Connect surface; anywhere else it is refused. Only a
//!   `StartRun` reads it.
//! - A name, group or tenant with leading or trailing whitespace is unreadable (` eng` after a
//!   comma is not `eng`), and so is a `%` escape that is not two hex digits.

use std::net::SocketAddr;

use krishiv_common::error::KrishivError;
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_session::auth::{
    ActAs, ActAsHint, Authenticated, Denial, ServerAuth, Surface, is_name,
};
use tonic::codegen::http::HeaderMap;

/// The end user's name (plain act-as).
pub const ACT_AS_USER: &str = "x-krishiv-act-as-user";
/// The end user's groups, comma separated (plain act-as; compared as a set).
pub const ACT_AS_GROUPS: &str = "x-krishiv-act-as-groups";
/// The end user's tenant (plain act-as).
pub const ACT_AS_TENANT: &str = "x-krishiv-act-as-tenant";
/// A signed act-as assertion (`krishiv.auth.impersonation.signedAssertion`).
pub const ACT_AS_TOKEN: &str = "x-krishiv-act-as-token";
/// The agent the end user acts through (a confirmed program's metadata; refused from any other
/// caller).
pub(super) const ACT_AS_ACTOR: &str = "x-krishiv-act-as-actor";
/// The id (`jti`) of the platform token the program holds for the end user (a confirmed
/// program's metadata; refused from any other caller).
pub(super) const TOKEN_ID: &str = "x-krishiv-token-id";

/// The run a `StartRun` starts, equal to the request id in the session's `krishiv.pipelines.requestId`. The run then
/// names itself to the catalogs it calls for the user.
pub const PIPELINE_RUN: &str = "x-krishiv-pipeline-run";

const HEADERS: [&str; 7] = [
    ACT_AS_USER,
    ACT_AS_GROUPS,
    ACT_AS_TENANT,
    ACT_AS_TOKEN,
    ACT_AS_ACTOR,
    TOKEN_ID,
    PIPELINE_RUN,
];

/// Whether `headers` carry any act-as metadata.
pub(super) fn asks(headers: &HeaderMap) -> bool {
    HEADERS.iter().any(|h| headers.contains_key(*h))
}

/// The act-as metadata of one request, decoded.
#[derive(Debug, Default, PartialEq, Eq)]
struct Metadata {
    user: Option<String>,
    groups: Option<Vec<String>>,
    tenant: Option<String>,
    token: Option<String>,
    actor: Option<String>,
    token_id: Option<String>,
    pipeline_run: Option<String>,
}

impl Metadata {
    /// Reads `headers`; `None` when any act-as header cannot be read.
    fn read(headers: &HeaderMap) -> Option<Self> {
        let groups = match one(headers, ACT_AS_GROUPS)? {
            None => None,
            // `x-krishiv-act-as-groups=` with nothing after it: no groups.
            Some("") => Some(Vec::new()),
            Some(text) => Some(
                text.split(',')
                    .map(percent_decode)
                    .collect::<Option<Vec<_>>>()?,
            ),
        };
        let metadata = Self {
            user: decoded(headers, ACT_AS_USER)?,
            groups,
            tenant: decoded(headers, ACT_AS_TENANT)?,
            // A compact JWS is base64url and dots: no escapes to undo.
            token: one(headers, ACT_AS_TOKEN)?.map(str::to_owned),
            actor: decoded(headers, ACT_AS_ACTOR)?,
            token_id: decoded(headers, TOKEN_ID)?,
            pipeline_run: decoded(headers, PIPELINE_RUN)?,
        };
        let padded = |v: &String| v.trim() != v.as_str();
        let any_padded = metadata.user.iter().any(padded)
            || metadata.tenant.iter().any(padded)
            || metadata.actor.iter().any(padded)
            || metadata.token_id.iter().any(padded)
            || metadata.pipeline_run.iter().any(padded)
            || metadata.groups.iter().flatten().any(padded);
        (!any_padded).then_some(metadata)
    }

    /// The plain part, for the server to compare with an assertion.
    fn hint(&self) -> ActAsHint {
        let mut hint = ActAsHint::new();
        if let Some(user) = &self.user {
            hint = hint.with_user(user.clone());
        }
        if let Some(groups) = &self.groups {
            hint = hint.with_groups(groups.clone());
        }
        if let Some(tenant) = &self.tenant {
            hint = hint.with_tenant(tenant.clone());
        }
        hint
    }
}

/// The value of header `name`: `Some(None)` when absent, `None` when it is present twice or is
/// not visible ASCII.
fn one<'h>(headers: &'h HeaderMap, name: &str) -> Option<Option<&'h str>> {
    let mut values = headers.get_all(name).iter();
    match (values.next(), values.next()) {
        (None, _) => Some(None),
        (Some(value), None) => value.to_str().ok().map(Some),
        (Some(_), Some(_)) => None,
    }
}

/// [`one`], URL-decoded.
fn decoded(headers: &HeaderMap, name: &str) -> Option<Option<String>> {
    match one(headers, name)? {
        None => Some(None),
        Some(text) => percent_decode(text).map(Some),
    }
}

/// `%XX` escapes undone; `None` for a broken escape or bytes that are not UTF-8. `+` stays a
/// plus sign (these are not form values).
fn percent_decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while let Some(&b) = bytes.get(i) {
        if b == b'%' {
            let hex = bytes.get(i + 1..i + 3)?;
            // `from_str_radix` would also take a sign (`%+A`).
            if !hex.iter().all(u8::is_ascii_hexdigit) {
                return None;
            }
            let hex = std::str::from_utf8(hex).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(b);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Who the request acts for: `caller` itself without act-as metadata, else the end user
/// `server` allows (module docs). The audit records name `surface`, the request's service
/// (P3-T101 §3.1: act-as on Flight SQL names `flight-sql`).
///
/// # Errors
/// `KRISHIV_AUTH_IMPERSONATION_DENIED` (42501) for every refusal, the reason in the audit
/// record only.
pub(super) async fn resolve(
    server: &ServerAuth,
    headers: &HeaderMap,
    peer: SocketAddr,
    caller: Authenticated,
    surface: Surface,
) -> Result<Authenticated, KrishivError> {
    if !asks(headers) {
        return Ok(caller);
    }
    let Some(metadata) = Metadata::read(headers) else {
        return Err(server.refuse_impersonation(&caller, surface, peer, Denial::Malformed));
    };
    // Only a confirmed program names an actor or a token id: refused here, never dropped.
    if metadata.actor.is_some() || metadata.token_id.is_some() {
        return Err(server.refuse_impersonation(&caller, surface, peer, Denial::Malformed));
    }
    // No other surface starts pipeline runs.
    if metadata.pipeline_run.is_some() && surface != Surface::Connect {
        return Err(server.refuse_impersonation(&caller, surface, peer, Denial::Malformed));
    }
    if let Some(token) = &metadata.token {
        let (_, end_user) = server
            .impersonate_signed(&caller, surface, peer, token, &metadata.hint())
            .await?;
        return name_run(
            server,
            peer,
            &caller,
            surface,
            end_user,
            metadata.pipeline_run,
        );
    }
    // Groups, a tenant or a run name no one without a user.
    let Some(user) = metadata.user else {
        return Err(server.refuse_impersonation(&caller, surface, peer, Denial::Malformed));
    };
    let mut act_as = ActAs::new(user).with_groups(metadata.groups.unwrap_or_default());
    if let Some(tenant) = metadata.tenant {
        act_as = act_as.with_tenant(tenant);
    }
    let end_user = server.impersonate(&caller, surface, peer, &act_as)?;
    name_run(
        server,
        peer,
        &caller,
        surface,
        end_user,
        metadata.pipeline_run,
    )
}

/// `end_user` for a request that starts the run `run`. Everyone may act as themselves, so only someone who acts for
/// another names a run.
fn name_run(
    server: &ServerAuth,
    peer: SocketAddr,
    caller: &Authenticated,
    surface: Surface,
    end_user: Authenticated,
    run: Option<String>,
) -> Result<Authenticated, KrishivError> {
    let for_another = end_user.principal.delegated_by.as_ref() == Some(&caller.principal.name);
    if run.is_some() && !for_another {
        return Err(server.refuse_impersonation(caller, surface, peer, Denial::Malformed));
    }
    Ok(end_user.with_pipeline_run(run))
}

/// The person and agent a confirmed program names (design F4): user, actor and token id are all
/// required, and groups, tenant and a signed token are refused, because the platform answers them. A pipeline run is
/// refused too: a program starts none.
///
/// The result is only the *requested* identity. It has no role, so it opens nothing until the
/// session-open check has answered who the person is.
pub(super) fn named(
    server: &ServerAuth,
    headers: &HeaderMap,
    peer: SocketAddr,
    caller: Authenticated,
    surface: Surface,
) -> Result<Authenticated, KrishivError> {
    let requested = Metadata::read(headers).and_then(|metadata| match metadata {
        Metadata {
            user: Some(user),
            actor: Some(actor),
            token_id: Some(token_id),
            groups: None,
            tenant: None,
            token: None,
            pipeline_run: None,
        } if [&user, &actor, &token_id].into_iter().all(|v| is_name(v)) => {
            Some((user, actor, token_id))
        }
        _ => None,
    });
    let Some((user, actor, token_id)) = requested else {
        return Err(server.refuse_impersonation(&caller, surface, peer, Denial::Malformed));
    };
    let mut principal = Principal::new(user, PrincipalKind::User).with_actor(actor);
    principal.delegated_by = Some(caller.principal.name.clone());
    // `Authenticated` is non-exhaustive, so the fields are set in place of an update expression.
    let mut named = caller;
    named.principal = principal;
    named.role = None;
    named.token_id = Some(token_id);
    Ok(named)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::codegen::http::HeaderValue;

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.append(*k, HeaderValue::from_static(v));
        }
        h
    }

    #[test]
    fn percent_escapes_are_undone() {
        assert_eq!(percent_decode("a%2Cb%20c+d").as_deref(), Some("a,b c+d"));
        assert_eq!(percent_decode("%C3%A9").as_deref(), Some("é"));
        assert_eq!(percent_decode("%2"), None);
        assert_eq!(percent_decode("%zz"), None);
        assert_eq!(percent_decode("%FF"), None);
        assert_eq!(percent_decode("%+A"), None);
    }

    #[test]
    fn metadata_reads_user_groups_and_tenant() {
        let h = headers(&[
            (ACT_AS_USER, "alice"),
            (ACT_AS_GROUPS, "eng,data%2Cteam"),
            (ACT_AS_TENANT, "acme"),
        ]);
        assert!(asks(&h));
        assert_eq!(
            Metadata::read(&h),
            Some(Metadata {
                user: Some("alice".to_owned()),
                groups: Some(vec!["eng".to_owned(), "data,team".to_owned()]),
                tenant: Some("acme".to_owned()),
                token: None,
                actor: None,
                token_id: None,
                pipeline_run: None,
            })
        );
    }

    #[test]
    fn an_actor_or_a_token_id_alone_asks_and_is_read() {
        for (name, padded) in [
            (ACT_AS_ACTOR, "bot%20"),
            (TOKEN_ID, "%20id"),
            (PIPELINE_RUN, "run-1%20"),
        ] {
            assert!(asks(&headers(&[(name, "x")])));
            assert_eq!(Metadata::read(&headers(&[(name, padded)])), None);
        }
        let both = Metadata::read(&headers(&[(ACT_AS_ACTOR, "bot%2C1"), (TOKEN_ID, "j-1")]));
        assert_eq!(
            both,
            Some(Metadata {
                actor: Some("bot,1".to_owned()),
                token_id: Some("j-1".to_owned()),
                ..Metadata::default()
            })
        );
    }

    #[test]
    fn a_repeated_or_broken_header_is_unreadable() {
        let twice = headers(&[(ACT_AS_USER, "alice"), (ACT_AS_USER, "bob")]);
        assert_eq!(Metadata::read(&twice), None);
        let broken = headers(&[(ACT_AS_USER, "al%ice")]);
        assert_eq!(Metadata::read(&broken), None);
    }

    #[test]
    fn no_metadata_asks_nothing() {
        assert!(!asks(&headers(&[("authorization", "Bearer x")])));
    }

    #[test]
    fn whitespace_around_a_value_is_unreadable() {
        for (k, v) in [
            (ACT_AS_GROUPS, "eng, data"),
            (ACT_AS_USER, "alice%20"),
            (ACT_AS_TENANT, " acme"),
        ] {
            let mut h = headers(&[(ACT_AS_USER, "alice")]);
            h.insert(k, HeaderValue::from_static(v));
            assert_eq!(Metadata::read(&h), None, "{k}: {v}");
        }
    }

    #[test]
    fn the_plain_part_is_the_hint() {
        let h = headers(&[
            (ACT_AS_USER, "alice"),
            (ACT_AS_GROUPS, "eng"),
            (ACT_AS_TENANT, "acme"),
            (ACT_AS_TOKEN, "a.b.c"),
        ]);
        let metadata = Metadata::read(&h).expect("readable");
        assert_eq!(metadata.token.as_deref(), Some("a.b.c"));
        assert_eq!(
            metadata.hint(),
            ActAsHint::new()
                .with_user("alice")
                .with_groups(vec!["eng".to_owned()])
                .with_tenant("acme")
        );
        assert_eq!(
            Metadata::read(&headers(&[(ACT_AS_TOKEN, "a.b.c")]))
                .expect("readable")
                .hint(),
            ActAsHint::new()
        );
    }
}
