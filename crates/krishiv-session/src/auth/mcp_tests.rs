// SPDX-License-Identifier: Apache-2.0
//! Tests of the token check of the MCP HTTP endpoint ([`super::mcp`]).

use std::sync::Arc;
use std::time::Instant;

use serde_json::{Value, json};

use super::Role;
use super::jose::parse_jwks;
use super::mcp::{LocalIssuer, McpCaller, McpIssuer, McpTokens, McpVerified, MisusedToken};
use super::oidc::unix_now;
use super::oidc_tests::{
    AUDIENCE, ISSUER, Source, ec_jwk, es256, jwks, rs_header, rs256, rsa, rsa_jwk, rsa_other,
    server, settings, token,
};

pub(super) const MCP: &str = "krishiv:engine:test:mcp";
pub(super) const LOCAL: &str = "https://engine.example.test/";

fn local() -> LocalIssuer {
    LocalIssuer {
        url: LOCAL.to_string(),
        keys: parse_jwks(&jwks(&[ec_jwk(super::oidc_tests::ec(), "local")])).unwrap(),
    }
}

/// Both issuers: the OIDC one signs with `rsa()` under `k1`, the local one with `ec()` under `local`.
fn both() -> McpTokens {
    let source = Source::new(vec![Ok(jwks(&[rsa_jwk(rsa(), "k1")]))]);
    let auth = server(&source, &[]);
    let oidc = Arc::clone(auth.oidc().unwrap());
    let roles = settings(&[]).oidc.roles;
    McpTokens::new(MCP.to_string(), 60, Some((oidc, roles)), Some(local())).unwrap()
}

pub(super) fn good(iss: &str, group: &str) -> Value {
    let now = unix_now();
    json!({
        "iss": iss, "sub": "alice", "aud": [MCP], "groups": [group],
        "iat": now, "exp": now + 900, "jti": "t-1",
    })
}

/// `good` with one claim replaced, or removed when `value` is null.
pub(super) fn with(iss: &str, claim: &str, value: Value) -> Value {
    let mut claims = good(iss, "operator");
    let object = claims.as_object_mut().unwrap();
    if value.is_null() {
        object.remove(claim);
    } else {
        object.insert(claim.to_string(), value);
    }
    claims
}

pub(super) fn oidc_token(claims: &Value) -> String {
    token(&rs_header("k1"), claims, rs256(rsa()))
}

fn local_token(claims: &Value) -> String {
    token(
        &json!({"alg": "ES256", "typ": "JWT", "kid": "local"}),
        claims,
        es256,
    )
}

fn check(tokens: &McpTokens, token: &str, certificate: Option<&str>) -> McpVerified {
    tokens.verify(token, certificate, Instant::now(), unix_now(), false)
}

fn accepted(verified: McpVerified) -> McpCaller {
    match verified {
        McpVerified::Ok(caller) => caller,
        other => panic!("expected an accepted token, got {other:?}"),
    }
}

fn reason(verified: McpVerified) -> &'static str {
    match verified {
        McpVerified::Refused(refusal) => refusal.reason,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn a_good_token_of_each_issuer_is_accepted() {
    let tokens = both();
    let caller = accepted(check(&tokens, &oidc_token(&good(ISSUER, "analysts")), None));
    assert_eq!(caller.principal, "alice");
    assert_eq!(caller.role, Role::Operator);
    assert_eq!(caller.token_id, "t-1");
    assert_eq!(caller.issuer, McpIssuer::Oidc);

    let caller = accepted(check(&tokens, &local_token(&good(LOCAL, "operator")), None));
    assert_eq!(caller.principal, "alice");
    assert_eq!(caller.role, Role::Operator);
    assert_eq!(caller.issuer, McpIssuer::Local);
}

#[test]
fn groups_are_read_by_the_rules_of_their_own_issuer() {
    let tokens = both();
    let role = |token: String| accepted(check(&tokens, &token, None)).role;
    // An identity provider's group that is called like a role gives nothing.
    assert_eq!(role(oidc_token(&good(ISSUER, "admin"))), Role::Viewer);
    // The OIDC group lists do not apply to a local token.
    assert_eq!(role(local_token(&good(LOCAL, "analysts"))), Role::Viewer);
    assert_eq!(role(local_token(&good(LOCAL, "viewer"))), Role::Viewer);
    assert_eq!(role(local_token(&good(LOCAL, "admin"))), Role::Admin);
}

#[test]
fn the_audience_must_match_exactly() {
    let tokens = both();
    for aud in [
        json!(AUDIENCE),
        json!("krishiv:engine:test"),
        json!("krishiv:engine:test:mcp:x"),
        json!("KRISHIV:ENGINE:TEST:MCP"),
        json!("krishiv:cmp:test"),
        json!([]),
        Value::Null,
    ] {
        let shown = aud.to_string();
        let oidc = oidc_token(&with(ISSUER, "aud", aud.clone()));
        assert_eq!(reason(check(&tokens, &oidc, None)), "aud", "{shown}");
        let own = local_token(&with(LOCAL, "aud", aud));
        assert_eq!(reason(check(&tokens, &own, None)), "aud", "{shown}");
    }
    for aud in [json!(MCP), json!(["other", MCP])] {
        accepted(check(&tokens, &local_token(&with(LOCAL, "aud", aud)), None));
    }
}

#[test]
fn only_a_signed_token_for_another_audience_names_its_owner() {
    let tokens = both();
    let misused = |token: String| match check(&tokens, &token, None) {
        McpVerified::Refused(refusal) => refusal.misused,
        other => panic!("expected a refusal, got {other:?}"),
    };
    let owner = |token_id: Option<&str>, issuer| {
        Some(MisusedToken {
            principal: Some("alice".to_string()),
            token_id: token_id.map(str::to_string),
            issuer,
        })
    };
    let sql = with(ISSUER, "aud", json!(AUDIENCE));
    assert_eq!(
        misused(oidc_token(&sql)),
        owner(Some("t-1"), McpIssuer::Oidc)
    );
    let mut own = with(LOCAL, "aud", json!("other"));
    assert_eq!(
        misused(local_token(&own)),
        owner(Some("t-1"), McpIssuer::Local)
    );
    // An unusable `jti` never reaches the record.
    own["jti"] = json!("");
    assert_eq!(misused(local_token(&own)), owner(None, McpIssuer::Local));
    // A bad signature proves nothing about whose token it is, and other refusals are not audited.
    let forged = token(&rs_header("k1"), &sql, rs256(rsa_other()));
    assert_eq!(misused(forged), None);
    assert_eq!(misused(local_token(&with(LOCAL, "jti", Value::Null))), None);
}

#[test]
fn iat_and_jti_are_required() {
    let tokens = both();
    for iss in [ISSUER, LOCAL] {
        let sign = if iss == ISSUER {
            oidc_token
        } else {
            local_token
        };
        for iat in [Value::Null, json!("now"), json!(unix_now() + 120)] {
            let shown = iat.to_string();
            let refused = reason(check(&tokens, &sign(&with(iss, "iat", iat)), None));
            assert!(refused.contains("iat"), "{iss} {shown}: {refused}");
        }
        for jti in [Value::Null, json!(""), json!(7), json!("t\n1")] {
            let shown = jti.to_string();
            let refused = reason(check(&tokens, &sign(&with(iss, "jti", jti)), None));
            assert_eq!(refused, "jti", "{iss} {shown}");
        }
    }
}

#[test]
fn a_token_lives_fifteen_minutes_at_most() {
    let tokens = both();
    let now = unix_now();
    let long = with(LOCAL, "exp", json!(now + 960));
    assert_eq!(
        reason(check(&tokens, &local_token(&long), None)),
        "lifetime over 900 s"
    );
    // One second over, with a fixed `iat`.
    let mut claims = good(LOCAL, "operator");
    claims["iat"] = json!(now - 100);
    claims["exp"] = json!(now + 801);
    assert_eq!(
        reason(check(&tokens, &local_token(&claims), None)),
        "lifetime over 900 s"
    );
    claims["exp"] = json!(now + 800);
    accepted(check(&tokens, &local_token(&claims), None));
}

#[test]
fn expired_and_delegated_tokens_are_refused() {
    let tokens = both();
    let now = unix_now();
    let mut claims = good(LOCAL, "operator");
    claims["iat"] = json!(now - 700);
    claims["exp"] = json!(now - 100);
    assert_eq!(
        reason(check(&tokens, &local_token(&claims), None)),
        "expired"
    );
    // Inside the clock skew of 60 s.
    claims["exp"] = json!(now - 20);
    accepted(check(&tokens, &local_token(&claims), None));
    let act = with(LOCAL, "act", json!({"sub": "bob"}));
    assert_eq!(reason(check(&tokens, &local_token(&act), None)), "act");
}

#[test]
fn a_key_never_verifies_the_other_issuers_token() {
    let tokens = both();
    let local_header = json!({"alg": "ES256", "typ": "JWT", "kid": "local"});
    // The local key's id is not in the OIDC key set, so no key is even tried.
    let forged = token(&local_header, &good(ISSUER, "analysts"), es256);
    assert_eq!(reason(check(&tokens, &forged, None)), "keys unavailable");
    let forged = oidc_token(&good(LOCAL, "admin"));
    assert_eq!(reason(check(&tokens, &forged, None)), "signature");
    // The right key id over the wrong key, and an RSA algorithm over the local key id.
    let forged = token(
        &rs_header("k1"),
        &good(ISSUER, "analysts"),
        rs256(rsa_other()),
    );
    assert_eq!(reason(check(&tokens, &forged, None)), "signature");
    let forged = token(&rs_header("local"), &good(LOCAL, "admin"), rs256(rsa()));
    assert_eq!(reason(check(&tokens, &forged, None)), "signature");
    let unknown = json!({"alg": "ES256", "typ": "JWT", "kid": "gone"});
    let forged = token(&unknown, &good(LOCAL, "admin"), es256);
    assert_eq!(reason(check(&tokens, &forged, None)), "signature");
}

#[test]
fn unsigned_and_shared_secret_tokens_are_refused() {
    use aws_lc_rs::signature::KeyPair as _;

    let tokens = both();
    let public = rsa().public_key().as_ref().to_vec();
    let hmac = |message: &[u8]| {
        let key = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA256, &public);
        aws_lc_rs::hmac::sign(&key, message).as_ref().to_vec()
    };
    for (iss, kid) in [(ISSUER, "k1"), (LOCAL, "local")] {
        let claims = good(iss, "admin");
        let none = token(&json!({"alg": "none", "kid": kid}), &claims, |_| {
            b"x".to_vec()
        });
        let unsigned = format!("{}.", none.rsplit_once('.').unwrap().0);
        // The public key as the shared secret.
        let shared = token(&json!({"alg": "HS256", "kid": kid}), &claims, hmac);
        for forged in [none, unsigned, shared] {
            assert_eq!(
                reason(check(&tokens, &forged, None)),
                "algorithm not supported"
            );
        }
    }
}

#[test]
fn a_local_token_must_name_its_key() {
    let header = json!({"alg": "ES256", "typ": "JWT"});
    let unnamed = token(&header, &good(LOCAL, "operator"), es256);
    assert_eq!(reason(check(&both(), &unnamed, None)), "signature");
}

#[test]
fn a_token_is_refused_before_its_time() {
    let tokens = both();
    let now = unix_now();
    for iss in [ISSUER, LOCAL] {
        let sign = if iss == ISSUER {
            oidc_token
        } else {
            local_token
        };
        let early = sign(&with(iss, "nbf", json!(now + 300)));
        assert_eq!(reason(check(&tokens, &early, None)), "not valid yet");
        // Inside the clock skew of 60 s.
        accepted(check(
            &tokens,
            &sign(&with(iss, "nbf", json!(now + 20))),
            None,
        ));
    }
}

#[test]
fn an_unknown_issuer_is_refused() {
    let tokens = both();
    for iss in ["https://other.example.test/", "https://engine.example.test"] {
        assert_eq!(
            reason(check(&tokens, &local_token(&good(iss, "admin")), None)),
            "iss"
        );
    }
    let none = with(LOCAL, "iss", Value::Null);
    assert_eq!(reason(check(&tokens, &local_token(&none), None)), "iss");
}

#[test]
fn a_certificate_must_name_the_tokens_principal() {
    let tokens = both();
    let token = local_token(&good(LOCAL, "operator"));
    accepted(check(&tokens, &token, Some("alice")));
    assert_eq!(
        reason(check(&tokens, &token, Some("bob"))),
        "certificate principal"
    );
}

#[test]
fn an_unknown_oidc_key_asks_for_one_refresh() {
    let tokens = both();
    let rotated = token(
        &rs_header("k2"),
        &good(ISSUER, "analysts"),
        rs256(rsa_other()),
    );
    let first = tokens.verify(&rotated, None, Instant::now(), unix_now(), true);
    assert_eq!(first, McpVerified::Refresh);
    // The local issuer's keys are held, never fetched.
    let unknown = json!({"alg": "ES256", "typ": "JWT", "kid": "gone"});
    let own = token(&unknown, &good(LOCAL, "admin"), es256);
    let first = tokens.verify(&own, None, Instant::now(), unix_now(), true);
    assert_eq!(reason(first), "signature");
}

#[test]
fn garbage_is_refused() {
    let tokens = both();
    for text in ["", "a", "a.b.c", "static-token"] {
        reason(check(&tokens, text, None));
    }
}

#[test]
fn startup_refuses_a_bad_audience_or_issuer() {
    let make = |audience: &str, url: &str, with_oidc: bool, with_local: bool| {
        let source = Source::new(vec![Ok(jwks(&[rsa_jwk(rsa(), "k1")]))]);
        let auth = server(&source, &[]);
        let roles = settings(&[]).oidc.roles;
        let oidc = with_oidc.then(|| (Arc::clone(auth.oidc().unwrap()), roles));
        let own = with_local.then(|| LocalIssuer {
            url: url.to_string(),
            ..local()
        });
        McpTokens::new(audience.to_string(), 60, oidc, own)
    };
    assert!(make(MCP, LOCAL, true, true).is_ok());
    assert!(make(MCP, LOCAL, true, false).is_ok());
    assert!(make(MCP, LOCAL, false, true).is_ok());
    for audience in ["", AUDIENCE, "krishiv:cmp:a", "krishiv:ws:a"] {
        assert!(make(audience, LOCAL, true, true).is_err(), "{audience:?}");
    }
    assert!(
        make(MCP, ISSUER, true, true).is_err(),
        "one URL for two issuers"
    );
    assert!(make(MCP, LOCAL, false, false).is_err(), "no issuer");
}
