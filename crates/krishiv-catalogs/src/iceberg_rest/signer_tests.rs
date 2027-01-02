// SPDX-License-Identifier: Apache-2.0
//! The signing requests themselves: which signer URLs and configured headers are refused, and which requests are
//! counted. Writes through a signer end to end are in `declared/signed_write_tests.rs`.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::cell::Cell;
use std::sync::Arc;

use krishiv_common::secret::SecretString;
use krishiv_store::signer_calls;

use super::signer::{RestSigner, SignerKeys};
use super::test_server::{Reply, Server, serve};
use super::{RemoteSigningConfig, RestAuth, RestCaller, RestClient, RestConfig};
use crate::location::RemoteLocationPolicy;

const SIGN: &str = "/v1/aws/s3/sign";

fn client(server: &Server, auth: RestAuth) -> RestClient {
    let mut c = RestConfig::new(&server.base).unwrap();
    c.allow_http = true;
    c.auth = auth;
    RestClient::new("rest", c, Arc::new(RemoteLocationPolicy::default())).unwrap()
}

fn sigv4() -> RestAuth {
    RestAuth::SigV4 {
        region: "eu-west-1".to_owned(),
        service: "execute-api".to_owned(),
        access_key_id: "AKID".to_owned(),
        secret_access_key: SecretString::new("secret"),
        session_token: None,
    }
}

/// The origin of a URL leaves out its user info, which would be sent as Basic credentials.
#[test]
fn a_signer_url_with_credentials_is_refused_and_not_shown() {
    let server = serve(|_| Reply::Json(200, "{}".into()));
    let c = client(&server, RestAuth::Token(SecretString::new("tok")));
    let host = server.base.trim_start_matches("http://");
    for user in ["planted", "planted:planted", ":planted"] {
        let base = format!("http://{user}@{host}");
        let endpoint = format!("{base}/sign");
        for url in [
            c.signer_url(None, Some(&endpoint)),
            c.signer_url(Some(&base), None),
        ] {
            let e = url.unwrap_err();
            assert!(!format!("{e:?}").contains("planted"), "{e:?}");
        }
    }
    assert!(c.signer_url(Some(&server.base), None).is_ok());
}

/// A client that signs its own requests sets two more headers, which a configuration then cannot name.
#[test]
fn a_configured_header_is_refused_only_where_the_client_sets_it() {
    let server = serve(|_| Reply::Json(200, "{}".into()));
    let accepted = |auth: RestAuth, name: &str| {
        let values = vec![SecretString::new("v")];
        let keys = SignerKeys {
            config: RemoteSigningConfig {
                headers: [(name.to_owned(), values)].into(),
                ..RemoteSigningConfig::default()
            },
            ..SignerKeys::default()
        };
        let table = (&["db".to_owned()][..], "t");
        let caller = RestCaller::server();
        let c = Arc::new(client(&server, auth));
        RestSigner::new(c, caller, "db.t".to_owned(), table, &keys, None).is_ok()
    };
    for name in ["X-Amz-Date", "x-amz-security-token"] {
        assert!(!accepted(sigv4(), name), "{name}");
        assert!(accepted(RestAuth::None, name), "{name}");
    }
    assert!(!accepted(RestAuth::None, "Authorization"));
    assert!(!accepted(RestAuth::None, "X-Krishiv-Pipeline-Run"));
    assert!(accepted(sigv4(), "x-signer-context"));
}

/// A refused table token and the request after it are two requests; one whose token was never got is none.
/// Counted apart from the process's total, which other tests add to.
#[test]
fn each_signing_request_sent_is_counted() {
    let server = serve(|r| match r.header("authorization") {
        Some("Bearer old") => Reply::Json(401, "{}".into()),
        _ => Reply::Json(200, "{}".into()),
    });
    let c = client(&server, RestAuth::Token(SecretString::new("tok")));
    let url = c.signer_url(None, None).unwrap();
    let old = SecretString::new("old");
    let (caller, sent) = (RestCaller::server(), Cell::new(0));
    let count = || sent.set(sent.get() + 1);
    c.sign_storage_counted(&caller, &mut Some(&old), &url, &[], b"{}", count)
        .unwrap();
    assert_eq!((server.seen().len(), sent.get()), (2, 2));
    let before = signer_calls::total();
    c.sign_storage(&caller, &mut Some(&old), &url, &[], b"{}")
        .unwrap();
    assert!(signer_calls::total() - before >= 2);

    let server = serve(|_| Reply::Json(500, "{}".into()));
    let auth = RestAuth::ClientCredentials {
        client_id: None,
        client_secret: SecretString::new("secret"),
        token_endpoint: None,
        scope: None,
        extra: Vec::new(),
    };
    let c = client(&server, auth);
    let url = c.signer_url(None, None).unwrap();
    c.sign_storage_counted(&caller, &mut None, &url, &[], b"{}", count)
        .unwrap_err();
    assert!(server.seen().iter().all(|r| r.target != SIGN));
    assert_eq!(sent.get(), 2);
}
