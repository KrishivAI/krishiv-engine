// SPDX-License-Identifier: Apache-2.0
//! Tests of the server's own MCP issuer ([`super::mcp_issuer`]).

use std::path::PathBuf;
use std::time::Instant;

use super::Role;
use super::jose::{b64url_decode, parse_jwks};
use super::mcp::{McpCaller, McpIssuer, McpTokens, McpVerified};
use super::mcp_issuer::{McpSigner, MintError, create_key_file};

const URL: &str = "https://engine.example.test/";
const MCP: &str = "krishiv:engine:test:mcp";
const T: u64 = 1_800_000_000;

struct Keys {
    dir: tempfile::TempDir,
}

impl Keys {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn make(&self, name: &str) -> PathBuf {
        create_key_file(&self.path(name)).unwrap();
        self.path(name)
    }

    fn open(&self, name: &str, previous: Option<&str>) -> Result<McpSigner, String> {
        let previous = previous.map(|name| self.path(name));
        McpSigner::open(
            URL.to_owned(),
            MCP.to_owned(),
            &self.path(name),
            previous.as_deref(),
        )
        .map_err(|e| e.to_string())
    }
}

fn check(signer: &McpSigner, token: &str, now: u64) -> McpVerified {
    McpTokens::new(MCP.to_owned(), 60, None, Some(signer.verifier()))
        .unwrap()
        .verify(token, None, Instant::now(), now, false)
}

#[test]
fn a_minted_token_passes_the_check_with_its_role() {
    let keys = Keys::new();
    keys.make("k");
    let signer = keys.open("k", None).unwrap();
    for role in [Role::Viewer, Role::Operator, Role::Admin] {
        let minted = signer.mint("alice", role, 900, T).unwrap();
        assert_eq!(
            check(&signer, &minted.token, T),
            McpVerified::Ok(McpCaller {
                principal: "alice".to_owned(),
                role,
                groups: Vec::new(),
                token_id: minted.token_id.clone(),
                issued_at: T as f64,
                expires_at: T + 900,
                issuer: McpIssuer::Local,
            })
        );
        assert_eq!(minted.expires_at, T + 900);
        assert!(!format!("{minted:?}").contains(&minted.token));
    }
    let ids: Vec<_> = (0..2)
        .map(|_| signer.mint("a", Role::Viewer, 1, T).unwrap().token_id)
        .collect();
    assert_ne!(ids[0], ids[1]);
}

#[test]
fn a_bad_principal_or_lifetime_is_not_signed() {
    let keys = Keys::new();
    keys.make("k");
    let signer = keys.open("k", None).unwrap();
    for ttl in [0, 901, u64::MAX] {
        assert_eq!(
            signer.mint("a", Role::Viewer, ttl, T),
            Err(MintError::Lifetime)
        );
    }
    for name in ["", "a\nb"] {
        assert_eq!(
            signer.mint(name, Role::Viewer, 60, T),
            Err(MintError::Principal)
        );
    }
}

#[test]
fn the_previous_key_verifies_and_never_signs() {
    let keys = Keys::new();
    keys.make("old");
    keys.make("new");
    let old = keys.open("old", None).unwrap();
    let token = old.mint("a", Role::Viewer, 900, T).unwrap().token;
    let rotated = keys.open("new", Some("old")).unwrap();
    assert!(matches!(check(&rotated, &token, T), McpVerified::Ok(_)));
    let fresh = rotated.mint("a", Role::Viewer, 900, T).unwrap().token;
    assert!(matches!(check(&old, &fresh, T), McpVerified::Refused(_)));
    // After a leak the old key is dropped, not rotated.
    let replaced = keys.open("new", None).unwrap();
    assert!(matches!(
        check(&replaced, &token, T),
        McpVerified::Refused(_)
    ));
    let same = keys.open("new", Some("new")).err().unwrap();
    assert!(same.contains("previousKeyFile") && same.contains("the same key"));
}

#[test]
fn the_jwk_set_holds_the_public_keys_only() {
    let keys = Keys::new();
    let kid = create_key_file(&keys.path("new")).unwrap();
    keys.make("old");
    let signer = keys.open("new", Some("old")).unwrap();
    let set = signer.jwks();
    let listed = set["keys"].as_array().unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0]["kid"], kid.as_str());
    for key in listed {
        let names: Vec<_> = key
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(names, ["alg", "crv", "kid", "kty", "use", "x", "y"]);
        assert_eq!(
            b64url_decode(key["kid"].as_str().unwrap()).unwrap().len(),
            32
        );
    }
    assert_eq!(
        parse_jwks(set.to_string().as_bytes()).unwrap(),
        signer.verifier().keys
    );
}

#[test]
fn a_key_file_is_private_and_never_overwritten() {
    let keys = Keys::new();
    let path = keys.make("k");
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(text.starts_with("-----BEGIN PRIVATE KEY-----\n"));
    let again = create_key_file(&path).unwrap_err();
    assert_eq!(again.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = |path: &PathBuf| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&path), 0o600);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        assert!(
            keys.open("k", None)
                .err()
                .unwrap()
                .contains("readable by group or others")
        );
    }
}

#[test]
fn a_file_that_is_not_one_p256_key_is_refused() {
    use aws_lc_rs::signature::{ECDSA_P384_SHA384_FIXED_SIGNING, EcdsaKeyPair};
    let keys = Keys::new();
    let good = std::fs::read_to_string(keys.make("good")).unwrap();
    let p384 = EcdsaKeyPair::generate(&ECDSA_P384_SHA384_FIXED_SIGNING).unwrap();
    let p384 = super::mcp_issuer::to_pem(p384.to_pkcs8v1().unwrap().as_ref());
    for (name, text) in [
        ("empty", String::new()),
        ("two", format!("{good}{good}")),
        ("cut", good.replacen("MIG", "", 1)),
        ("public", good.replace("PRIVATE", "PUBLIC")),
        ("p384", p384.expose_secret().to_owned()),
    ] {
        // The mode of an existing private file is kept.
        let path = keys.make(name);
        std::fs::write(&path, &text).unwrap();
        let refused = keys.open(name, None).err().unwrap_or_default();
        assert!(
            refused.contains("not one PKCS#8 PEM private key"),
            "{name}: {refused}"
        );
        assert!(!refused.contains("BEGIN"));
    }
    let url = McpSigner::open(String::new(), MCP.to_owned(), &keys.path("good"), None);
    assert!(
        url.err()
            .unwrap()
            .to_string()
            .contains("krishiv.mcp.issuer.url")
    );
}
