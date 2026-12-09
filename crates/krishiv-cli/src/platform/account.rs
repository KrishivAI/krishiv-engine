// SPDX-License-Identifier: Apache-2.0
//! `krishiv whoami [--show-source] [--json]` and `krishiv logout` (design/cli-command-tree.md §3.5, §4).
//!
//! `whoami` asks `GET /api/v1/me` who the stored token belongs to; with no token, or a token the
//! platform refuses, it exits 4 and names `krishiv login`. `logout` revokes the token there
//! (`DELETE /api/v1/me/tokens/current`) and forgets it here; a platform that cannot revoke it, or
//! cannot be reached, still loses it here, and the command says the token stays valid until it
//! expires.

use std::io::Write;

use serde_json::json;

use super::api::{self, ApiError, PlatformError, client_for, get_me, profile_name};
use super::token_store::{StoreEnv, TokenSource};

/// `krishiv whoami`.
#[derive(Debug, clap::Args)]
pub(crate) struct WhoamiArgs {
    /// The profile (default `KRISHIV_PROFILE`, else `default`).
    #[arg(long)]
    pub(crate) profile: Option<String>,
    /// Say where the host and the token came from.
    #[arg(long)]
    pub(crate) show_source: bool,
    /// Print one JSON object.
    #[arg(long)]
    pub(crate) json: bool,
}

/// `krishiv logout`.
#[derive(Debug, clap::Args)]
pub(crate) struct LogoutArgs {
    /// The profile (default `KRISHIV_PROFILE`, else `default`).
    #[arg(long)]
    pub(crate) profile: Option<String>,
}

/// Runs `krishiv whoami`; the process exit code.
pub(crate) fn run_whoami(args: &WhoamiArgs) -> i32 {
    let mut out = std::io::stdout().lock();
    let mut err = std::io::stderr().lock();
    let result = whoami(args, &StoreEnv::from_process(), &mut out);
    api::finish(result, "whoami", &mut err)
}

/// Runs `krishiv logout`; the process exit code.
pub(crate) fn run_logout(args: &LogoutArgs) -> i32 {
    let mut out = std::io::stdout().lock();
    let mut err = std::io::stderr().lock();
    let result = logout(args, &StoreEnv::from_process(), &mut out, &mut err);
    api::finish(result, "logout", &mut err)
}

/// `whoami` over `env`, printing to `out`.
pub(crate) fn whoami(
    args: &WhoamiArgs,
    env: &StoreEnv,
    out: &mut dyn Write,
) -> Result<(), PlatformError> {
    let profile = profile_name(args.profile.as_deref());
    let (stored, source) = env.load(&profile)?.ok_or_else(|| {
        PlatformError::Auth(format!(
            "not signed in (profile `{profile}`); run `krishiv login https://<host>`"
        ))
    })?;
    let client = client_for(&stored.host)?;
    let me = get_me(&client, &stored.token)?;
    let host = client.base().to_url();
    let source_text = match &source {
        TokenSource::Environment => "KRISHIV_TOKEN and KRISHIV_HOST".to_owned(),
        TokenSource::File(path) => format!("profile `{profile}` in {}", path.display()),
    };
    if args.json {
        let mut doc = json!({
            "id": me.id,
            "name": me.name,
            "email": me.email,
            "organization_admin": me.organization_admin,
            "host": host,
            "profile": profile,
            "expires_at": stored.expires_at,
        });
        if args.show_source {
            doc["source"] = match &source {
                TokenSource::Environment => json!({"kind": "environment"}),
                TokenSource::File(path) => {
                    json!({"kind": "file", "path": path.display().to_string()})
                }
            };
        }
        let _ = writeln!(out, "{doc}");
        return Ok(());
    }
    let mut lines = vec![format!("{} ({})", me.name, me.id)];
    if let Some(email) = &me.email {
        lines.push(format!("email: {email}"));
    }
    if me.organization_admin {
        lines.push("organization admin: yes".to_owned());
    }
    if args.show_source {
        lines.push(format!("host: {host} (from {source_text})"));
        lines.push(format!("token: from {source_text}"));
    } else {
        lines.push(format!("host: {host}"));
    }
    if matches!(source, TokenSource::File(_)) {
        lines.push(format!("profile: {profile}"));
    }
    if let Some(at) = &stored.expires_at {
        lines.push(format!("token expires: {at}"));
    }
    let _ = writeln!(out, "{}", lines.join("\n"));
    Ok(())
}

/// `logout` over `env`: revoke there, forget here.
pub(crate) fn logout(
    args: &LogoutArgs,
    env: &StoreEnv,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<(), PlatformError> {
    let profile = profile_name(args.profile.as_deref());
    // Only the file is forgotten: a token in KRISHIV_TOKEN belongs to whoever set it.
    let file_only = StoreEnv {
        token: None,
        ..env.clone()
    };
    let Some((stored, _)) = file_only.load(&profile)? else {
        let _ = writeln!(out, "Not signed in (profile `{profile}`).");
        if env.token.is_some() {
            let _ = writeln!(
                err,
                "KRISHIV_TOKEN is set in the environment; unset it to stop using that token."
            );
        }
        return Ok(());
    };
    let stays = |why: &str| {
        let until = stored
            .expires_at
            .as_ref()
            .map_or_else(|| "it expires".to_owned(), Clone::clone);
        format!("{why}; the token stays valid until {until}")
    };
    let note = match client_for(&stored.host) {
        Err(e) => Some(stays(&e.to_string())),
        Ok(client) => match client.send(
            "DELETE",
            "/api/v1/me/tokens/current",
            Some(&stored.token),
            None,
        ) {
            Err(e) => Some(stays(&format!("could not revoke it: {e}"))),
            // Revoked, or already no longer valid there.
            Ok(resp) if (200..300).contains(&resp.status) || resp.status == 401 => None,
            Ok(resp) if matches!(resp.status, 404 | 405) => {
                Some(stays("this platform cannot revoke a token from the CLI"))
            }
            Ok(resp) => Some(stays(&format!(
                "could not revoke it: {}",
                ApiError::from_response(&resp)
            ))),
        },
    };
    file_only.remove(&profile)?;
    if let Some(note) = note {
        let _ = writeln!(err, "krishiv logout: {note}.");
    }
    let _ = writeln!(out, "Signed out of {} (profile `{profile}`).", stored.host);
    if env.token.is_some() {
        let _ = writeln!(
            err,
            "KRISHIV_TOKEN is still set in the environment; unset it to stop using that token."
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::api::EXIT_AUTH;
    use super::super::fake::{Fake, Reply};
    use super::super::token_store::StoredToken;
    use super::*;

    fn signed_in(dir: &std::path::Path, host: &str, expires_at: Option<&str>) -> StoreEnv {
        let env = StoreEnv {
            credentials: Some(dir.join("c.json")),
            ..StoreEnv::default()
        };
        env.save(
            "default",
            StoredToken {
                host: host.to_owned(),
                token: "kcli_t".to_owned(),
                expires_at: expires_at.map(str::to_owned),
            },
        )
        .unwrap();
        env
    }

    fn me() -> Reply {
        Reply::json(
            200,
            &json!({"id": "usr_1", "name": "Asha", "email": "asha@example.com", "organization_admin": false}),
        )
    }

    fn whoami_args() -> WhoamiArgs {
        WhoamiArgs {
            profile: None,
            show_source: false,
            json: false,
        }
    }

    fn run_whoami_with(args: &WhoamiArgs, env: &StoreEnv) -> (i32, String, String) {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let result = whoami(args, env, &mut out);
        let code = api::finish(result, "whoami", &mut err);
        (
            code,
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    #[test]
    fn whoami_names_the_principal_and_where_the_token_came_from() {
        let dir = tempfile::tempdir().unwrap();
        let fake = Fake::start(vec![me(), me(), me()]);
        let env = signed_in(dir.path(), &fake.url(), Some("2027-03-09T00:00:00Z"));
        let (code, out, err) = run_whoami_with(&whoami_args(), &env);
        assert_eq!(code, 0, "{err}");
        assert_eq!(
            out,
            format!(
                "Asha (usr_1)\nemail: asha@example.com\nhost: {}\nprofile: default\ntoken expires: 2027-03-09T00:00:00Z\n",
                fake.url()
            )
        );
        assert_eq!(fake.requests()[0].bearer.as_deref(), Some("kcli_t"));

        let shown = WhoamiArgs {
            show_source: true,
            ..whoami_args()
        };
        let (_, out, _) = run_whoami_with(&shown, &env);
        let path = dir.path().join("c.json");
        assert!(
            out.contains(&format!(
                "token: from profile `default` in {}",
                path.display()
            )),
            "{out}"
        );

        let as_json = WhoamiArgs {
            json: true,
            ..shown
        };
        let (_, out, _) = run_whoami_with(&as_json, &env);
        let doc: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(doc["id"], "usr_1");
        assert_eq!(doc["source"]["kind"], "file");
        assert_eq!(doc["host"], fake.url());
    }

    #[test]
    fn whoami_from_the_environment() {
        let fake = Fake::start(vec![me()]);
        let env = StoreEnv {
            token: Some("kcli_env".into()),
            host: Some(fake.url()),
            ..StoreEnv::default()
        };
        let args = WhoamiArgs {
            show_source: true,
            ..whoami_args()
        };
        let (code, out, _) = run_whoami_with(&args, &env);
        assert_eq!(code, 0);
        assert!(
            out.contains("token: from KRISHIV_TOKEN and KRISHIV_HOST"),
            "{out}"
        );
        assert!(!out.contains("profile:"), "{out}");
        assert_eq!(fake.requests()[0].bearer.as_deref(), Some("kcli_env"));
    }

    #[test]
    fn whoami_signed_out_or_refused_exits_4() {
        let dir = tempfile::tempdir().unwrap();
        let env = StoreEnv {
            credentials: Some(dir.path().join("c.json")),
            ..StoreEnv::default()
        };
        let (code, _, err) = run_whoami_with(&whoami_args(), &env);
        assert_eq!(code, EXIT_AUTH);
        assert!(err.contains("not signed in"), "{err}");

        let fake = Fake::start(vec![Reply::json(
            401,
            &json!({"error": {"code": "unauthenticated", "message": "token expired"}}),
        )]);
        let env = signed_in(dir.path(), &fake.url(), None);
        let (code, _, err) = run_whoami_with(&whoami_args(), &env);
        assert_eq!(code, EXIT_AUTH);
        assert!(err.contains("refused the token (token expired)"), "{err}");
    }

    fn run_logout_with(env: &StoreEnv) -> (i32, String, String) {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let result = logout(&LogoutArgs { profile: None }, env, &mut out, &mut err);
        let code = api::finish(result, "logout", &mut err);
        (
            code,
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    #[test]
    fn logout_revokes_then_forgets() {
        let dir = tempfile::tempdir().unwrap();
        let fake = Fake::start(vec![Reply::empty(204)]);
        let env = signed_in(dir.path(), &fake.url(), None);
        let (code, out, err) = run_logout_with(&env);
        assert_eq!(code, 0, "{err}");
        assert_eq!(err, "");
        assert!(out.starts_with("Signed out of "), "{out}");
        let req = &fake.requests()[0];
        assert_eq!(req.line(), "DELETE /api/v1/me/tokens/current");
        assert_eq!(req.bearer.as_deref(), Some("kcli_t"));
        assert!(env.load("default").unwrap().is_none());

        let (code, out, _) = run_logout_with(&env);
        assert_eq!(
            (code, out.as_str()),
            (0, "Not signed in (profile `default`).\n")
        );
    }

    #[test]
    fn logout_without_revocation_still_forgets_and_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let fake = Fake::start(vec![Reply::empty(404)]);
        let env = signed_in(dir.path(), &fake.url(), Some("2027-01-01T00:00:00Z"));
        let (code, _, err) = run_logout_with(&env);
        assert_eq!(code, 0);
        assert!(
            err.contains("cannot revoke a token from the CLI; the token stays valid until 2027-01-01T00:00:00Z"),
            "{err}"
        );
        assert!(env.load("default").unwrap().is_none());

        // Unreachable: a closed port.
        let closed = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let env = signed_in(dir.path(), &format!("http://127.0.0.1:{closed}"), None);
        let env = StoreEnv {
            token: Some("kcli_env".into()),
            ..env
        };
        let (code, _, err) = run_logout_with(&env);
        assert_eq!(code, 0);
        assert!(err.contains("could not revoke it"), "{err}");
        assert!(err.contains("stays valid until it expires"), "{err}");
        assert!(err.contains("KRISHIV_TOKEN is still set"), "{err}");
        let file_only = StoreEnv { token: None, ..env };
        assert!(file_only.load("default").unwrap().is_none());
    }
}
