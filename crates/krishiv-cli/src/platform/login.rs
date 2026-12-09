// SPDX-License-Identifier: Apache-2.0
//! `krishiv login [HOST] [--token-stdin] [--profile P]`: signs in to a platform and stores the
//! token (design/cli-command-tree.md §3.5, §4).
//!
//! The device flow of platformd (RFC 8628 in platformd's own error shape): `POST /api/v1/auth/device`
//! gives a user code and a page; the person approves it in the console while the CLI polls
//! `POST /api/v1/auth/token` every `interval` seconds, five seconds slower after each
//! `KRISHIV_SLOW_DOWN`, and as long as a 429's `Retry-After` asks. The states are told apart by
//! `error.class`, never by `error.code`. `--token-stdin` stores a token made in the console instead,
//! after `GET /api/v1/me` accepts it.

use std::io::{BufRead, Write};
use std::time::{Duration, SystemTime};

use serde_json::{Value, json};

use super::api::{
    self, ApiError, PlatformError, clean, client_for, get_me, json_ok, missing, profile_name,
};
use super::http::Client;
use super::token_store::{StoreEnv, StoredToken};

/// `krishiv login`.
#[derive(Debug, clap::Args)]
pub(crate) struct LoginArgs {
    /// The platform: `https://host[:port]`, a bare host (https), or `http://` to a loopback host.
    /// Default: `KRISHIV_HOST`, else the profile's host.
    pub(crate) host: Option<String>,
    /// Read a token made in the console from stdin instead of the device flow.
    #[arg(long)]
    pub(crate) token_stdin: bool,
    /// The profile to sign in (default `KRISHIV_PROFILE`, else `default`).
    #[arg(long)]
    pub(crate) profile: Option<String>,
}

/// What the command reads from outside itself, passed in so tests control time and input.
pub(crate) struct Io<'a> {
    /// The token store's environment.
    pub(crate) env: StoreEnv,
    /// Results.
    pub(crate) out: &'a mut dyn Write,
    /// Instructions and progress.
    pub(crate) err: &'a mut dyn Write,
    /// Standard input (`--token-stdin`).
    pub(crate) stdin: &'a mut dyn BufRead,
    /// Waits between polls.
    pub(crate) sleep: &'a mut dyn FnMut(Duration),
    /// The clock, for the stored expiry.
    pub(crate) now: fn() -> SystemTime,
}

impl std::fmt::Debug for Io<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Io")
            .field("env", &self.env)
            .finish_non_exhaustive()
    }
}

/// Runs `krishiv login`; the process exit code.
pub(crate) fn run(args: &LoginArgs) -> i32 {
    let stdout = std::io::stdout();
    let stderr = std::io::stderr();
    let stdin = std::io::stdin();
    let mut err = stderr.lock();
    let mut out = stdout.lock();
    let mut input = stdin.lock();
    let mut sleep = std::thread::sleep;
    let mut io = Io {
        env: StoreEnv::from_process(),
        out: &mut out,
        err: &mut err,
        stdin: &mut input,
        sleep: &mut sleep,
        now: SystemTime::now,
    };
    let result = login(args, &mut io);
    api::finish(result, "login", io.err)
}

/// The command, over `io`.
pub(crate) fn login(args: &LoginArgs, io: &mut Io<'_>) -> Result<(), PlatformError> {
    let profile = profile_name(args.profile.as_deref());
    let host = match args.host.clone().or_else(|| io.env.host.clone()) {
        Some(h) => h,
        None => {
            // The profile's own host: a second `login` renews it.
            let file_only = StoreEnv {
                token: None,
                ..io.env.clone()
            };
            file_only
                .load(&profile)?
                .map(|(t, _)| t.host)
                .ok_or_else(|| {
                    PlatformError::Usage(
                        "name the platform to sign in to: `krishiv login https://<host>`"
                            .to_owned(),
                    )
                })?
        }
    };
    let client = client_for(&host)?;
    let host = client.base().to_url();
    let (token, expires_at) = if args.token_stdin {
        (read_token(io.stdin)?, None)
    } else {
        let issued = device_flow(&client, &client_name(), io)?;
        let expires_at = issued
            .expires_in
            .map(|secs| api::rfc3339_after((io.now)(), secs));
        (issued.token, expires_at)
    };
    let me = get_me(&client, &token)?;
    let stored = StoredToken {
        host: host.clone(),
        token,
        expires_at: expires_at.clone(),
    };
    let path = io.env.save(&profile, stored)?;
    let _ = writeln!(
        io.err,
        "The token is stored in {} (mode 0600, profile `{profile}`).",
        path.display()
    );
    let who = me
        .email
        .as_ref()
        .map_or_else(|| me.name.clone(), |e| format!("{} <{e}>", me.name));
    let until = expires_at.map_or_else(String::new, |at| format!(" until {at}"));
    let _ = writeln!(io.out, "Signed in to {host} as {who}{until}.");
    Ok(())
}

/// The first line of stdin, trimmed; empty is a usage error.
fn read_token(stdin: &mut dyn BufRead) -> Result<String, PlatformError> {
    let mut line = String::new();
    stdin
        .read_line(&mut line)
        .map_err(|e| PlatformError::Other(format!("reading the token from stdin: {e}")))?;
    let token = line.trim();
    if token.is_empty() {
        return Err(PlatformError::Usage(
            "--token-stdin read no token; pipe one in, e.g. `krishiv login HOST --token-stdin < token.txt`"
                .to_owned(),
        ));
    }
    Ok(token.to_owned())
}

/// The name the console shows for this sign-in: `krishiv CLI on <machine>`.
fn client_name() -> String {
    let machine = ["/proc/sys/kernel/hostname", "/etc/hostname"]
        .iter()
        .find_map(|p| std::fs::read_to_string(p).ok())
        .map(|h| clean(h.trim()))
        .filter(|h| !h.is_empty());
    let name = match machine {
        Some(m) => format!("krishiv CLI on {m}"),
        None => "krishiv CLI".to_owned(),
    };
    name.chars().take(200).collect()
}

/// A token from the device flow.
#[derive(Debug)]
pub(crate) struct Issued {
    /// `kcli_...`.
    pub(crate) token: String,
    /// Seconds the token lives, if the server said.
    pub(crate) expires_in: Option<u64>,
}

/// Seconds added to the poll interval after each `KRISHIV_SLOW_DOWN` (RFC 8628 §3.5).
const SLOW_DOWN_SECONDS: u64 = 5;
/// The longest `Retry-After` honoured; a longer one ends the sign-in.
const MAX_RETRY_AFTER_SECONDS: u64 = 300;

/// Starts a device sign-in, tells the person where to approve it, and polls until it ends.
pub(crate) fn device_flow(
    client: &Client,
    client_name: &str,
    io: &mut Io<'_>,
) -> Result<Issued, PlatformError> {
    let body = json!({ "client_name": client_name }).to_string();
    let resp = client.send("POST", "/api/v1/auth/device", None, Some(body.as_bytes()))?;
    if resp.status == 409 {
        return Err(not_ready(client));
    }
    let doc = json_ok(&resp)?;
    let route = "/api/v1/auth/device";
    let text = |k: &str| doc.get(k).and_then(Value::as_str).map(clean);
    let device_code = doc
        .get("device_code")
        .and_then(Value::as_str)
        .ok_or_else(|| missing(route, "device_code"))?
        .to_owned();
    let user_code = text("user_code").ok_or_else(|| missing(route, "user_code"))?;
    let expires_in = doc.get("expires_in").and_then(Value::as_u64).unwrap_or(600);
    let mut interval = doc
        .get("interval")
        .and_then(Value::as_u64)
        .unwrap_or(5)
        .max(1);
    let page = text("verification_uri")
        .filter(|u| is_web_address(u))
        .unwrap_or_else(|| format!("{}/device", client.base().to_url()));
    match text("verification_uri_complete").filter(|u| is_web_address(u)) {
        Some(complete) => {
            let _ = writeln!(
                io.err,
                "To sign in, open {complete}\nand approve the request; check that it shows the code {user_code}."
            );
        }
        None => {
            let _ = writeln!(
                io.err,
                "To sign in, open {page}\nand enter the code {user_code}."
            );
        }
    }
    let _ = writeln!(io.err, "Waiting for the approval (Ctrl-C to stop)...");

    let poll = json!({ "grant_type": "device_code", "device_code": device_code }).to_string();
    let mut waited = 0_u64;
    let mut wait = interval;
    loop {
        if waited >= expires_in {
            return Err(PlatformError::Auth(
                "the sign-in code expired before it was approved; run `krishiv login` again"
                    .to_owned(),
            ));
        }
        (io.sleep)(Duration::from_secs(wait));
        waited = waited.saturating_add(wait);
        wait = interval;
        let resp = client.send("POST", "/api/v1/auth/token", None, Some(poll.as_bytes()))?;
        match resp.status {
            200..=299 => {
                let doc = json_ok(&resp)?;
                let token = doc
                    .get("access_token")
                    .and_then(Value::as_str)
                    .ok_or_else(|| missing("/api/v1/auth/token", "access_token"))?;
                return Ok(Issued {
                    token: token.to_owned(),
                    expires_in: doc.get("expires_in").and_then(Value::as_u64),
                });
            }
            409 => return Err(not_ready(client)),
            429 => {
                let after = resp
                    .header("retry-after")
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .unwrap_or(interval);
                if after > MAX_RETRY_AFTER_SECONDS {
                    return Err(PlatformError::Api(Box::new(ApiError::from_response(&resp))));
                }
                wait = after.max(interval);
            }
            _ => {
                let e = ApiError::from_response(&resp);
                match e.class.as_deref() {
                    Some("KRISHIV_AUTHORIZATION_PENDING") => {}
                    Some("KRISHIV_SLOW_DOWN") => {
                        interval = interval.saturating_add(SLOW_DOWN_SECONDS);
                        wait = interval;
                    }
                    Some("KRISHIV_ACCESS_DENIED") => {
                        return Err(PlatformError::Auth(
                            "the sign-in was denied in the console".to_owned(),
                        ));
                    }
                    Some("KRISHIV_EXPIRED_TOKEN") => {
                        return Err(PlatformError::Auth(
                            "the sign-in code expired before it was approved; run `krishiv login` again"
                                .to_owned(),
                        ));
                    }
                    Some("KRISHIV_INVALID_GRANT") => {
                        return Err(PlatformError::Auth(format!(
                            "the platform no longer knows this sign-in ({}); run `krishiv login` again",
                            e.message
                        )));
                    }
                    _ => return Err(PlatformError::Api(Box::new(e))),
                }
            }
        }
    }
}

/// `http://` or `https://` with no spaces: safe to print as a link.
fn is_web_address(text: &str) -> bool {
    (text.starts_with("https://") || text.starts_with("http://"))
        && !text.contains(char::is_whitespace)
}

fn not_ready(client: &Client) -> PlatformError {
    PlatformError::Other(format!(
        "{} is not set up yet; run `krishiv platform init` (or `platformd init`) there first",
        client.base().to_url()
    ))
}

#[cfg(test)]
mod tests {
    use super::super::api::{EXIT_AUTH, EXIT_USAGE};
    use super::super::fake::{Fake, Reply};
    use super::*;

    fn device_reply(complete: bool) -> Reply {
        let mut body = json!({
            "device_code": "kdev_1", "user_code": "BCDF-GHJK",
            "verification_uri": "http://localhost:8470/device",
            "expires_in": 30, "interval": 5
        });
        if complete {
            body["verification_uri_complete"] =
                json!("http://localhost:8470/device?user_code=BCDF-GHJK");
        }
        Reply::json(200, &body)
    }

    fn class(status: u16, class: &str) -> Reply {
        Reply::json(
            status,
            &json!({"error": {"code": "invalid_request", "class": class, "message": class}}),
        )
    }

    fn me() -> Reply {
        Reply::json(
            200,
            &json!({"id": "usr_1", "name": "Asha", "email": "asha@example.com", "organization_admin": true}),
        )
    }

    struct Run {
        code: i32,
        out: String,
        err: String,
        sleeps: Vec<u64>,
    }

    fn run_login(args: &LoginArgs, env: StoreEnv, stdin: &str) -> Run {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut input = stdin.as_bytes();
        let mut sleeps = Vec::new();
        let mut sleep = |d: Duration| sleeps.push(d.as_secs());
        let mut io = Io {
            env,
            out: &mut out,
            err: &mut err,
            stdin: &mut input,
            sleep: &mut sleep,
            now: || SystemTime::UNIX_EPOCH,
        };
        let result = login(args, &mut io);
        let code = api::finish(result, "login", io.err);
        Run {
            code,
            out: String::from_utf8(out).unwrap(),
            err: String::from_utf8(err).unwrap(),
            sleeps,
        }
    }

    fn args(host: Option<String>) -> LoginArgs {
        LoginArgs {
            host,
            token_stdin: false,
            profile: None,
        }
    }

    #[test]
    fn device_flow_polls_slows_down_honours_retry_after_and_stores_the_token() {
        let dir = tempfile::tempdir().unwrap();
        let fake = Fake::start(vec![
            device_reply(true),
            class(400, "KRISHIV_AUTHORIZATION_PENDING"),
            class(400, "KRISHIV_SLOW_DOWN"),
            Reply::json(
                429,
                &json!({"error": {"code": "rate_limited", "message": "slow"}}),
            )
            .with_header("Retry-After", "20"),
            Reply::json(
                200,
                &json!({"access_token": "kcli_abc", "token_type": "Bearer", "expires_in": 86_400}),
            ),
            me(),
        ]);
        let env = StoreEnv {
            credentials: Some(dir.path().join("c.json")),
            ..StoreEnv::default()
        };
        let r = run_login(&args(Some(fake.url())), env.clone(), "");
        assert_eq!(r.code, 0, "{}", r.err);
        // interval 5; after SLOW_DOWN 10; the 429 asks for 20.
        assert_eq!(r.sleeps, vec![5, 5, 10, 20]);
        assert!(
            r.err
                .contains("http://localhost:8470/device?user_code=BCDF-GHJK")
        );
        assert!(r.err.contains("BCDF-GHJK"));
        assert_eq!(
            r.out,
            format!(
                "Signed in to {} as Asha <asha@example.com> until 1970-01-02T00:00:00Z.\n",
                fake.url()
            )
        );
        let reqs = fake.requests();
        assert_eq!(reqs[0].line(), "POST /api/v1/auth/device");
        assert!(reqs[0].body.contains("\"client_name\":\"krishiv CLI"));
        assert_eq!(reqs[1].line(), "POST /api/v1/auth/token");
        assert_eq!(
            serde_json::from_str::<Value>(&reqs[1].body).unwrap(),
            json!({"grant_type": "device_code", "device_code": "kdev_1"})
        );
        assert_eq!(reqs[5].line(), "GET /api/v1/me");
        assert_eq!(reqs[5].bearer.as_deref(), Some("kcli_abc"));
        let (stored, _) = env.load("default").unwrap().unwrap();
        assert_eq!(stored.token, "kcli_abc");
        assert_eq!(stored.host, fake.url());
        assert_eq!(stored.expires_at.as_deref(), Some("1970-01-02T00:00:00Z"));
    }

    #[test]
    fn denied_expired_and_unknown_grants_exit_4_and_store_nothing() {
        for (reply, words) in [
            (class(400, "KRISHIV_ACCESS_DENIED"), "denied"),
            (class(400, "KRISHIV_EXPIRED_TOKEN"), "expired"),
            (class(400, "KRISHIV_INVALID_GRANT"), "no longer knows"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let fake = Fake::start(vec![device_reply(false), reply]);
            let env = StoreEnv {
                credentials: Some(dir.path().join("c.json")),
                ..StoreEnv::default()
            };
            let r = run_login(&args(Some(fake.url())), env.clone(), "");
            assert_eq!(r.code, EXIT_AUTH, "{}", r.err);
            assert!(r.err.contains(words), "{}", r.err);
            // Without verification_uri_complete: the page and the code to type.
            assert!(
                r.err
                    .contains("open http://localhost:8470/device\nand enter the code BCDF-GHJK")
            );
            assert!(env.load("default").unwrap().is_none());
        }
    }

    #[test]
    fn the_flow_gives_up_when_the_code_expires_while_pending() {
        let dir = tempfile::tempdir().unwrap();
        let mut replies = vec![device_reply(false)];
        replies.extend((0..6).map(|_| class(400, "KRISHIV_AUTHORIZATION_PENDING")));
        let fake = Fake::start(replies);
        let env = StoreEnv {
            credentials: Some(dir.path().join("c.json")),
            ..StoreEnv::default()
        };
        let r = run_login(&args(Some(fake.url())), env, "");
        assert_eq!(r.code, EXIT_AUTH);
        // expires_in 30 at interval 5: six polls, then the CLI stops.
        assert_eq!(r.sleeps, vec![5; 6]);
        assert!(r.err.contains("expired"), "{}", r.err);
    }

    #[test]
    fn an_uninitialised_platform_says_to_run_init() {
        let fake = Fake::start(vec![Reply::json(
            409,
            &json!({"error": {"code": "not_ready", "message": "not ready"}}),
        )]);
        let dir = tempfile::tempdir().unwrap();
        let env = StoreEnv {
            credentials: Some(dir.path().join("c.json")),
            ..StoreEnv::default()
        };
        let r = run_login(&args(Some(fake.url())), env, "");
        assert_eq!(r.code, 1);
        assert!(r.err.contains("run `krishiv platform init`"), "{}", r.err);
    }

    #[test]
    fn token_stdin_is_checked_before_it_is_stored() {
        let dir = tempfile::tempdir().unwrap();
        let env = StoreEnv {
            credentials: Some(dir.path().join("c.json")),
            ..StoreEnv::default()
        };
        let refused = Fake::start(vec![Reply::json(
            401,
            &json!({"error": {"code": "unauthenticated", "message": "bad token"}}),
        )]);
        let a = LoginArgs {
            token_stdin: true,
            profile: Some("work".into()),
            ..args(Some(refused.url()))
        };
        let r = run_login(&a, env.clone(), "kcli_bad\n");
        assert_eq!(r.code, EXIT_AUTH);
        assert!(r.err.contains("refused the token"), "{}", r.err);
        assert!(env.load("work").unwrap().is_none());

        let ok = Fake::start(vec![me()]);
        let a = LoginArgs {
            host: Some(ok.url()),
            ..a
        };
        let r = run_login(&a, env.clone(), "  kcli_good \n");
        assert_eq!(r.code, 0, "{}", r.err);
        assert_eq!(ok.requests()[0].bearer.as_deref(), Some("kcli_good"));
        let (stored, _) = env.load("work").unwrap().unwrap();
        assert_eq!(
            (stored.token.as_str(), stored.expires_at),
            ("kcli_good", None)
        );

        // A second login with no host renews the profile's own host; empty stdin is usage.
        let r = run_login(&LoginArgs { host: None, ..a }, env, "\n");
        assert_eq!(r.code, EXIT_USAGE, "{}", r.err);
    }

    #[test]
    fn no_host_anywhere_is_usage() {
        let dir = tempfile::tempdir().unwrap();
        let env = StoreEnv {
            credentials: Some(dir.path().join("c.json")),
            ..StoreEnv::default()
        };
        let r = run_login(&args(None), env, "");
        assert_eq!(r.code, EXIT_USAGE);
        assert!(r.err.contains("krishiv login https://<host>"), "{}", r.err);
    }

    #[test]
    fn printed_links_are_web_addresses_only() {
        assert!(is_web_address("https://p.example.com/device"));
        assert!(!is_web_address("javascript:alert(1)"));
        assert!(!is_web_address("https://a b"));
        assert!(client_name().starts_with("krishiv CLI"));
    }
}
