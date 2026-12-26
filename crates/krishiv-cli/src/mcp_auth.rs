// SPDX-License-Identifier: Apache-2.0
//! `krishiv auth`: the key, the tokens and the revocations of `/mcp`'s own issuer (design
//! 0.4-mcp-http §4). `mcp-key init` writes a file on this host; the other two ask the admin API of
//! a running server and need an admin's bearer token.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use krishiv_server::mcp_http::{REVOCATIONS_PATH, TOKENS_PATH};
use krishiv_session::auth::create_key_file;
use reqwest::blocking::Client;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use reqwest::{Certificate, Identity, Url};
use serde_json::{Value, json};

/// The admin's bearer token, when `--admin-token-file` is not given.
const ADMIN_TOKEN: &str = "KRISHIV_ADMIN_TOKEN";
/// Longest token lifetime the issuer signs.
const MAX_TTL: Duration = Duration::from_secs(15 * 60);

#[derive(clap::Args)]
pub(crate) struct AuthArgs {
    #[command(subcommand)]
    command: AuthCommand,
}

#[derive(clap::Subcommand)]
enum AuthCommand {
    /// The signing key of the server's own MCP token issuer.
    #[command(name = "mcp-key")]
    Key {
        #[command(subcommand)]
        command: KeyCommand,
    },
    /// Mint a short-lived token for one agent and print it.
    #[command(name = "mcp-token")]
    Token {
        #[command(flatten)]
        server: AdminServer,
        /// Who the token is for.
        #[arg(long)]
        principal: String,
        /// `viewer` (browses, cannot select), `operator` or `admin`.
        #[arg(long, default_value = "viewer")]
        role: String,
        /// How long it is valid, for example `90s` or `15m` (the longest).
        #[arg(long, default_value = "15m", value_parser = parse_ttl)]
        ttl: Duration,
    },
    /// Refuse one token, or every token a principal holds now.
    #[command(name = "mcp-revoke")]
    Revoke {
        #[command(flatten)]
        server: AdminServer,
        #[command(flatten)]
        what: RevokeArgs,
    },
}

#[derive(clap::Subcommand)]
enum KeyCommand {
    /// Write a new ES256 key (PKCS#8 PEM, mode 0600). Never overwrites a file.
    Init {
        /// The file to write: the value of `krishiv.mcp.issuer.keyFile`.
        #[arg(long)]
        file: PathBuf,
    },
}

#[derive(clap::Args)]
#[group(required = true, multiple = false)]
struct RevokeArgs {
    /// The `jti` of the token to refuse.
    #[arg(long)]
    jti: Option<String>,
    /// Refuse every token of this principal issued up to now, whichever issuer signed it.
    #[arg(long)]
    principal: Option<String>,
}

/// Where the admin API is, and how to sign in to it.
#[derive(clap::Args)]
struct AdminServer {
    /// The admin listener of `krishiv server`. Plain `http` only on loopback.
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    server: String,
    /// A PEM file with the certificate authority of the server's certificate, when the system does not trust it.
    #[arg(long)]
    ca_file: Option<PathBuf>,
    /// A PEM file with the client certificate to present, and any chain, when the server asks for one.
    #[arg(long, requires = "key_file")]
    cert_file: Option<PathBuf>,
    /// The PEM file with the private key of `--cert-file`.
    #[arg(long, requires = "cert_file")]
    key_file: Option<PathBuf>,
    /// File with an admin's bearer token (default: the environment variable `KRISHIV_ADMIN_TOKEN`).
    #[arg(long)]
    admin_token_file: Option<PathBuf>,
}

/// Exit status: 0 done, 1 not.
#[expect(clippy::print_stderr, reason = "CLI binary: stderr is its interface")]
pub(crate) fn run(args: &AuthArgs) -> i32 {
    match execute(&args.command) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("krishiv auth: {e}");
            1
        }
    }
}

#[expect(clippy::print_stderr, reason = "CLI binary: stderr is its interface")]
fn execute(command: &AuthCommand) -> Result<(), String> {
    match command {
        AuthCommand::Key {
            command: KeyCommand::Init { file },
        } => {
            let kid = init_key(file)?;
            print_line(&format!("wrote {} (kid {kid})", file.display()))
        }
        AuthCommand::Token {
            server,
            principal,
            role,
            ttl,
        } => {
            let answer = server.post(
                TOKENS_PATH,
                &json!({"principal": principal, "role": role, "ttlSeconds": ttl.as_secs()}),
            )?;
            let field = |name: &str| answer.get(name).and_then(Value::as_str);
            let token = field("token").ok_or("the server's answer holds no token")?;
            // Only the token goes to stdout, so `$(krishiv auth mcp-token ...)` works.
            eprintln!(
                "token for {principal}: role {}, jti {}, valid for {} s",
                field("role").unwrap_or(role),
                field("jti").unwrap_or("-"),
                ttl.as_secs(),
            );
            if field("role").unwrap_or(role) == "viewer" {
                eprintln!(
                    "a viewer can browse catalogs and tables but cannot select from them; \
                     `--role operator` can"
                );
            }
            print_line(token)
        }
        AuthCommand::Revoke { server, what } => {
            let (body, done) = match (&what.jti, &what.principal) {
                (Some(jti), _) => (json!({"jti": jti}), format!("revoked token {jti}")),
                (None, Some(principal)) => (
                    json!({"principal": principal}),
                    format!("revoked every token of {principal} issued up to now"),
                ),
                (None, None) => return Err("give --jti or --principal".to_owned()),
            };
            server.post(REVOCATIONS_PATH, &body)?;
            print_line(&done)
        }
    }
}

fn print_line(line: &str) -> Result<(), String> {
    writeln!(std::io::stdout(), "{line}").map_err(|e| e.to_string())
}

fn init_key(file: &Path) -> Result<String, String> {
    create_key_file(file).map_err(|e| {
        if e.kind() == std::io::ErrorKind::AlreadyExists {
            format!("{} exists; a key is never overwritten", file.display())
        } else {
            format!("cannot write {}: {e}", file.display())
        }
    })
}

/// `90s`, `15m` or a number of seconds; over 15 minutes is refused, as the server would.
fn parse_ttl(text: &str) -> Result<Duration, String> {
    let (digits, unit) = match text.strip_suffix('m') {
        Some(minutes) => (minutes, 60),
        None => (text.strip_suffix('s').unwrap_or(text), 1),
    };
    let seconds = (digits.parse::<u64>().ok())
        .and_then(|n| n.checked_mul(unit))
        .filter(|s| *s > 0)
        .ok_or("expected a time such as 90s or 15m")?;
    let ttl = Duration::from_secs(seconds);
    if ttl > MAX_TTL {
        return Err("a token is valid for at most 15m".to_owned());
    }
    Ok(ttl)
}

impl AdminServer {
    /// The answer to `body`, or what the server said went wrong.
    fn post(&self, path: &str, body: &Value) -> Result<Value, String> {
        let url = endpoint(&self.server, path)?;
        let mut client = Client::builder()
            // The request carries an admin's credential: it goes to this server and nowhere else.
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(Duration::from_secs(30));
        if let Some(file) = &self.ca_file {
            let read = |e: &dyn std::fmt::Display| format!("{}: {e}", file.display());
            let pem = std::fs::read(file).map_err(|e| read(&e))?;
            for certificate in Certificate::from_pem_bundle(&pem).map_err(|e| read(&e))? {
                client = client.add_root_certificate(certificate);
            }
        }
        if let (Some(cert_file), Some(key_file)) = (&self.cert_file, &self.key_file) {
            let read = |file: &PathBuf| {
                std::fs::read(file).map_err(|e| format!("{}: {e}", file.display()))
            };
            let mut pem = read(cert_file)?;
            pem.push(b'\n');
            pem.extend(read(key_file)?);
            let identity = Identity::from_pem(&pem)
                .map_err(|e| format!("{} and {}: {e}", cert_file.display(), key_file.display()))?;
            client = client.identity(identity);
        }
        let client = client.build().map_err(|e| e.to_string())?;
        let answer = client
            .post(url)
            .header(AUTHORIZATION, self.bearer()?)
            .header(CONTENT_TYPE, "application/json")
            .body(body.to_string())
            .send()
            .map_err(|e| format!("cannot reach the server: {}", causes(&e)))?;
        let status = answer.status();
        let text = answer.text().map_err(|e| causes(&e))?;
        let value = serde_json::from_str::<Value>(&text).unwrap_or(Value::Null);
        if status.is_success() {
            return Ok(value);
        }
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(
                "the server does not serve this: it needs krishiv.mcp.http.enabled, and \
                 krishiv.mcp.issuer.enabled to mint tokens"
                    .to_owned(),
            );
        }
        let message = value.pointer("/error/message").and_then(Value::as_str);
        Err(format!(
            "{status}: {}",
            message.unwrap_or("no reason given")
        ))
    }

    fn bearer(&self) -> Result<HeaderValue, String> {
        let token = match &self.admin_token_file {
            Some(file) => {
                std::fs::read_to_string(file).map_err(|e| format!("{}: {e}", file.display()))?
            }
            None => std::env::var(ADMIN_TOKEN).map_err(|_| {
                format!("an admin's token is needed: --admin-token-file, or {ADMIN_TOKEN}")
            })?,
        };
        let token = token.trim();
        if token.is_empty() {
            return Err("the admin token is empty".to_owned());
        }
        let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| "the admin token holds a character no token has".to_owned())?;
        value.set_sensitive(true);
        Ok(value)
    }
}

/// `path` under `server`; plain `http` only to a loopback address, as the request holds a credential.
fn endpoint(server: &str, path: &str) -> Result<Url, String> {
    let mut base = Url::parse(server).map_err(|e| format!("--server {server}: {e}"))?;
    let loopback = base.host_str().is_some_and(|host| {
        host == "localhost"
            || (host.trim_start_matches('[').trim_end_matches(']'))
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    match base.scheme() {
        "https" => {}
        "http" if loopback => {}
        "http" => {
            return Err(format!(
                "--server {server}: an admin token is sent over plain http only to loopback; use https"
            ));
        }
        _ => return Err(format!("--server {server}: expected an http or https URL")),
    }
    // A proxy may serve the admin listener under a path of its own.
    let path = format!("{}{path}", base.path().trim_end_matches('/'));
    base.set_path(&path);
    base.set_query(None);
    base.set_fragment(None);
    Ok(base)
}

/// An error with its causes: reqwest's own message does not say why.
fn causes(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut next = error.source();
    while let Some(cause) = next {
        text = format!("{text}: {cause}");
        next = cause.source();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ttl_is_at_most_fifteen_minutes() {
        assert_eq!(parse_ttl("15m"), Ok(Duration::from_secs(900)));
        assert_eq!(parse_ttl("90s"), Ok(Duration::from_secs(90)));
        assert_eq!(parse_ttl("60"), Ok(Duration::from_secs(60)));
        for refused in [
            "16m",
            "901s",
            "0m",
            "",
            "m",
            "-1s",
            "1h",
            "99999999999999999999m",
        ] {
            assert!(parse_ttl(refused).is_err(), "{refused}");
        }
    }

    #[test]
    fn an_admin_token_goes_over_plain_http_only_to_loopback() {
        for server in [
            "http://127.0.0.1:8080",
            "http://[::1]:8080",
            "http://localhost:1",
            "https://db.example",
        ] {
            let url = endpoint(server, TOKENS_PATH).expect(server);
            assert_eq!(url.path(), TOKENS_PATH);
        }
        for server in [
            "http://db.example",
            "http://127.0.0.1.example",
            "ftp://127.0.0.1",
            "db:8080",
        ] {
            assert!(endpoint(server, TOKENS_PATH).is_err(), "{server}");
        }
        let url = endpoint("https://db.example/engine/?a=b#c", TOKENS_PATH).expect("a prefix");
        assert_eq!(
            url.as_str(),
            format!("https://db.example/engine{TOKENS_PATH}")
        );
    }

    /// Answers one request with `status` and `body`; the thread returns the request's head and its body.
    fn answer_one(status: &str, body: &str) -> (String, std::thread::JoinHandle<(String, Value)>) {
        use std::io::Read as _;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
        let address = format!("http://{}", listener.local_addr().expect("an address"));
        let answer = format!(
            "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        let served = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("a request");
            let (mut read, mut buffer) = (Vec::new(), [0; 1024]);
            loop {
                let n = stream.read(&mut buffer).expect("the request");
                assert!(n > 0, "the request ended early");
                read.extend_from_slice(&buffer[..n]);
                let text = String::from_utf8_lossy(&read);
                if let Some((head, sent)) = text.split_once("\r\n\r\n")
                    && let Ok(sent) = serde_json::from_str(sent)
                {
                    stream.write_all(answer.as_bytes()).expect("the answer");
                    return (head.to_owned(), sent);
                }
            }
        });
        (address, served)
    }

    #[test]
    fn mint_and_revoke_send_the_admins_token_and_report_a_refusal() {
        let dir = tempfile::tempdir().expect("a directory");
        let file = dir.path().join("admin");
        std::fs::write(&file, "admin-token\n").expect("the admin's token");
        let admin = |server| AdminServer {
            server,
            ca_file: None,
            cert_file: None,
            key_file: None,
            admin_token_file: Some(file.clone()),
        };
        let mint = |server| AuthCommand::Token {
            server: admin(server),
            principal: "ana".to_owned(),
            role: "operator".to_owned(),
            ttl: Duration::from_secs(60),
        };

        let (server, served) = answer_one("200 OK", r#"{"token":"t","jti":"j","role":"operator"}"#);
        execute(&mint(server)).expect("a token");
        let (head, body) = served.join().expect("the server");
        assert!(head.starts_with(&format!("POST {TOKENS_PATH} ")), "{head}");
        assert!(head.contains("Bearer admin-token\r\n"), "{head}");
        assert_eq!(
            body,
            json!({"principal": "ana", "role": "operator", "ttlSeconds": 60})
        );

        let (server, served) = answer_one("200 OK", "{}");
        let what = RevokeArgs {
            jti: Some("j".to_owned()),
            principal: None,
        };
        let server = admin(server);
        execute(&AuthCommand::Revoke { server, what }).expect("a revocation");
        let (head, body) = served.join().expect("the server");
        assert!(
            head.starts_with(&format!("POST {REVOCATIONS_PATH} ")),
            "{head}"
        );
        assert_eq!(body, json!({"jti": "j"}));

        let refusal = r#"{"error":{"message":"admins only"}}"#;
        let (server, served) = answer_one("403 Forbidden", refusal);
        let error = execute(&mint(server)).expect_err("a refusal");
        assert!(
            error.contains("403") && error.contains("admins only"),
            "{error}"
        );
        served.join().expect("the server");
    }

    #[test]
    fn a_key_file_is_never_overwritten() {
        let dir = tempfile::tempdir().expect("a directory");
        let file = dir.path().join("mcp.pem");
        init_key(&file).expect("a new key");
        let first = std::fs::read(&file).expect("the key");
        let error = init_key(&file).expect_err("the file exists");
        assert!(error.contains("never overwritten"), "{error}");
        assert_eq!(std::fs::read(&file).expect("the key"), first);
    }
}
