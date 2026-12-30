// SPDX-License-Identifier: Apache-2.0
//! `krishiv container-entrypoint [COMMAND...]`: how the container image starts `krishiv`. It is
//! not a command to type, so it is not in the help: it turns into another command line.
//!
//! `krishiv server` refuses to bind `0.0.0.0` without authentication and TLS (ADR 0046), so for
//! `server` (the default) this supplies both and adds `--host 0.0.0.0`:
//!
//! - token: `KRISHIV_AUTH_TOKEN`, else the file `KRISHIV_AUTH_TOKEN_FILE` (default
//!   `/run/secrets/krishiv_token`), else a random one, generated and printed once. It
//!   authenticates as an admin principal.
//! - TLS: `KRISHIV_TLS_CERT` and `KRISHIV_TLS_KEY` (default `/etc/krishiv/tls/{cert,key}.pem`)
//!   if both are readable, else a self-signed certificate (`localhost`, `127.0.0.1`, the
//!   container's host name), generated on first start under `KRISHIV_TLS_DIR` (default
//!   `/var/lib/krishiv/tls`).
//!
//! Any other command, and `server` with its own `--conf` for authentication or TLS, runs as given.
//! With `KRISHIV_KEEP_SECURITY=true` such a `server` gets the token and the certificate too, before
//! its own settings: for a caller that adds to the image's set-up (the cluster operator).
//!
//! `KRISHIV_SETTINGS_FILE` names a file of more settings for `server`, one `KEY=VALUE` a line. A setting on the
//! command line wins over the file's. With `KRISHIV_SETTINGS_ALLOWED` set, even to nothing, the file may hold a
//! setting of authentication, TLS or the shutdown time only when a line of that variable names it: whoever writes the
//! file is then not whoever runs the container.
//! `KRISHIV_TLS_NAMES` is a comma-separated list of more names for the generated certificate.

use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use jiff::tz::TimeZone;
use jiff::{Timestamp, ToSpan, civil::Date};

/// The first argument that selects this module.
const COMMAND: &str = "container-entrypoint";
/// How long a generated certificate, and by default a token, is good for.
const DAYS: i64 = 365;

const TOKEN_FILE: &str = "/run/secrets/krishiv_token";
const TLS_CERT: &str = "/etc/krishiv/tls/cert.pem";
const TLS_KEY: &str = "/etc/krishiv/tls/key.pem";
const STATE_DIR: &str = "/var/lib/krishiv/tls";

/// The settings that decide who may connect and how the server stops, in lower case.
const RESERVED: [&str; 4] = [
    "krishiv.auth.",
    "krishiv.server.tls.",
    "spark.connect.authenticate.",
    "krishiv.server.shutdowntimeout",
];

/// A command line for `krishiv`: `args` (with the program name) unless its first argument is
/// `container-entrypoint`, in which case the command the container is to run. `env` reads the
/// environment; an empty variable counts as unset.
///
/// # Errors
///
/// A message for the operator when a named secret or certificate cannot be read, or the state
/// directory cannot be written.
pub(crate) fn rewrite(
    args: Vec<OsString>,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Vec<OsString>, String> {
    if args.get(1).is_none_or(|a| a != COMMAND) {
        return Ok(args);
    }
    let mut args = args.into_iter();
    let program = args.next().unwrap_or_else(|| "krishiv".into());
    let rest: Vec<OsString> = args.skip(1).collect();
    let mut out = vec![program];
    if rest.first().is_some_and(|c| c != "server" && !c.is_empty()) {
        out.extend(rest);
        return Ok(out);
    }
    let given = rest.get(1..).unwrap_or_default();
    out.push("server".into());
    if !given.iter().any(|a| {
        let a = a.to_string_lossy();
        a == "--host" || a.starts_with("--host=")
    }) {
        out.extend(["--host".into(), "0.0.0.0".into()]);
    }
    // Set to nothing, it allows nothing: only this variable tells the two apart.
    let allowed = env("KRISHIV_SETTINGS_ALLOWED");
    let env = |name: &str| env(name).filter(|v| !v.is_empty());
    let settings = match env("KRISHIV_SETTINGS_FILE") {
        Some(file) => file_settings(&file, allowed.as_deref())?,
        None => Vec::new(),
    };
    let keep = match env("KRISHIV_KEEP_SECURITY").as_deref() {
        None | Some("false") => false,
        Some("true") => true,
        Some(other) => {
            return Err(format!(
                "KRISHIV_KEEP_SECURITY is `{other}`: it takes `true` or `false`"
            ));
        }
    };
    // The caller configures authentication or TLS: add nothing but the bind address.
    let own = given.iter().any(|a| is_own_security(&a.to_string_lossy()))
        || settings.iter().any(|(key, _)| is_own_security(key));
    if keep || !own {
        for conf in security(&env)? {
            out.extend(["--conf".into(), conf.into()]);
        }
    }
    for (key, value) in settings {
        // Left out rather than given twice: not every reader of the settings lets the last one win.
        let on_the_line = given.iter().any(|a| {
            let a = a.to_string_lossy();
            let a = a.strip_prefix("--conf=").unwrap_or(&a);
            a.split_once('=').is_some_and(|(given, _)| given == key)
        });
        if !on_the_line {
            out.extend(["--conf".into(), format!("{key}={value}").into()]);
        }
    }
    out.extend_from_slice(given);
    Ok(out)
}

/// The settings in `file`. Blank lines and lines that start with `#` are left out.
fn file_settings(file: &str, allowed: Option<&str>) -> Result<Vec<(String, String)>, String> {
    let text = fs::read_to_string(file)
        .map_err(|e| format!("cannot read the settings file {file}: {e}"))?;
    let mut settings: Vec<(String, String)> = Vec::new();
    for (number, line) in (1..).zip(text.lines()) {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let at = format!("{file} line {number}");
        // The line itself is not shown: it may hold what should have been a secret reference.
        let (key, value) = line
            .split_once('=')
            .map(|(key, value)| (key.trim(), value.trim()))
            .filter(|(key, _)| key.starts_with("krishiv.") || key.starts_with("spark."))
            .ok_or_else(|| {
                format!("{at}: a setting is KEY=VALUE, and KEY starts with krishiv. or spark.")
            })?;
        if settings.iter().any(|(known, _)| known == key) {
            return Err(format!("{at}: {key} is set twice"));
        }
        if allowed.is_some_and(|allowed| !may_set(key, value, allowed)) {
            return Err(format!("{at}: {key} may not be set in this file"));
        }
        settings.push((key.to_owned(), value.to_owned()));
    }
    Ok(settings)
}

/// Whether a settings file may set `key`. Each line of `allowed` is `NAME`, `NAME=VALUE` or `PREFIX.*`.
fn may_set(key: &str, value: &str, allowed: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    // Services and probes use fixed ports and give no client certificate, whatever the list says.
    if lower == "krishiv.connect.port"
        || (lower == "krishiv.auth.clientcertificates" && value.eq_ignore_ascii_case("required"))
    {
        return false;
    }
    if !RESERVED.iter().any(|prefix| lower.starts_with(prefix)) {
        return true;
    }
    // A token is an identity of its own: no list allows one.
    !lower.starts_with("krishiv.auth.tokens.")
        && lower != "spark.connect.authenticate.token"
        && allowed.lines().any(|item| match item.split_once('=') {
            Some((name, only)) => name == key && only == value,
            None => match item.strip_suffix('*') {
                Some(prefix) => prefix.ends_with('.') && key.starts_with(prefix),
                None => item == key,
            },
        })
}

/// Whether an argument sets authentication or TLS.
fn is_own_security(arg: &str) -> bool {
    let key = arg.strip_prefix("--conf=").unwrap_or(arg);
    [
        "krishiv.auth.",
        "krishiv.server.tls.",
        "spark.connect.authenticate.",
    ]
    .iter()
    .any(|prefix| key.starts_with(prefix))
}

/// The settings giving the server a token and a certificate, making either if need be.
fn security(env: &dyn Fn(&str) -> Option<String>) -> Result<Vec<String>, String> {
    let state = PathBuf::from(env("KRISHIV_TLS_DIR").unwrap_or_else(|| STATE_DIR.to_owned()));
    let secret = token(env, &state)?;
    let (cert, key) = certificate(env, &state)?;
    // A static service token must say when it stops working: default one year, like the certificate.
    let expires = match env("KRISHIV_AUTH_TOKEN_EXPIRES") {
        Some(date) => date,
        None => last_day()?.to_string(),
    };
    let roots = env("KRISHIV_ALLOWED_ROOTS").unwrap_or_else(|| "/data".to_owned());
    Ok(vec![
        format!("krishiv.server.tls.certFile={cert}"),
        format!("krishiv.server.tls.keyFile={key}"),
        format!("krishiv.auth.tokens.docker.secret={secret}"),
        "krishiv.auth.tokens.docker.principal=docker".to_owned(),
        "krishiv.auth.tokens.docker.kind=service".to_owned(),
        "krishiv.auth.tokens.docker.role=admin".to_owned(),
        format!("krishiv.auth.principals.docker.expires={expires}"),
        format!("krishiv.io.local.allowedRoots={roots}"),
    ])
}

/// The server's secret reference for the token. A secret file is copied to a private file we
/// own: Docker and compose mount secrets as root-owned 0444 or 0400, which the server refuses
/// (group/other bits) or this user cannot read.
fn token(env: &dyn Fn(&str) -> Option<String>, state: &Path) -> Result<String, String> {
    if env("KRISHIV_AUTH_TOKEN").is_some() {
        return Ok("env:KRISHIV_AUTH_TOKEN".to_owned());
    }
    let named = env("KRISHIV_AUTH_TOKEN_FILE");
    let source = PathBuf::from(named.as_deref().unwrap_or(TOKEN_FILE));
    let copy = match fs::read(&source) {
        Ok(token) if !token.is_empty() => {
            let copy = state.join("token.secret");
            make_dir(state)?;
            write_file(&copy, &token, 0o600)?;
            return Ok(format!("file:{}", copy.display()));
        }
        _ if named.is_some() || source.exists() => {
            return Err(format!(
                "the token file {} is not readable by this container's user or is empty (mount it \
                 readable, e.g. compose secret uid: \"10001\", mode: 0400)",
                source.display()
            ));
        }
        _ => state.join("token"),
    };
    make_dir(state)?;
    if fs::metadata(&copy).map_or(true, |m| m.len() == 0) {
        let token = random_token()?;
        write_file(&copy, token.as_bytes(), 0o600)?;
        say(&format!(
            "no KRISHIV_AUTH_TOKEN and no token file: generated a token in {}: {token}",
            copy.display()
        ));
    }
    set_mode(&copy, 0o600)?;
    Ok(format!("file:{}", copy.display()))
}

/// 24 random bytes in hex.
fn random_token() -> Result<String, String> {
    let mut bytes = [0u8; 24];
    getrandom::fill(&mut bytes).map_err(|e| format!("cannot generate a token: {e}"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// The certificate and key files the server is to use.
fn certificate(
    env: &dyn Fn(&str) -> Option<String>,
    state: &Path,
) -> Result<(String, String), String> {
    let named = (env("KRISHIV_TLS_CERT"), env("KRISHIV_TLS_KEY"));
    let cert = named.0.clone().unwrap_or_else(|| TLS_CERT.to_owned());
    let key = named.1.clone().unwrap_or_else(|| TLS_KEY.to_owned());
    if readable(&cert) && readable(&key) {
        return Ok((cert, key));
    }
    if named.0.is_some() || named.1.is_some() {
        return Err(format!(
            "KRISHIV_TLS_CERT/KRISHIV_TLS_KEY are set but {cert} or {key} is not readable"
        ));
    }
    let cert = state.join("cert.pem");
    let key = state.join("key.pem");
    let shown = (cert.display().to_string(), key.display().to_string());
    if !(readable(&shown.0) && readable(&shown.1)) {
        make_dir(state)?;
        let host = fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default();
        let more = env("KRISHIV_TLS_NAMES").unwrap_or_default();
        let (cert_pem, key_pem) = self_signed(host.trim(), &more)?;
        write_file(&key, key_pem.as_bytes(), 0o600)?;
        write_file(&cert, cert_pem.as_bytes(), 0o644)?;
        say(&format!(
            "generated a self-signed certificate: {} (copy it out to trust it: docker cp \
             <container>:{} .)",
            shown.0, shown.0
        ));
    }
    Ok(shown)
}

/// A certificate and its key, in PEM, for `localhost`, `127.0.0.1`, `host` and the comma-separated names `more`.
fn self_signed(host: &str, more: &str) -> Result<(String, String), String> {
    let fail = |e: rcgen::Error| format!("cannot generate a certificate: {e}");
    let mut names = vec!["localhost".to_owned(), "127.0.0.1".to_owned()];
    for name in std::iter::once(host).chain(more.split(',')).map(str::trim) {
        if !name.is_empty() && !names.iter().any(|known| known == name) {
            names.push(name.to_owned());
        }
    }
    let mut params = rcgen::CertificateParams::new(names).map_err(fail)?;
    // The image smoke test (.github/scripts/docker-smoke.sh) is the gate for any change to the
    // certificate's extensions: rustls and OpenSSL accept more than the gRPC clients' BoringSSL does.
    // No keyUsage extension: a self-signed leaf the client trusts as its own anchor fails BoringSSL's
    // issuer check ("unable to get local issuer certificate") when keyUsage lacks keyCertSign.
    params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    params.distinguished_name = rcgen::DistinguishedName::new();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "localhost");
    let today = Timestamp::now().to_zoned_datetime(TimeZone::UTC).date();
    let yesterday = today.yesterday().map_err(|e| e.to_string())?;
    let (year, month, day) = ymd(yesterday);
    params.not_before = rcgen::date_time_ymd(year, month, day);
    let (year, month, day) = ymd(last_day()?);
    params.not_after = rcgen::date_time_ymd(year, month, day);
    let key = rcgen::KeyPair::generate().map_err(fail)?;
    let cert = params.self_signed(&key).map_err(fail)?;
    Ok((cert.pem(), key.serialize_pem()))
}

/// The date [`DAYS`] from today, UTC.
fn last_day() -> Result<Date, String> {
    Timestamp::now()
        .to_zoned_datetime(TimeZone::UTC)
        .date()
        .checked_add(DAYS.days())
        .map_err(|e| format!("the clock is out of range: {e}"))
}

/// `date` as the arguments of `rcgen::date_time_ymd`.
fn ymd(date: Date) -> (i32, u8, u8) {
    (
        i32::from(date.year()),
        date.month().unsigned_abs(),
        date.day().unsigned_abs(),
    )
}

fn readable(path: &str) -> bool {
    File::open(path).is_ok_and(|f| f.metadata().is_ok_and(|m| m.is_file()))
}

/// The state directory, private when this creates it.
fn make_dir(dir: &Path) -> Result<(), String> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .map_err(|e| format!("cannot create {}: {e}", dir.display()))
}

/// Replace `path` with a new file of `mode`, which never exists with a wider one.
fn write_file(path: &Path, content: &[u8], mode: u32) -> Result<(), String> {
    let write = || -> io::Result<()> {
        match fs::remove_file(path) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode)
            .open(path)?
            .write_all(content)
    };
    write().map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    // The umask may have narrowed it: a certificate is meant to be copied out.
    set_mode(path, mode)
}

fn set_mode(path: &Path, mode: u32) -> Result<(), String> {
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
        .map_err(|e| format!("cannot set the mode of {}: {e}", path.display()))
}

#[expect(clippy::print_stderr, reason = "CLI binary: stderr is its interface")]
fn say(message: &str) {
    eprintln!("krishiv-image: {message}");
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;

    fn line(args: &[&str], env: &[(&str, &str)]) -> Result<Vec<String>, String> {
        let env: HashMap<&str, &str> = env.iter().copied().collect();
        let args = ["krishiv", COMMAND]
            .iter()
            .chain(args)
            .map(OsString::from)
            .collect();
        rewrite(args, &|name| env.get(name).map(|v| (*v).to_owned())).map(|out| {
            out.iter()
                .map(|a| a.to_string_lossy().into_owned())
                .collect()
        })
    }

    /// The value of the `--conf` setting `key`.
    fn conf<'a>(line: &'a [String], key: &str) -> &'a str {
        line.iter()
            .find_map(|a| a.strip_prefix(key)?.strip_prefix('='))
            .unwrap_or_else(|| panic!("no {key} in {line:?}"))
    }

    fn mode(path: impl AsRef<Path>) -> u32 {
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn other_command_lines_are_left_alone() {
        let args: Vec<OsString> = ["krishiv", "sql", "-e", "SELECT 1"]
            .map(OsString::from)
            .to_vec();
        assert_eq!(rewrite(args.clone(), &|_| None), Ok(args));
        assert_eq!(
            line(&["sql", "-e", "SELECT 1"], &[]).unwrap(),
            ["krishiv", "sql", "-e", "SELECT 1"]
        );
        assert_eq!(line(&["--version"], &[]).unwrap(), ["krishiv", "--version"]);
    }

    #[test]
    fn a_settings_file_is_added_before_the_command_line() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("engine.conf");
        let file = file.to_str().unwrap();
        let tls = dir.path().join("tls");
        let with = |text: &str, args: &[&str], more: &[(&str, &str)]| {
            fs::write(file, text).unwrap();
            let mut env = vec![
                ("KRISHIV_SETTINGS_FILE", file),
                ("KRISHIV_TLS_DIR", tls.to_str().unwrap()),
            ];
            env.extend(more);
            line(args, &env)
        };
        let text = "# a comment\n\nspark.a = x=y\nkrishiv.b=file\n";
        let got = with(text, &["server", "--conf", "krishiv.b=line"], &[]).unwrap();
        assert_eq!(conf(&got, "spark.a"), "x=y");
        assert_eq!(conf(&got, "krishiv.b"), "line");
        assert!(!got.iter().any(|a| a == "krishiv.b=file"));
        // The image still adds its own token, unless the file brings authentication.
        conf(&got, "krishiv.auth.tokens.docker.secret");
        let own = "krishiv.auth.clientCa=file:/ca\n";
        let got = with(own, &["server"], &[]).unwrap();
        assert_eq!(got[4..], ["--conf", "krishiv.auth.clientCa=file:/ca"]);

        let nothing = [("KRISHIV_SETTINGS_ALLOWED", "")];
        with(text, &["server"], &nothing).unwrap();
        for reserved in [
            own,
            "spark.connect.authenticate.token=t",
            "krishiv.server.tls.certFile=/c",
            "krishiv.server.shutdownTimeout=1s",
        ] {
            let error = with(reserved, &["server"], &nothing).unwrap_err();
            assert!(error.contains("may not be set"), "{error}");
        }
        // No list allows a token.
        let all = [("KRISHIV_SETTINGS_ALLOWED", "spark.connect.authenticate.*")];
        let error = with("spark.connect.authenticate.token=t", &["server"], &all).unwrap_err();
        assert!(error.contains("may not be set"), "{error}");
        let some = [(
            "KRISHIV_SETTINGS_ALLOWED",
            "krishiv.auth.clientCa\nkrishiv.auth.clientCertificates=optional\nkrishiv.auth.*",
        )];
        with(own, &["server"], &some).unwrap();
        with("krishiv.auth.mtls.x=1", &["server"], &some).unwrap();
        with("krishiv.auth.tokens.a.secret=env:T", &["server"], &some).unwrap_err();
        let one = [(
            "KRISHIV_SETTINGS_ALLOWED",
            "krishiv.auth.clientCertificates=optional",
        )];
        with(
            "krishiv.auth.clientCertificates=optional",
            &["server"],
            &one,
        )
        .unwrap();
        with(
            "krishiv.auth.clientCertificates=required",
            &["server"],
            &one,
        )
        .unwrap_err();

        for wrong in ["krishiv.a", "other=1", "krishiv.a=1\nkrishiv.a=2"] {
            with(wrong, &["server"], &[]).unwrap_err();
        }
        fs::remove_file(file).unwrap();
        let error = line(&["server"], &[("KRISHIV_SETTINGS_FILE", file)]).unwrap_err();
        assert!(error.contains(file), "{error}");
    }

    #[test]
    fn own_authentication_or_tls_only_gets_the_bind_address() {
        for own in [
            "krishiv.auth.tokens.a.secret=env:T",
            "--conf=krishiv.server.tls.certFile=/c",
            "spark.connect.authenticate.token=t",
        ] {
            let got = line(&["server", "--conf", own], &[]).unwrap();
            assert_eq!(
                got,
                ["krishiv", "server", "--host", "0.0.0.0", "--conf", own]
            );
        }
        let given = ["server", "--host=127.0.0.1", "--conf=krishiv.auth.x=y"];
        let got = line(&given, &[]).unwrap();
        assert_eq!(got[1..], given);
    }

    #[test]
    fn a_caller_can_add_to_the_authentication_of_the_image() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_str().unwrap();
        let own = "krishiv.auth.clientCertificates=optional";
        let given = ["server", "--conf", own];
        let env = |keep| [("KRISHIV_TLS_DIR", state), ("KRISHIV_KEEP_SECURITY", keep)];
        let got = line(&given, &env("true")).unwrap();
        assert!(conf(&got, "krishiv.auth.tokens.docker.secret").starts_with("file:"));
        assert!(conf(&got, "krishiv.server.tls.certFile").ends_with("cert.pem"));
        // The caller's own settings come last.
        assert_eq!(got[got.len() - 2..], ["--conf", own]);

        for off in ["", "false"] {
            let got = line(&given, &env(off)).unwrap();
            assert_eq!(got[1..], ["server", "--host", "0.0.0.0", "--conf", own]);
        }
        let error = line(&given, &env("yes")).unwrap_err();
        assert!(error.contains("KRISHIV_KEEP_SECURITY"), "{error}");
    }

    #[test]
    fn a_first_start_makes_a_token_and_a_certificate_and_keeps_them() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("tls");
        let env = [
            ("KRISHIV_TLS_DIR", state.to_str().unwrap()),
            ("KRISHIV_AUTH_TOKEN", ""),
        ];
        // The date is read before and after the run: UTC midnight may pass between them.
        let day_before = last_day().unwrap().to_string();
        // No command is `server`.
        let got = line(&[], &env).unwrap();
        assert_eq!(got[1..4], ["server", "--host", "0.0.0.0"]);
        let token = state.join("token");
        assert_eq!(
            conf(&got, "krishiv.auth.tokens.docker.secret"),
            format!("file:{}", token.display())
        );
        let first = fs::read_to_string(&token).unwrap();
        assert_eq!(first.len(), 48);
        assert!(first.bytes().all(|b| b.is_ascii_hexdigit()));
        let cert = state.join("cert.pem");
        let key = state.join("key.pem");
        assert_eq!(
            conf(&got, "krishiv.server.tls.certFile"),
            cert.to_str().unwrap()
        );
        assert_eq!(
            conf(&got, "krishiv.server.tls.keyFile"),
            key.to_str().unwrap()
        );
        assert_eq!(
            [mode(&token), mode(&key), mode(&cert), mode(&state)],
            [0o600, 0o600, 0o644, 0o700]
        );
        let pem = fs::read_to_string(&cert).unwrap();
        assert!(pem.starts_with("-----BEGIN CERTIFICATE-----"), "{pem}");
        assert!(fs::read_to_string(&key).unwrap().contains("PRIVATE KEY"));
        assert_eq!(conf(&got, "krishiv.io.local.allowedRoots"), "/data");
        let expires = conf(&got, "krishiv.auth.principals.docker.expires");
        assert!(
            expires == day_before || expires == last_day().unwrap().to_string(),
            "{expires}"
        );

        assert_eq!(line(&["server"], &env).unwrap(), got);
        assert_eq!(fs::read_to_string(&token).unwrap(), first);
        assert_eq!(fs::read_to_string(&cert).unwrap(), pem);
    }

    /// The generated pair is a working server identity: a client trusting only the certificate
    /// completes a handshake for each name the certificate carries.
    #[test]
    fn the_generated_certificate_serves_its_names() {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};

        let (cert_pem, key_pem) = self_signed("krishiv-host", "a.b.svc, krishiv-host").unwrap();
        let cert = CertificateDer::from_pem_slice(cert_pem.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(key_pem.as_bytes()).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let server = Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![cert.clone()], key)
                .unwrap(),
        );
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert).unwrap();
        let client = Arc::new(
            rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth(),
        );
        for name in ["localhost", "127.0.0.1", "krishiv-host", "a.b.svc"] {
            let name = ServerName::try_from(name.to_owned()).unwrap();
            let mut c = rustls::ClientConnection::new(Arc::clone(&client), name).unwrap();
            let mut s = rustls::ServerConnection::new(Arc::clone(&server)).unwrap();
            for _ in 0..10 {
                if !c.is_handshaking() && !s.is_handshaking() {
                    break;
                }
                let mut wire = Vec::new();
                c.write_tls(&mut wire).unwrap();
                s.read_tls(&mut wire.as_slice()).unwrap();
                s.process_new_packets().unwrap();
                let mut wire = Vec::new();
                s.write_tls(&mut wire).unwrap();
                c.read_tls(&mut wire.as_slice()).unwrap();
                c.process_new_packets().unwrap();
            }
            assert!(!c.is_handshaking() && !s.is_handshaking());
            assert_eq!(
                c.negotiated_key_exchange_group()
                    .map(rustls::crypto::SupportedKxGroup::name),
                Some(rustls::NamedGroup::X25519MLKEM768)
            );
        }
    }

    #[test]
    fn the_environment_and_the_users_arguments_are_taken() {
        let dir = tempfile::tempdir().unwrap();
        let cert = dir.path().join("c.pem");
        let key = dir.path().join("k.pem");
        fs::write(&cert, "c").unwrap();
        fs::write(&key, "k").unwrap();
        let env = [
            ("KRISHIV_AUTH_TOKEN", "t"),
            ("KRISHIV_TLS_CERT", cert.to_str().unwrap()),
            ("KRISHIV_TLS_KEY", key.to_str().unwrap()),
            ("KRISHIV_AUTH_TOKEN_EXPIRES", "2030-01-01"),
            ("KRISHIV_ALLOWED_ROOTS", "/a,/b"),
            // Not used: nothing has to be made.
            ("KRISHIV_TLS_DIR", "/nonexistent/state"),
        ];
        let got = line(&["server", "--port", "9000"], &env).unwrap();
        assert_eq!(
            conf(&got, "krishiv.auth.tokens.docker.secret"),
            "env:KRISHIV_AUTH_TOKEN"
        );
        assert_eq!(
            conf(&got, "krishiv.server.tls.certFile"),
            cert.to_str().unwrap()
        );
        assert_eq!(
            conf(&got, "krishiv.auth.principals.docker.expires"),
            "2030-01-01"
        );
        assert_eq!(conf(&got, "krishiv.io.local.allowedRoots"), "/a,/b");
        // Last, so they override.
        assert_eq!(got[got.len() - 2..], ["--port", "9000"]);
    }

    #[test]
    fn a_token_file_is_copied_to_a_private_file() {
        let dir = tempfile::tempdir().unwrap();
        let secret = dir.path().join("secret");
        fs::write(&secret, "from-a-file").unwrap();
        set_mode(&secret, 0o444).unwrap();
        let state = dir.path().join("tls");
        let env = [
            ("KRISHIV_AUTH_TOKEN_FILE", secret.to_str().unwrap()),
            ("KRISHIV_TLS_DIR", state.to_str().unwrap()),
        ];
        // Twice: a restart replaces the copy.
        for _ in 0..2 {
            let got = line(&["server"], &env).unwrap();
            let copy = state.join("token.secret");
            assert_eq!(
                conf(&got, "krishiv.auth.tokens.docker.secret"),
                format!("file:{}", copy.display())
            );
            assert_eq!(fs::read_to_string(&copy).unwrap(), "from-a-file");
            assert_eq!(mode(&copy), 0o600);
        }
    }

    #[test]
    fn what_was_named_and_cannot_be_read_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_str().unwrap();
        let empty = dir.path().join("empty");
        fs::write(&empty, "").unwrap();
        for file in [empty.to_str().unwrap(), "/nonexistent/token"] {
            let env = [
                ("KRISHIV_AUTH_TOKEN_FILE", file),
                ("KRISHIV_TLS_DIR", state),
            ];
            let err = line(&["server"], &env).unwrap_err();
            assert!(err.contains(file) && err.contains("not readable"), "{err}");
        }
        for name in ["KRISHIV_TLS_CERT", "KRISHIV_TLS_KEY"] {
            let env = [
                ("KRISHIV_AUTH_TOKEN", "t"),
                ("KRISHIV_TLS_DIR", state),
                (name, "/nonexistent/pem"),
            ];
            let err = line(&["server"], &env).unwrap_err();
            assert!(
                err.contains("/nonexistent/pem") && err.contains("are set"),
                "{err}"
            );
        }
    }

    #[test]
    fn a_state_directory_that_cannot_be_made_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        fs::write(&file, "x").unwrap();
        let under = file.join("tls");
        let env = [("KRISHIV_TLS_DIR", under.to_str().unwrap())];
        let err = line(&["server"], &env).unwrap_err();
        assert!(err.starts_with("cannot create "), "{err}");
    }

    #[test]
    fn no_list_allows_what_would_break_the_services_or_probes() {
        let allowed = "krishiv.connect.port\nkrishiv.auth.*";
        assert!(!may_set("krishiv.connect.port", "1", allowed));
        assert!(!may_set(
            "krishiv.auth.clientCertificates",
            "Required",
            allowed
        ));
        assert!(may_set(
            "krishiv.auth.clientCertificates",
            "optional",
            allowed
        ));
    }
}
