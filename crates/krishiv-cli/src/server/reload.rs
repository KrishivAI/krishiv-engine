// SPDX-License-Identifier: Apache-2.0
//! What `krishiv server` reads again on SIGHUP: the TLS files and the statement API's origins.

use std::path::PathBuf;
use std::sync::PoisonError;

use krishiv_common::config::{Config, ConfigValue, STATEMENT_ALLOWED_ORIGINS_FILE};
use krishiv_connect_server::AllowedOrigins;
use krishiv_session::auth::ServerTls;

use crate::tls_watch::SharedWatch;

/// SIGHUP, registered when installed (tokio registers a handler only when its stream is
/// created). `None` elsewhere than Unix, or when it cannot be installed.
pub(super) struct Hangups {
    #[cfg(unix)]
    signal: Option<tokio::signal::unix::Signal>,
}

impl Hangups {
    #[expect(clippy::print_stderr, reason = "CLI binary: stderr is its interface")]
    pub(super) fn install() -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let signal = signal(SignalKind::hangup()).ok();
            if signal.is_none() {
                eprintln!(
                    "krishiv server: cannot install the SIGHUP handler; TLS and origins reload is off"
                );
            }
            Self { signal }
        }
        #[cfg(not(unix))]
        {
            Self {}
        }
    }
}

/// The statement API's cross-origin list (`krishiv.statement.allowedOriginsFile`, HQ-E3) and its file, when set.
///
/// # Errors
/// The file cannot be read or holds a line that is not an origin.
pub(super) fn statement_origins(
    config: &Config,
) -> Result<Option<(PathBuf, AllowedOrigins)>, String> {
    let Some(path) = config
        .get(&STATEMENT_ALLOWED_ORIGINS_FILE)
        .and_then(ConfigValue::as_str)
        .filter(|p| !p.is_empty())
    else {
        return Ok(None);
    };
    let path = PathBuf::from(path);
    let origins = AllowedOrigins::from_file(&path).map_err(|e| e.to_string())?;
    Ok(Some((path, origins)))
}

/// On every SIGHUP (Unix; elsewhere it waits forever), reads the TLS certificate, key and client CA again, and the
/// statement API's origins file. New handshakes get the new material and new requests the new list; a failed read is
/// logged and the old material or list serves on.
#[expect(clippy::print_stderr, reason = "CLI binary: stderr is its interface")]
pub(super) async fn reload_on_hangup(
    tls: Option<(ServerTls, SharedWatch)>,
    origins: Option<(PathBuf, AllowedOrigins)>,
    hangups: Hangups,
) {
    #[cfg(unix)]
    {
        let Some(mut hangups) = hangups.signal else {
            return;
        };
        while hangups.recv().await.is_some() {
            if let Some((tls, watch)) = tls.clone() {
                let load = move || {
                    let mut watch = watch.lock().unwrap_or_else(PoisonError::into_inner);
                    watch.load_now(|| tls.reload())
                };
                match tokio::task::spawn_blocking(load).await {
                    Ok(Ok(())) => eprintln!("krishiv server: TLS files reloaded"),
                    Ok(Err(e)) => {
                        eprintln!(
                            "krishiv server: TLS reload failed, the old files stay in use: {e}"
                        );
                    }
                    Err(e) => eprintln!("krishiv server: TLS reload did not finish: {e}"),
                }
            }
            if let Some((path, origins)) = origins.clone() {
                match tokio::task::spawn_blocking(move || origins.reload(&path)).await {
                    Ok(Ok(n)) => eprintln!("krishiv server: statement origins reloaded ({n})"),
                    Ok(Err(e)) => eprintln!(
                        "krishiv server: statement origins reload failed, the old list serves on: {e}"
                    ),
                    Err(e) => {
                        eprintln!("krishiv server: statement origins reload did not finish: {e}");
                    }
                }
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (tls, origins, hangups);
        std::future::pending::<()>().await;
    }
}
