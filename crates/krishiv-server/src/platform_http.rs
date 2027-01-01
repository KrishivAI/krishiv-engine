// SPDX-License-Identifier: Apache-2.0
//! The HTTP client of `platformd`'s internal routes: `POST` of a JSON body with the compute's member token as
//! `Authorization: Bearer`, one attempt within a deadline. The session-open check and the gateway token
//! exchange share it, and so do the renewal and the close of a session grant.
//!
//! - `https://` trusts only the CA file's roots when one is set, else the system's. No proxy, no redirect: the
//!   token goes only to the address the server was started with.
//! - The token file is read for every call, so a rotated member token needs no restart; it is never logged.
//!   The CA file is stat'ed on every call and the client rebuilt when it changed (a bad new file keeps the
//!   last good client).

use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use krishiv_common::config::{PLATFORM_ACCESS_CHECK_CA_FILE, PLATFORM_ACCESS_CHECK_URL};
use krishiv_common::error::KrishivError;
use reqwest::StatusCode;

use crate::access_check::{AccessCheckConfig, invalid};

/// The largest answer body read; a longer one is an error.
pub(crate) const MAX_BODY: usize = 64 * 1024;

/// A client for one route of the platform (module docs).
#[derive(Debug)]
pub(crate) struct PlatformClient {
    /// What the client is for, in its log lines.
    what: &'static str,
    client: Mutex<Built>,
    url: String,
    token_file: PathBuf,
    ca_file: Option<PathBuf>,
    timeout: Duration,
}

/// The client and the stamp of the CA file it was built from (`None` without a CA file).
#[derive(Debug)]
struct Built {
    client: reqwest::Client,
    ca_stamp: Option<FileStamp>,
}

/// What tells a rewritten CA file: its modification time and length.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FileStamp {
    modified: Option<SystemTime>,
    len: u64,
}

impl FileStamp {
    fn of(path: &Path) -> std::io::Result<Self> {
        let meta = std::fs::metadata(path)?;
        Ok(Self {
            modified: meta.modified().ok(),
            len: meta.len(),
        })
    }
}

impl PlatformClient {
    /// A client that posts to `url` with the member token and the roots of `config`.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` when the CA file cannot be read or holds no certificate, or
    /// the client cannot be built.
    pub(crate) fn new(
        what: &'static str,
        url: String,
        config: &AccessCheckConfig,
        timeout: Duration,
    ) -> Result<Self, KrishivError> {
        let built = build(&url, config.ca_file.as_deref(), timeout)?;
        Ok(Self {
            what,
            client: Mutex::new(built),
            url,
            token_file: config.token_file.clone(),
            ca_file: config.ca_file.clone(),
            timeout,
        })
    }

    /// The file of the member token, for a message that names it.
    pub(crate) fn token_file(&self) -> &Path {
        &self.token_file
    }

    /// The client to call with. The platform rewrites the CA file in place during the member's
    /// life (computes.md `update_trust`), so a changed file builds a new client; a file that no
    /// longer reads (a missing one included) or holds no certificate keeps the last good client,
    /// logged once per change.
    fn client(&self) -> reqwest::Client {
        let what = self.what;
        let mut built = self.client.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(path) = &self.ca_file {
            let now = match FileStamp::of(path) {
                Ok(stamp) => Some(stamp),
                Err(e) => {
                    if built.ca_stamp.take().is_some() {
                        tracing::warn!(
                            target: "krishiv::connect",
                            ca_file = %path.display(),
                            error = %e,
                            "{what}: the CA file cannot be read; the last good one serves on"
                        );
                    }
                    None
                }
            };
            if now.is_some() && now != built.ca_stamp {
                match build(&self.url, Some(path), self.timeout) {
                    Ok(fresh) => {
                        tracing::info!(
                            target: "krishiv::connect",
                            ca_file = %path.display(),
                            "{what}: the CA file changed; client rebuilt"
                        );
                        *built = fresh;
                    }
                    Err(e) => {
                        tracing::warn!(
                            target: "krishiv::connect",
                            ca_file = %path.display(),
                            error = %e,
                            "{what}: the changed CA file is not usable; the last good one serves on"
                        );
                        built.ca_stamp = now;
                    }
                }
            }
        }
        built.client.clone()
    }

    /// The CA file stamp the current client was built from (tests).
    #[cfg(test)]
    pub(crate) fn built_stamp(&self) -> Option<(Option<SystemTime>, u64)> {
        self.client
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .ca_stamp
            .as_ref()
            .map(|s| (s.modified, s.len))
    }

    /// The route the client was made for.
    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    /// [`Self::post_to`] the route the client was made for.
    ///
    /// # Errors
    /// See [`Self::post_to`].
    pub(crate) async fn post(
        &self,
        body: String,
        limit: Duration,
    ) -> Result<(StatusCode, Vec<u8>), String> {
        self.post_to(&self.url, body, limit).await
    }

    /// Posts `body` to `url`, a route of the same host, within `limit`, which cannot be longer than the client's own deadline. Returns the status,
    /// and the answer's body when the status is 200 (another status's body is not read).
    ///
    /// # Errors
    /// Why the platform did not answer. The text holds no token.
    pub(crate) async fn post_to(
        &self,
        url: &str,
        body: String,
        limit: Duration,
    ) -> Result<(StatusCode, Vec<u8>), String> {
        let token = tokio::fs::read_to_string(&self.token_file)
            .await
            .map_err(|e| format!("cannot read the member token file: {e}"))?;
        let token = token.trim();
        if token.is_empty() {
            return Err("the member token file is empty".to_owned());
        }
        let mut response = self
            .client()
            .post(url)
            .timeout(limit.min(self.timeout))
            .bearer_auth(token)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|e| format!("request failed: {e}"))?;
        let status = response.status();
        let mut body = Vec::new();
        if status != StatusCode::OK {
            return Ok((status, body));
        }
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| format!("reading the answer failed: {e}"))?
        {
            if body.len() + chunk.len() > MAX_BODY {
                return Err("the answer is too long".to_owned());
            }
            body.extend_from_slice(&chunk);
        }
        Ok((status, body))
    }
}

/// The client for `url`, trusting only `ca_file`'s roots when set, and the stamp of that file.
fn build(url: &str, ca_file: Option<&Path>, timeout: Duration) -> Result<Built, KrishivError> {
    let ca_stamp = ca_file.and_then(|p| FileStamp::of(p).ok());
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .https_only(url.starts_with("https://"));
    if let Some(path) = ca_file {
        let shown = path.display().to_string();
        let pem = std::fs::read(path).map_err(|e| {
            invalid(
                &PLATFORM_ACCESS_CHECK_CA_FILE,
                &shown,
                &format!("cannot read it: {e}"),
            )
        })?;
        let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|_| {
            invalid(
                &PLATFORM_ACCESS_CHECK_CA_FILE,
                &shown,
                "it is not a PEM bundle of certificates",
            )
        })?;
        if certs.is_empty() {
            return Err(invalid(
                &PLATFORM_ACCESS_CHECK_CA_FILE,
                &shown,
                "it holds no certificate",
            ));
        }
        builder = builder.tls_certs_only(certs);
    }
    let client = builder.build().map_err(|e| {
        invalid(
            &PLATFORM_ACCESS_CHECK_URL,
            "<redacted>",
            &format!("cannot build the HTTP client: {e}"),
        )
    })?;
    Ok(Built { client, ca_stamp })
}
