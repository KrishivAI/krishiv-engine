// SPDX-License-Identifier: Apache-2.0
//! The HTTP transport of the OpenLineage sink: one `POST` per run event, on the sink's own thread. No
//! message names the URL or what the receiver answered, which may both hold credentials.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use reqwest::StatusCode;
use reqwest::blocking::Client;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use serde_json::Value;

const TIMEOUT: Duration = Duration::from_secs(10);
/// The waits before the second and the third try.
const BACKOFF: [Duration; 2] = [Duration::from_millis(200), Duration::from_secs(1)];

#[derive(Debug)]
pub(super) struct Http {
    url: String,
    /// The file with the `Authorization` header's value, read again for each event so that a rotated
    /// token is used without a restart.
    auth: Option<PathBuf>,
    timeout: Duration,
    /// Built on the sink's thread: a blocking client cannot be built on an async one.
    client: Mutex<Option<Client>>,
    /// The last event was given up: the next ones get one try each until one arrives, so that a dead
    /// receiver does not hold the queue for three timeouts per event.
    down: AtomicBool,
}

/// Why one try failed, and whether another may succeed.
struct Failure {
    why: String,
    retry: bool,
}

impl Failure {
    fn last(why: &str) -> Self {
        Self {
            why: why.to_owned(),
            retry: false,
        }
    }
}

impl Http {
    pub(super) fn new(url: String, auth: Option<PathBuf>) -> Self {
        Self {
            url,
            auth,
            timeout: TIMEOUT,
            client: Mutex::new(None),
            down: AtomicBool::new(false),
        }
    }

    #[cfg(test)]
    pub(super) fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sends the events of one run in order; `false` at the first that is given up, and the rest is not
    /// sent.
    pub(super) fn send(&self, events: &[Value]) -> bool {
        events.iter().all(|e| self.send_one(e))
    }

    fn send_one(&self, event: &Value) -> bool {
        let body = event.to_string();
        let was_down = self.down.load(Ordering::Relaxed);
        let waits: &[Duration] = if was_down { &[] } else { &BACKOFF };
        let mut waits = waits.iter();
        let failure = loop {
            match self.post(&body) {
                Ok(()) => {
                    self.down.store(false, Ordering::Relaxed);
                    return true;
                }
                Err(f) if f.retry => match waits.next() {
                    Some(wait) => std::thread::sleep(*wait),
                    None => break f,
                },
                Err(f) => break f,
            }
        };
        // Said once per outage; `EventSink::lost` counts the rest.
        if !was_down {
            tracing::warn!(reason = %failure.why, "an OpenLineage event was not delivered");
        }
        self.down.store(true, Ordering::Relaxed);
        false
    }

    fn post(&self, body: &str) -> Result<(), Failure> {
        let mut request = self
            .client()?
            .post(&self.url)
            .header(CONTENT_TYPE, "application/json")
            .body(body.to_owned());
        if let Some(path) = &self.auth {
            let value = auth_header(path).map_err(Failure::last)?;
            request = request.header(AUTHORIZATION, value);
        }
        let status = request
            .send()
            .map_err(|e| Failure {
                why: if e.is_timeout() {
                    "the receiver did not answer in time"
                } else {
                    "the receiver could not be reached"
                }
                .to_owned(),
                retry: true,
            })?
            .status();
        if status.is_success() {
            return Ok(());
        }
        Err(Failure {
            why: format!("the receiver answered HTTP {}", status.as_u16()),
            retry: status.is_server_error()
                || matches!(
                    status,
                    StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS
                ),
        })
    }

    fn client(&self) -> Result<Client, Failure> {
        let mut client = self.client.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(c) = &*client {
            return Ok(c.clone());
        }
        let built = Client::builder()
            .timeout(self.timeout)
            .connect_timeout(self.timeout)
            // A redirect would take the events, and the token, to a place the operator did not name.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| Failure::last("the HTTP client could not be built"))?;
        Ok(client.insert(built).clone())
    }
}

/// The value the file holds, marked so that nothing prints it.
pub(super) fn auth_header(path: &std::path::Path) -> Result<HeaderValue, &'static str> {
    let text =
        std::fs::read_to_string(path).map_err(|_| "the authorization file could not be read")?;
    let text = text.trim();
    if text.is_empty() {
        return Err("the authorization file is empty");
    }
    let mut value = HeaderValue::from_str(text)
        .map_err(|_| "the authorization file does not hold one header value")?;
    value.set_sensitive(true);
    Ok(value)
}

#[cfg(test)]
mod tests;
