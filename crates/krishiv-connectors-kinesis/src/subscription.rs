// SPDX-License-Identifier: Apache-2.0
//! One `SubscribeToShard` subscription of enhanced fan-out: the pages of a shard as the service pushes them.
//!
//! The service ends a subscription after five minutes. Its reader then subscribes again from its own position.

use std::fmt;
use std::time::Duration;

use krishiv_aws::event_stream::{Decoder, Message};

use crate::api::{RecordsPage, read_event};
use crate::client::{error_code, parse_json, transport_error};
use crate::error::KinesisError;

/// The service sends an event every few seconds, with or without records; none for this long is a failure.
const SILENCE: Duration = Duration::from_secs(60);

/// An open subscription.
pub(crate) struct Subscription {
    /// Its connection serves nothing else.
    _http: reqwest::Client,
    response: reqwest::Response,
    decoder: Decoder,
    returned: Option<RecordsPage>,
}

/// Without the pages: they are record content.
impl fmt::Debug for Subscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscription").finish_non_exhaustive()
    }
}

impl Subscription {
    pub(crate) fn new(http: reqwest::Client, response: reqwest::Response) -> Self {
        Self {
            _http: http,
            response,
            decoder: Decoder::default(),
            returned: None,
        }
    }

    /// Makes `page` the next one again.
    pub(crate) fn put_back(&mut self, page: RecordsPage) {
        self.returned = Some(page);
    }

    /// The next page, or `None` when the service ended the subscription. A dropped call loses nothing.
    pub(crate) async fn next(&mut self) -> Result<Option<RecordsPage>, KinesisError> {
        if let Some(page) = self.returned.take() {
            return Ok(Some(page));
        }
        loop {
            let message = self
                .decoder
                .next_message()
                .map_err(|_| KinesisError::Protocol("its event stream is damaged"))?;
            if let Some(message) = message {
                if let Some(page) = page_of(&message)? {
                    return Ok(Some(page));
                }
                continue;
            }
            let chunk = tokio::time::timeout(SILENCE, self.response.chunk())
                .await
                .map_err(|_| KinesisError::Timeout)?
                .map_err(transport_error)?;
            match chunk {
                Some(chunk) => self.decoder.push(&chunk),
                None if self.decoder.is_empty() => return Ok(None),
                None => {
                    return Err(KinesisError::Transport {
                        detail: "the subscription was cut inside an event".to_owned(),
                    });
                }
            }
        }
    }
}

/// The page of an event; `None` for the messages that carry none, such as `initial-response`.
fn page_of(message: &Message) -> Result<Option<RecordsPage>, KinesisError> {
    match message.header(":message-type") {
        Some("event") => {}
        Some("exception") => {
            let body = parse_json(&message.payload).unwrap_or_default();
            return Err(KinesisError::Service {
                status: 400,
                code: message.header(":exception-type").map(error_code),
                message: ["message", "Message"]
                    .iter()
                    .find_map(|name| body[*name].as_str())
                    .map(ToOwned::to_owned),
            });
        }
        Some("error") => {
            return Err(KinesisError::Service {
                status: 400,
                code: message.header(":error-code").map(error_code),
                message: message.header(":error-message").map(ToOwned::to_owned),
            });
        }
        _ => return Err(KinesisError::Protocol("an event has no known type")),
    }
    if message.header(":event-type") != Some("SubscribeToShardEvent") {
        return Ok(None);
    }
    let event =
        parse_json(&message.payload).ok_or(KinesisError::Protocol("an event is not JSON"))?;
    read_event(event).map(Some)
}
