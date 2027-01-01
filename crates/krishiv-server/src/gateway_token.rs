// SPDX-License-Identifier: Apache-2.0
//! The exchange of a session's grant for a token of the platform's AI gateway (`ai-gateway`):
//! `POST <platform>/internal/compute/v1/identity/gateway-token`, as the compute's own member.
//!
//! Request: `{"compute_id", "session_id", "grant_id", "query_id", "lifetime_seconds"}`. Answer: 200 with
//! `{"token", "expires_in_seconds"}`; 401 when the platform refuses the member's token, 403 when the person may
//! not use the gateway. The platform is the access check's: the same member token file and the same roots.
//! `krishiv.ai.provider.gateway.exchange_url` names another host of it. No redirect is followed, so the grant and
//! the member's token reach the startup address only.

use std::time::Instant;

use async_trait::async_trait;
use krishiv_ai::ProviderDecl;
use krishiv_ai::gateway::{ExchangeError, ExchangeRequest, GatewayToken, TokenExchange};
use krishiv_common::config::{Config, PLATFORM_ACCESS_CHECK_URL};
use krishiv_common::error::KrishivError;
use krishiv_common::secret_ref::invalid;
use reqwest::{StatusCode, Url};
use serde_json::{Value, json};

use crate::access_check::{AccessCheckConfig, TIMEOUT};
use crate::platform_http::PlatformClient;

/// The path of the exchange on the platform.
const PATH: &str = "/internal/compute/v1/identity/gateway-token";
const EXCHANGE_KEY: &str = "krishiv.ai.provider.gateway.exchange_url";

/// Exchanges grants at the platform over HTTP.
#[derive(Debug)]
pub struct HttpTokenExchange {
    platform: PlatformClient,
    compute_id: String,
}

impl HttpTokenExchange {
    /// The exchange of the provider `gateway`, declared as `gateway`, on a server with `config`.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` when `config` has no access check, or one that is not valid, or the
    /// `exchange_url` names more than a host.
    pub fn from_config(gateway: &ProviderDecl, config: &Config) -> Result<Self, KrishivError> {
        let Some(check) = AccessCheckConfig::from_config(config)? else {
            return Err(invalid(
                PLATFORM_ACCESS_CHECK_URL.key,
                "",
                "the AI provider `gateway` needs the platform's access check: set its URL and token file",
            ));
        };
        Self::new(gateway.exchange_url.as_ref(), &check)
    }

    /// The exchange at `exchange_url`, by default at the host of `check`.
    ///
    /// # Errors
    /// See [`Self::from_config`].
    pub fn new(
        exchange_url: Option<&Url>,
        check: &AccessCheckConfig,
    ) -> Result<Self, KrishivError> {
        let mut url = match exchange_url {
            Some(url) if url.path() != "/" => {
                return Err(invalid(
                    EXCHANGE_KEY,
                    url.as_str(),
                    "it must be the platform's address without a path",
                ));
            }
            Some(url) => url.clone(),
            None => Url::parse(&check.url).map_err(|_| {
                invalid(
                    PLATFORM_ACCESS_CHECK_URL.key,
                    "<redacted>",
                    "it is not a URL",
                )
            })?,
        };
        url.set_path(PATH);
        url.set_query(None);
        url.set_fragment(None);
        Ok(Self {
            platform: PlatformClient::new("AI gateway token", url.into(), check, TIMEOUT)?,
            compute_id: check.compute_id.clone(),
        })
    }
}

#[async_trait]
impl TokenExchange for HttpTokenExchange {
    async fn exchange(&self, request: &ExchangeRequest) -> Result<GatewayToken, ExchangeError> {
        let body = json!({
            "compute_id": self.compute_id,
            "session_id": request.grant.session_id(),
            "grant_id": request.grant.expose_id(),
            "query_id": request.query_id,
            "lifetime_seconds": request.lifetime.as_secs(),
        })
        .to_string();
        // The token's life is counted from before the request, so that it is never thought longer than it is.
        let asked = Instant::now();
        let limit = TIMEOUT.min(request.lifetime);
        let (status, answer) = self.platform.post(body, limit).await.map_err(|reason| {
            tracing::warn!(target: "krishiv::ai", %reason, "the platform did not exchange a session's grant");
            ExchangeError::Away
        })?;
        match status {
            StatusCode::OK => read(&answer, asked).ok_or_else(|| {
                tracing::warn!(target: "krishiv::ai", "the platform's answer holds no gateway token");
                ExchangeError::InvalidAnswer
            }),
            StatusCode::UNAUTHORIZED => {
                tracing::warn!(
                    target: "krishiv::ai",
                    token_file = %self.platform.token_file().display(),
                    "the platform refused this member's token"
                );
                Err(ExchangeError::ServerRefused)
            }
            StatusCode::FORBIDDEN => Err(ExchangeError::Refused),
            other => {
                tracing::warn!(
                    target: "krishiv::ai",
                    status = other.as_u16(),
                    "the platform did not exchange a session's grant"
                );
                Err(ExchangeError::Away)
            }
        }
    }
}

/// The token in the platform's answer.
fn read(answer: &[u8], asked: Instant) -> Option<GatewayToken> {
    let mut answer: Value = serde_json::from_slice(answer).ok()?;
    let lifetime = answer.get("expires_in_seconds")?.as_u64()?;
    let Value::String(token) = answer.get_mut("token")?.take() else {
        return None;
    };
    GatewayToken::new(token, asked, std::time::Duration::from_secs(lifetime))
}

#[cfg(test)]
#[path = "gateway_token_tests.rs"]
mod tests;
