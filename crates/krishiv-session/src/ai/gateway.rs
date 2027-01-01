// SPDX-License-Identifier: Apache-2.0
//! The AI provider `gateway` of a session: what the server shares between its sessions, and the grant of one.

use std::fmt;
use std::sync::{Arc, Mutex};

use krishiv_ai::AiDeclarations;
use krishiv_ai::gateway::{
    GatewayHost, GatewayProvider, GatewayTransport, Grant, GrantSource, NoGrant, TokenExchange,
};
use krishiv_common::error::KrishivError;

use super::lock;

/// How the sessions of a runtime reach the platform's AI gateway
/// ([`EngineRuntimeBuilder::ai_gateway`](crate::EngineRuntimeBuilder::ai_gateway)). The addresses in it were fixed
/// when the server started, so no `SET` of a session can send a token somewhere else.
#[derive(Clone)]
pub struct AiGateway {
    exchange: Arc<dyn TokenExchange>,
    transport: Arc<dyn GatewayTransport>,
}

impl AiGateway {
    /// Tokens from `exchange`, requests through `transport`. The host has checked with
    /// [`GatewayHost::check`] that it may hold tokens.
    #[must_use]
    pub fn new(exchange: Arc<dyn TokenExchange>, transport: Arc<dyn GatewayTransport>) -> Self {
        Self {
            exchange,
            transport,
        }
    }

    /// The provider of one session, which calls models with the grant in `grant`.
    pub(super) fn provider(&self, grant: Arc<SessionGrantSlot>) -> GatewayProvider {
        GatewayProvider::new(
            grant,
            Arc::clone(&self.exchange),
            Arc::clone(&self.transport),
        )
    }
}

impl fmt::Debug for AiGateway {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AiGateway").finish_non_exhaustive()
    }
}

/// The grant of one session. A session starts without one, and a session made from another does not take over the
/// other's: a grant belongs to the session it was given for.
pub(crate) struct SessionGrantSlot(Mutex<Result<Grant, NoGrant>>);

impl Default for SessionGrantSlot {
    fn default() -> Self {
        Self(Mutex::new(Err(NoGrant::NeverOpened)))
    }
}

impl SessionGrantSlot {
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "opening a session with a platform login (#1753) will call it"
        )
    )]
    pub(crate) fn set(&self, grant: Result<Grant, NoGrant>) {
        *lock(&self.0) = grant;
    }
}

impl GrantSource for SessionGrantSlot {
    fn grant(&self) -> Result<Grant, NoGrant> {
        lock(&self.0).clone()
    }
}

/// Refuses the settings of a session that runs inside a Python process when they declare the AI provider
/// `gateway`: the user's code could read its tokens from the memory they share.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` for the provider `gateway`, or for an invalid `krishiv.ai.*` declaration.
pub fn check_python_process_ai(settings: &[(String, String)]) -> Result<(), KrishivError> {
    let settings = settings.iter().map(|(k, v)| (k.as_str(), v.as_str()));
    GatewayHost {
        python_process: true,
        ..GatewayHost::default()
    }
    .check(&AiDeclarations::parse(settings)?)
}

#[cfg(test)]
mod tests;
