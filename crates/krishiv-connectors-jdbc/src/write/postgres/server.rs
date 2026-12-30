// SPDX-License-Identifier: Apache-2.0
//! The PostgreSQL server a write dials.

use std::fmt;
use std::net::IpAddr;
use std::sync::Arc;

use futures::future::BoxFuture;
use krishiv_memory::Reservation;

use super::PgSession;
use crate::connect::{Target, cancel, connect};
use crate::write::sink::{Dial, DialError, Dialled};

/// Dials the server of a `url`.
pub struct Server {
    /// Where, and as whom.
    pub target: Arc<Target>,
    /// Whether the egress policy lets an address be dialled.
    pub allowed: Arc<dyn Fn(IpAddr) -> bool + Send + Sync>,
}

impl fmt::Debug for Server {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Not the target: it holds the password.
        f.debug_struct("Server").finish_non_exhaustive()
    }
}

impl Dial for Server {
    fn dial(&self, memory: Reservation) -> BoxFuture<'_, Result<Dialled, DialError>> {
        Box::pin(async move {
            let session = connect(&self.target, |address| (self.allowed)(address), memory).await?;
            let target = Arc::clone(&self.target);
            let (address, encrypted) = (session.address, session.encrypted);
            let token = session.client.cancel_token();
            Ok(Dialled {
                session: Box::new(PgSession::new(session.client, session.connection)),
                cancel: Arc::new(move || {
                    let (target, token) = (Arc::clone(&target), token.clone());
                    Box::pin(async move {
                        if let Err(error) = cancel(&target, address, encrypted, token).await {
                            tracing::warn!(%error, "a JDBC cancel request was not sent");
                        }
                    })
                }),
            })
        })
    }
}
