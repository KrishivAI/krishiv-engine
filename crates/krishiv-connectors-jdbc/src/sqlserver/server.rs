// SPDX-License-Identifier: Apache-2.0
//! The SQL Server a write dials.

use std::fmt;
use std::net::IpAddr;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_memory::Reservation;

use super::session::connect;
use super::url::Target;
use crate::write::sink::{Dial, DialError, Dialled};
use crate::write::transaction::MAX_INSERT_BYTES;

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
    fn dial(&self, mut memory: Reservation) -> BoxFuture<'_, Result<Dialled, DialError>> {
        Box::pin(async move {
            // The driver copies each insert into a buffer of its own, text as UTF-16.
            memory.grow(2 * MAX_INSERT_BYTES).await?;
            let session = Box::pin(connect(&self.target, |address| (self.allowed)(address)))
                .await?
                .holding(memory);
            Ok(Dialled {
                // The server ends the statement and rolls back when the connection closes, and the
                // sink closes it. `KILL` would need a permission few writers have.
                cancel: Arc::new(|| async {}.boxed()),
                session: Box::new(session),
            })
        })
    }
}
