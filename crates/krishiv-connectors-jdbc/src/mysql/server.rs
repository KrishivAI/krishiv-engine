// SPDX-License-Identifier: Apache-2.0
//! The MySQL server a write dials.

use std::fmt;
use std::net::IpAddr;
use std::sync::Arc;

use futures::future::BoxFuture;
use krishiv_memory::Reservation;

use super::session::connect;
use super::url::Target;
use crate::dial::lookup;
use crate::write::sink::{Dial, DialError, Dialled};
use crate::write::transaction::MAX_INSERT_BYTES;

/// The longest message either side may send: the default limit of a MySQL 8 server.
const MAX_MESSAGE: usize = 64 << 20;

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
            // The driver copies each insert into a buffer of its own. What the server sends cannot be
            // counted here; `MAX_MESSAGE` bounds it.
            memory.grow(MAX_INSERT_BYTES).await?;
            let target = &self.target;
            let addresses =
                lookup(&target.host, target.port, |address| (self.allowed)(address)).await?;
            let session = connect(target, &addresses, &[], MAX_MESSAGE)
                .await?
                .holding(memory);
            Ok(Dialled {
                cancel: session.killer(),
                session: Box::new(session),
            })
        })
    }
}
