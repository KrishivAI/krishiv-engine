// SPDX-License-Identifier: Apache-2.0
//! The PostgreSQL server a streaming sink dials, one session at a time.

use std::fmt;
use std::net::IpAddr;
use std::sync::Arc;

use futures::future::BoxFuture;
use krishiv_memory::ConsumerHandle;

use super::group::Transactions;
use super::retry::{Open, OpenError};
use crate::connect::{ConnectError, Target, connect, server_message};
use crate::dial::DialError;
use crate::write::postgres::PgSession;
use crate::write::session::ServerError;

/// Dials the server of a `url`.
pub struct Server {
    /// Where, and as whom.
    pub target: Arc<Target>,
    /// Whether the egress policy lets an address be dialled. Asked again for each connection.
    pub allowed: Arc<dyn Fn(IpAddr) -> bool + Send + Sync>,
    /// What the connections' message buffers are accounted to.
    pub memory: Arc<ConsumerHandle>,
}

impl fmt::Debug for Server {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Not the target: it holds the password.
        f.debug_struct("Server").finish_non_exhaustive()
    }
}

/// A lost connection, which is tried again.
fn lost(error: ConnectError) -> OpenError {
    OpenError::Server(ServerError::new(error.to_string(), None, None, error))
}

fn open_error(error: ConnectError) -> OpenError {
    match error {
        ConnectError::Server(error) => {
            let state = error.code().map(|state| state.code().to_owned());
            OpenError::Server(ServerError::new(server_message(&error), state, None, error))
        }
        ConnectError::TimedOut(_)
        | ConnectError::Dial(DialError::Lookup(_) | DialError::Connect(_)) => lost(error),
        _ => OpenError::Refused(error.to_string()),
    }
}

impl Open for Server {
    fn open(&self) -> BoxFuture<'_, Result<Box<dyn Transactions>, OpenError>> {
        Box::pin(async move {
            let memory = self.memory.reservation();
            let session = connect(&self.target, |address| (self.allowed)(address), memory)
                .await
                .map_err(open_error)?;
            let session: Box<dyn Transactions> =
                Box::new(PgSession::new(session.client, session.connection));
            Ok(session)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::time::Duration;

    use super::*;
    use crate::stream::retry::is_transient;

    #[test]
    fn a_lost_connection_is_tried_again_and_a_refused_address_is_not() {
        let transient = |error| match open_error(error) {
            OpenError::Server(error) => is_transient(&error),
            OpenError::Refused(_) => false,
        };
        let reset = || io::Error::from(io::ErrorKind::ConnectionReset);
        assert!(transient(ConnectError::TimedOut(Duration::from_secs(1))));
        assert!(transient(ConnectError::Dial(DialError::Connect(reset()))));
        assert!(transient(ConnectError::Dial(DialError::Lookup(reset()))));
        assert!(!transient(ConnectError::Dial(DialError::Refused)));
        assert!(!transient(ConnectError::NoTls));
    }
}
