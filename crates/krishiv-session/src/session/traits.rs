// SPDX-License-Identifier: Apache-2.0
//! `Debug` for [`Session`] and [`SessionBuilder`], and the `Drop` of `SessionState`, which retires the session's row.

use std::fmt;

use super::{Session, SessionBuilder, SessionState};

impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session")
            .field("profile", &self.state.profile)
            .field("principal", &self.state.principal.name)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for SessionBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionBuilder")
            .field("config", &self.pairs.len())
            .field("profile", &self.profile)
            .finish_non_exhaustive()
    }
}

impl Drop for SessionState {
    fn drop(&mut self) {
        // Before the stores and the runtime go: the queries' last epochs still use them.
        #[cfg(feature = "streaming")]
        self.streams.close(crate::stream::close_timeout(self));
        self.runtime.sessions.retire(self.number, || {
            crate::sessions::SessionRow::of(
                self,
                Some(crate::sessions::End::Closed("client_gone")),
                0,
            )
        });
        self.runtime.forget_session(self.number);
    }
}
