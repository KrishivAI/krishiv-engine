// SPDX-License-Identifier: Apache-2.0
//! The Vortex session every read starts from: the layouts, the encodings a
//! Vortex file may hold and the temporal extension types.
//!
//! The shared session has no runtime handle: reading the footer needs none.
//! A scan needs one, and gets a session of its own: clones of a session share
//! one registry, so a handle put into a clone would replace the handle of
//! every other read. `vortex-io`'s `tokio` feature, which would pick up our
//! tokio runtime, is not enabled (D5).

use std::sync::LazyLock;

use vortex_io::runtime::Handle;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

/// The shared session of footer reads.
static READ_SESSION: LazyLock<VortexSession> = LazyLock::new(new_session);

fn new_session() -> VortexSession {
    let session = VortexSession::empty().with::<LayoutSession>();
    vortex_temporal::initialize(&session);
    vortex_file::register_default_encodings(&session);
    session
}

/// A handle to the read session.
pub(crate) fn read_session() -> VortexSession {
    READ_SESSION.clone()
}

/// A session of its own for one scan, whose tasks run on `handle`.
pub(crate) fn scan_session(handle: Handle) -> VortexSession {
    new_session().with::<RuntimeSession>().with_handle(handle)
}
