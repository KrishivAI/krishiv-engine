// SPDX-License-Identifier: Apache-2.0
//! The Vortex session every read starts from: the layouts, the encodings a
//! Vortex file may hold and the temporal extension types.
//!
//! The session has no runtime handle. Reading the footer needs none, and
//! Vortex fails with an error, never by falling back to an ambient runtime,
//! when a step that needs one runs without it: `vortex-io`'s `tokio` feature,
//! which would pick up our tokio runtime, is not enabled (D5).

use std::sync::LazyLock;

use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

/// The shared read session. Sessions are cheap to clone and share their
/// registries.
static READ_SESSION: LazyLock<VortexSession> = LazyLock::new(|| {
    let session = VortexSession::empty().with::<LayoutSession>();
    vortex_temporal::initialize(&session);
    vortex_file::register_default_encodings(&session);
    session
});

/// A handle to the read session.
pub(crate) fn read_session() -> VortexSession {
    READ_SESSION.clone()
}
