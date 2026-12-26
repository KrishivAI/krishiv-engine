// SPDX-License-Identifier: Apache-2.0
//! The Vortex sessions of reads and writes: the layouts, the encodings a
//! Vortex file may hold and the temporal extension types.
//!
//! The shared session has no runtime handle: reading the footer needs none.
//! A scan needs one, and gets a session of its own: clones of a session share
//! one registry, so a handle put into a clone would replace the handle of
//! every other read. `vortex-io`'s `tokio` feature, which would pick up our
//! tokio runtime, is not enabled (D5).

use std::sync::LazyLock;

use vortex_array::dtype::session::DTypeSessionExt;
use vortex_edition::declarations::core::CORE_2026_08_3;
use vortex_edition::{EDITION_DECLARATIONS, EditionId, EditionSessionExt};
use vortex_error::VortexResult;
use vortex_io::runtime::Handle;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

use crate::uuid::OpaqueUuid;

/// The shared session of footer reads.
static READ_SESSION: LazyLock<VortexSession> = LazyLock::new(new_session);

fn new_session() -> VortexSession {
    let session = VortexSession::empty().with::<LayoutSession>();
    vortex_temporal::initialize(&session);
    vortex_file::register_default_encodings(&session);
    session.dtypes().register(OpaqueUuid);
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

/// The edition of every file we write (D4): which encodings it may hold, so
/// which Vortex releases read it. Changing it changes the on-disk format.
pub(crate) const WRITTEN_EDITION: EditionId = CORE_2026_08_3;

/// A session of its own for one written file, whose tasks run on `handle`.
pub(crate) fn write_session(handle: Handle) -> VortexResult<VortexSession> {
    // `register_default_encodings` has already put the edition registry into the session: Zstd registers its own
    // edition there, and adding a second registry panics.
    let session = scan_session(handle);
    for declaration in EDITION_DECLARATIONS {
        session.register_edition(declaration)?;
    }
    session.enable_edition(WRITTEN_EDITION)?;
    Ok(session)
}
