// SPDX-License-Identifier: Apache-2.0
//! What a path outside the allowed roots becomes: the local store of a server refuses it, and the
//! query fails with the denial an access policy gives.

use object_store::path::Path;

use super::IoContext;
use crate::error::write_failed;

/// Whether the local store of a server refused `e`'s path because it is outside the allowed roots.
pub(super) fn is_refusal(e: &object_store::Error) -> bool {
    #[cfg(unix)]
    return super::confined::is_refusal(e);
    #[cfg(not(unix))]
    {
        let _ = e;
        false
    }
}

impl IoContext {
    /// The denial (`KRISHIV_INSUFFICIENT_PERMISSIONS`, 42501) of `privilege` on the local `path`,
    /// which the store found outside the allowed roots (`e`), worded as an access policy's. The
    /// session writes its audit record; why the store refused is only logged.
    pub(super) fn refused(
        &self,
        path: &Path,
        privilege: &str,
        e: &object_store::Error,
    ) -> krishiv_common::error::KrishivError {
        tracing::warn!(%path, error = %e, "a local path is outside the allowed roots");
        krishiv_common::error::KrishivInsufficientPermissions {
            principal: krishiv_common::names::quote_parts(std::slice::from_ref(
                &self.principal.name,
            )),
            privilege: privilege.to_owned(),
            securable: format!("path 'file:/{path}'"),
        }
        .into()
    }

    /// The error of a write to `path` (`display`) that the store refused for good: the denial of
    /// `MODIFY` when it left the allowed roots, else `TASK_WRITE_FAILED`.
    pub(super) fn write_error(
        &self,
        path: &Path,
        display: &str,
        e: &object_store::Error,
    ) -> krishiv_common::error::KrishivError {
        if is_refusal(e) {
            return self.refused(path, "MODIFY", e);
        }
        write_failed(display, &e.to_string())
    }
}
