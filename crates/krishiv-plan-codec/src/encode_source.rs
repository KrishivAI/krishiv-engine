// SPDX-License-Identifier: Apache-2.0
//! The branch a written table names, to its wire form (what a scan reads is in `source.rs`).

use krishiv_plan::{Canonical, ReadSource, TimeTravel};

use crate::error::{CodecError, Result};

/// Whether a written table names a branch other than main.
pub(crate) fn names_branch(source: &ReadSource) -> bool {
    matches!(
        source,
        ReadSource::Table {
            time_travel: Some(TimeTravel::Resolved(Canonical::Branch(_))),
            ..
        }
    )
}

/// The branch a write commits to; `None` is the table's main branch. Unlike a read, a write does not say its
/// branch through the pin: the commit moves the ref, so the plan has to name it.
pub(crate) fn write_branch(source: &ReadSource) -> Result<Option<String>> {
    match source {
        ReadSource::Table {
            time_travel: Some(TimeTravel::Resolved(target)),
            ..
        } => match target {
            Canonical::Current => Ok(None),
            Canonical::Branch(name) if name.is_empty() => Err(CodecError::Unsupported(
                "a write to a branch without a name".to_owned(),
            )),
            Canonical::Branch(name) => Ok(Some(name.clone())),
            // The commit would land on main instead of being staged.
            Canonical::Staged(_) => Err(CodecError::Unsupported(
                "a staged write (`spark.wap.id`)".to_owned(),
            )),
            // A fixed version, or a target this encoder does not know:
            // dropping it here would commit to main.
            _ => Err(CodecError::Unsupported(
                "a write to a table at a fixed version".to_owned(),
            )),
        },
        _ => Ok(None),
    }
}
