// SPDX-License-Identifier: Apache-2.0
//! The position history of a Delta target (design/platform-specs/ingest-and-cdc.md §8.5).

use krishiv_common::error::KrishivError;
use krishiv_connectors_delta::commit::winner;
use krishiv_connectors_delta::table::DeltaTable;
use serde_json::{Map, Value};

use crate::position::{Commit, History, PROPERTY, Parent};

/// Set by Krishiv on its own restores: the version the table was put back to.
const RESTORED_FROM: &str = "krishiv.restored_from";

/// [`History`] over one Delta table's log. A commit id is a version number.
#[derive(Debug, Clone, Copy)]
pub struct DeltaHistory<'a>(pub &'a DeltaTable);

impl DeltaHistory<'_> {
    /// Sets `krishiv.cdc.attached = true` when it is missing, before a stream's first commit.
    /// `Some(version)` is the table version that lacked it, for the platform to report
    /// (design/platform-specs/ingest-and-cdc.md §8.5).
    ///
    /// # Errors
    ///
    /// The table's commit errors.
    pub async fn attach(&self, table: &str) -> Result<Option<u64>, KrishivError> {
        self.0.attach_cdc(table).await
    }
}

impl History for DeltaHistory<'_> {
    async fn commit(&self, id: &str) -> Result<Option<Commit>, KrishivError> {
        // An id that is not a version, or a version whose commit file is gone, is a gap.
        let Ok(version) = id.parse::<u64>() else {
            return Ok(None);
        };
        let name = self.0.name().to_owned();
        let found = self
            .0
            .engine()
            .delta_blocking(move |engine| winner::read_one(engine, version, &name))
            .await??;
        Ok(found.map(|found| commit(version, found.commit_info.as_ref())))
    }
}

/// What the commit of `version` says, from its `commitInfo`.
fn commit(version: u64, info: Option<&Map<String, Value>>) -> Commit {
    let field = |key| info.and_then(|info| info.get(key));
    let position = field(PROPERTY).and_then(Value::as_str).map(str::to_owned);
    let restore = field("operation").and_then(Value::as_str) == Some("RESTORE");
    let restored_to = field(RESTORED_FROM).or_else(|| {
        let parameters = field("operationParameters").filter(|_| restore)?;
        parameters.get("version")
    });
    let parent = match restored_to {
        // Writers give the version as a number or as a string. A restore goes to an earlier
        // version; anything else would not end the walk.
        Some(to) => to
            .as_u64()
            .or_else(|| to.as_str()?.parse().ok())
            .filter(|to| *to < version)
            .map_or(Parent::Unknown, |to| Parent::Commit(to.to_string())),
        None if restore => Parent::Unknown,
        None => version
            .checked_sub(1)
            .map_or(Parent::First, |before| Parent::Commit(before.to_string())),
    };
    Commit { position, parent }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn read(version: u64, info: Value) -> Commit {
        commit(version, info.as_object())
    }

    fn parent(version: u64) -> Parent {
        Parent::Commit(version.to_string())
    }

    #[test]
    fn a_commit_leads_to_the_version_before_it() {
        let found = read(3, json!({"operation": "WRITE", "krishiv.position": "p"}));
        assert_eq!(found.position.as_deref(), Some("p"));
        assert_eq!(found.parent, parent(2));
        assert_eq!(commit(3, None).parent, parent(2));
        assert_eq!(commit(0, None).parent, Parent::First);
    }

    #[test]
    fn a_restore_leads_to_the_version_it_restored() {
        for to in [json!(1), json!("1")] {
            let info = json!({"operation": "RESTORE", "operationParameters": {"version": to}});
            assert_eq!(read(5, info).parent, parent(1));
        }
        let own = json!({"operation": "RESTORE", "krishiv.restored_from": 2,
            "operationParameters": {"timestamp": "2026-01-01 00:00:00"}});
        assert_eq!(read(5, own).parent, parent(2));
    }

    #[test]
    fn a_restore_that_names_no_earlier_version_is_unknown() {
        for parameters in [json!({"timestamp": "2026-01-01"}), json!({"version": 5})] {
            let info = json!({"operation": "RESTORE", "operationParameters": parameters});
            assert_eq!(read(5, info).parent, Parent::Unknown);
        }
        // Only a restore's parameters name a parent.
        let info = json!({"operation": "OPTIMIZE", "operationParameters": {"version": "1"}});
        assert_eq!(read(5, info).parent, parent(4));
    }
}
