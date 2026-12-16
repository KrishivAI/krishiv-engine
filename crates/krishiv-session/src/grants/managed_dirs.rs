// SPDX-License-Identifier: Apache-2.0
//! The directories a no-paths session may still ask about (WR-1): those of the tables the running
//! statement itself creates, writes or drops.
//!
//! A no-paths session refuses every question about a path ([`crate::ReadOnlyPolicy`]), but the
//! engine itself asks about a managed table's directory when a statement creates, writes, renames
//! or drops that table, and the table's grants cover those questions (a managed table's directory
//! is its table's, [`super::GrantsPolicy`]). So a path is let through to the principal's own policy
//! only when it lies inside the managed location of a table the running statement names
//! ([`ManagedDirs::expect`]). The list belongs to that statement (its [`StatementContext`]), never
//! to the session or its clones, and ends with it. Any other path (a read by path, a `LOCATION`, a
//! directory write, a path inside an existing table's directory) is refused, whoever holds grants
//! on the table.

use std::path::PathBuf;

use krishiv_plan::analyzer::Securable;

use super::ObjectKey;
use super::physical_key;
use crate::access::StatementContext;

/// The rule of one no-paths session; the directories live in the running statement.
#[derive(Debug, Default)]
pub(crate) struct ManagedDirs;

impl ManagedDirs {
    /// The managed locations the statement about to run creates, writes or drops, in place of
    /// the statement's earlier ones. Without a running statement (no context) nothing is expected.
    pub(crate) fn expect(&self, dirs: &[PathBuf]) {
        let keys: Vec<ObjectKey> = dirs
            .iter()
            .filter(|d| d.is_absolute())
            .filter_map(|d| {
                let text = krishiv_exec::files::file_display(d);
                let path =
                    Securable::Path(krishiv_common::secret::OptionValue::from_user("path", text));
                ObjectKey::of(&path).and_then(physical_key)
            })
            .collect();
        StatementContext::expect_dirs(keys);
    }

    /// Whether `securable` is a path inside a location the running statement expects. Any other
    /// securable, a path that cannot be placed, and a check outside a statement are not.
    pub(crate) fn covers(&self, securable: &Securable) -> bool {
        if !matches!(securable, Securable::Path(_)) {
            return false;
        }
        let Some(key) = ObjectKey::of(securable).and_then(physical_key) else {
            return false;
        };
        StatementContext::expects(|dir| key.covered_by(dir, true))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    fn statement() -> StatementContext {
        StatementContext::new("DDL", None, Arc::new(Mutex::new(None)))
    }

    fn path(text: &str) -> Securable {
        Securable::Path(krishiv_common::secret::OptionValue::from_user(
            "path",
            text.to_owned(),
        ))
    }

    /// Review P2 (rev-o1 at 21a219ab9): the expected directories are the running statement's,
    /// not the session's or its clones': a second statement, a clone running at once and a check
    /// after the statement ended all see none.
    #[tokio::test]
    async fn the_expected_directories_belong_to_one_statement() {
        let dirs = Arc::new(ManagedDirs);
        let other = Arc::clone(&dirs); // a clone shares the one `Arc<ManagedDirs>`
        let inside = path("/wh/n/part-0");
        let a = statement().scope({
            let dirs = Arc::clone(&dirs);
            let inside = inside.clone();
            async move {
                dirs.expect(&[PathBuf::from("/wh/n")]);
                assert!(dirs.covers(&inside), "its own statement's table");
                // A concurrent statement of the same session is its own scope.
                statement()
                    .scope(async { assert!(!other.covers(&inside), "another statement") })
                    .await;
                assert!(dirs.covers(&inside), "unchanged by the other");
            }
        });
        a.await;
        assert!(!dirs.covers(&inside), "after the statement ended");
        dirs.expect(&[PathBuf::from("/wh/n")]);
        assert!(
            !dirs.covers(&inside),
            "outside any statement nothing is expected"
        );
    }
}
