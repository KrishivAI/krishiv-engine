// SPDX-License-Identifier: Apache-2.0
//! The path questions a no-paths session may still ask (WR-1): the engine's own, about the
//! directory of a managed table it is creating, writing, renaming or dropping.
//!
//! A no-paths session refuses every question about a path ([`crate::ReadOnlyPolicy`]). A managed
//! table's directory is its table's, so the engine marks the questions it asks about one
//! ([`engine_dir`]) and only those reach the principal's own policy. A path the user wrote is
//! never marked, wherever it points: not inside the statement's own target, and not as a
//! `LOCATION` that happens to be a table's managed location.

use std::future::Future;
use std::path::Path;

use futures::future::Either;
use krishiv_common::secret::OptionValue;
use krishiv_plan::analyzer::Securable;

use super::ObjectKey;
use super::physical_key;

tokio::task_local! {
    static ENGINE_DIR: ObjectKey;
}

/// Runs `work`, the engine's own operation on the directory `location` of a table, with its path
/// questions about that directory marked as the engine's. Nothing is marked for a table that is
/// not `managed`: an external table's location is a path somebody wrote.
pub(crate) fn engine_dir<F: Future>(
    managed: bool,
    location: &Path,
    work: F,
) -> impl Future<Output = F::Output> {
    let key = (managed && location.is_absolute())
        .then(|| key_of(location))
        .flatten();
    match key {
        Some(key) => Either::Left(ENGINE_DIR.scope(key, work)),
        None => Either::Right(work),
    }
}

/// `work` under the calling task's mark, if it has one: for a task the operation starts.
pub(crate) fn carried<F: Future>(work: F) -> impl Future<Output = F::Output> {
    match ENGINE_DIR.try_with(Clone::clone) {
        Ok(key) => Either::Left(ENGINE_DIR.scope(key, work)),
        Err(_) => Either::Right(work),
    }
}

fn key_of(location: &Path) -> Option<ObjectKey> {
    let text = krishiv_exec::files::file_display(location);
    let path = Securable::Path(OptionValue::from_user("path", text));
    ObjectKey::of(&path).and_then(physical_key)
}

/// The managed-directory rule of one no-paths session.
#[derive(Debug, Default)]
pub(crate) struct ManagedDirs;

impl ManagedDirs {
    /// Whether `securable` is a path inside the directory the engine is operating on now. Any
    /// other securable, a path that cannot be placed and an unmarked question are not.
    pub(crate) fn covers(&self, securable: &Securable) -> bool {
        if !matches!(securable, Securable::Path(_)) {
            return false;
        }
        let Some(key) = ObjectKey::of(securable).and_then(physical_key) else {
            return false;
        };
        ENGINE_DIR
            .try_with(|dir| key.covered_by(dir, true))
            .unwrap_or(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn covers(text: &str) -> bool {
        ManagedDirs.covers(&Securable::Path(OptionValue::from_user(
            "path",
            text.to_owned(),
        )))
    }

    #[tokio::test]
    async fn only_the_engines_own_operation_on_a_managed_directory_is_marked() {
        let dir = Path::new("/wh/n");
        assert!(!covers("/wh/n/part-0"), "unmarked");
        engine_dir(true, dir, async {
            assert!(covers("/wh/n/part-0"));
            assert!(!covers("/wh/other/part-0"), "another directory");
        })
        .await;
        assert!(!covers("/wh/n/part-0"), "after the operation");
        engine_dir(false, dir, async {
            assert!(!covers("/wh/n/part-0"), "an external table");
        })
        .await;
    }
}
