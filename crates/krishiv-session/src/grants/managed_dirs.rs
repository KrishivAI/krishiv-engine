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

/// The directory the engine is operating on: its key with links resolved, and the same path
/// as written (a `%XX` in it is a name the engine escaped, so only the second can place it).
#[derive(Clone)]
struct Marked {
    physical: Option<ObjectKey>,
    written: ObjectKey,
}

tokio::task_local! {
    static ENGINE_DIR: Marked;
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
        .then(|| marked(location))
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

fn marked(location: &Path) -> Option<Marked> {
    let text = krishiv_exec::files::file_display(location);
    let path = Securable::Path(OptionValue::from_user("path", text));
    let written = ObjectKey::of(&path)?;
    Some(Marked {
        physical: physical_key(written.clone()),
        written,
    })
}

/// Whether the key's path holds `%2e` in any case: an escape that a reader might decode to `.`.
fn has_escaped_dot(key: &ObjectKey) -> bool {
    key.parts
        .iter()
        .any(|p| p.to_ascii_lowercase().contains("%2e"))
}

/// The managed-directory rule of one no-paths session.
#[derive(Debug, Default)]
pub(crate) struct ManagedDirs;

impl ManagedDirs {
    /// [`Self::covers`] for a denial's text of the securable (`path '<text>'`).
    pub(crate) fn covers_display(&self, securable: &str) -> bool {
        securable
            .strip_prefix("path '")
            .and_then(|rest| rest.strip_suffix('\''))
            .is_some_and(|text| {
                self.covers(&Securable::Path(OptionValue::from_user(
                    "path",
                    text.to_owned(),
                )))
            })
    }

    /// Whether `securable` is a path inside the directory the engine is operating on now. Any
    /// other securable, a path that cannot be placed and an unmarked question are not.
    pub(crate) fn covers(&self, securable: &Securable) -> bool {
        if !matches!(securable, Securable::Path(_)) {
            return false;
        }
        let Some(written) = ObjectKey::of(securable) else {
            return false;
        };
        ENGINE_DIR
            .try_with(|dir| match physical_key(written.clone()) {
                Some(key) => dir
                    .physical
                    .as_ref()
                    .is_some_and(|d| key.covered_by(d, true)),
                // A name the engine escaped (`part=a%5Bb`): `physical_key` cannot tell it from a
                // URL's escape, so it is placed by what is written, under the marked directory,
                // and never when the escape could spell a dot.
                None => {
                    !has_escaped_dot(&written)
                        && written.covered_by(&dir.written, true)
                        && dir.physical.is_some()
                }
            })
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
        engine_dir(true, dir, async {
            assert!(covers("/wh/n/a=%5Bb%5D"), "a name the engine escaped");
            assert!(!covers("/wh/n/%2e%2e/x"), "an escape that spells a dot");
            assert!(
                !covers("/wh/n/%2E./x"),
                "an escape that spells a dot, in capitals"
            );
            assert!(!covers("/wh/other/a=%5B"), "another directory");
        })
        .await;
        engine_dir(false, dir, async {
            assert!(!covers("/wh/n/part-0"), "an external table");
        })
        .await;
    }
}
