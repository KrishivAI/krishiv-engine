// SPDX-License-Identifier: Apache-2.0
//! Which files a table may use: its own folder, and elsewhere only what the session allows.

use std::fmt;
use std::io::{Error, ErrorKind};
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;

use krishiv_common::error::{KrishivError, KrishivInsufficientPermissions};
use krishiv_common::principal::Principal;
use object_store::path::Path;
use url::Url;

/// Whether a table may use the file or folder named, in the qualified form the session's path
/// policy reads (`file:/a/b`, `s3://bucket/a/b`), outside the table's own folder. The second
/// argument says whether it is written or deleted there, not only read.
///
/// It is also asked about a name in the table's folder that a symbolic link leads out of it, so it
/// must resolve links itself.
pub type ElsewhereCheck = Arc<dyn Fn(&str, bool) -> bool + Send + Sync>;

/// The [`Places::origin`] of local files.
const LOCAL: &str = "file:";

/// The places one store serves for one table.
///
/// The session checks the folder the user named. A table's metadata can name files in
/// other folders (external data paths, branches), and nobody but this check looks at those.
#[derive(Clone)]
pub(crate) struct Places {
    /// The table's folder, when it is in this store.
    root: Option<Path>,
    /// `root` with its links resolved, when it is a local folder.
    real_root: Option<PathBuf>,
    /// What comes before a path of this store in its qualified form: `file:`, `s3://bucket`.
    origin: String,
    elsewhere: ElsewhereCheck,
}

impl Places {
    /// The places of the store `url` is in; `root` is the table's folder if that store has it.
    pub(crate) fn new(url: &Url, root: Option<Path>, elsewhere: ElsewhereCheck) -> Self {
        let origin = match url.scheme() {
            "file" => LOCAL.to_owned(),
            _ => {
                let mut url = url.clone();
                // Shown in errors and given to `elsewhere`. In an Azure URL the user name is the
                // container.
                let _ = url.set_password(None);
                if !matches!(url.scheme(), "az" | "abfs" | "abfss") {
                    let _ = url.set_username("");
                }
                format!("{}://{}", url.scheme(), url.authority())
            }
        };
        let local_root = root.as_ref().filter(|_| origin == LOCAL);
        Self {
            real_root: local_root.and_then(real_path),
            root,
            origin,
            elsewhere,
        }
    }

    /// Whether `path` is the table's folder or below it, by name and, on local files, also once
    /// its links are resolved. A link swapped in after this check is not caught.
    fn owns(&self, path: &Path) -> bool {
        if !self.root.as_ref().is_some_and(|r| path.prefix_matches(r)) {
            return false;
        }
        if self.origin != LOCAL {
            return true;
        }
        match (&self.real_root, real_path(path)) {
            (Some(root), Some(path)) => path.starts_with(root),
            _ => false,
        }
    }

    /// Refuses `path` unless it is the table's folder, below it, or allowed elsewhere.
    pub(crate) fn check(
        &self,
        principal: &Principal,
        path: &Path,
        write: bool,
    ) -> Result<(), KrishivError> {
        if self.owns(path) {
            return Ok(());
        }
        // A `Path`'s text is the file's or object's own name (`50%` and `50%25` are two files), so
        // it is asked as it is: decoded, it would name another file than the one opened.
        let place = format!("{}/{path}", self.origin);
        if (self.elsewhere)(&place, write) {
            return Ok(());
        }
        Err(KrishivInsufficientPermissions {
            principal: quoted(&principal.name),
            privilege: if write { "MODIFY" } else { "SELECT" }.to_owned(),
            securable: format!("PATH {}", quoted(&place)),
        }
        .into())
    }
}

/// The local file or folder `path` names, with its links resolved. The parts that do not exist yet
/// are kept as they are. `None` if a link leads nowhere, or a part cannot be looked up.
fn real_path(path: &Path) -> Option<PathBuf> {
    let mut url = Url::parse("file:///").ok()?;
    // Each part is encoded on its own, so a `%` in a name stays one.
    url.path_segments_mut().ok()?.clear().extend(path.parts());
    let file = url.to_file_path().ok()?;
    let mut existing: &FsPath = &file;
    loop {
        match existing.canonicalize() {
            Ok(real) => {
                let missing = file.strip_prefix(existing).ok()?;
                // Joining nothing would add a separator.
                let whole = missing.as_os_str().is_empty();
                return Some(if whole { real } else { real.join(missing) });
            }
            Err(e) if is_absent(&e) => match existing.symlink_metadata() {
                Err(e) if is_absent(&e) => existing = existing.parent()?,
                // Another writer has just made it.
                Ok(meta) if !meta.is_symlink() => {}
                _ => return None,
            },
            Err(_) => return None,
        }
    }
}

/// Whether there is no such file: it is missing, or named as if below a file.
fn is_absent(error: &Error) -> bool {
    matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

impl fmt::Debug for Places {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Places").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    fn allows(places: &Places, path: &str) -> bool {
        let checked = places.check(&Principal::local_user(), &Path::from(path), false);
        checked.is_ok()
    }

    #[test]
    fn only_the_tables_folder_and_allowed_places_pass() {
        let url = Url::parse("s3://b/t").unwrap();
        let elsewhere: ElsewhereCheck = Arc::new(|place, _| place.starts_with("s3://b/shared/"));
        let places = Places::new(&url, Some(Path::from("t")), Arc::clone(&elsewhere));
        for (path, allowed) in [
            ("t", true),
            ("t/data/1.lance", true),
            ("t2/data/1.lance", false),
            ("", false),
            ("shared/x", true),
            ("other/x", false),
            // `Path` keeps such a part as a name; it never climbs.
            ("t/../other/x", true),
        ] {
            assert_eq!(allows(&places, path), allowed, "{path}");
        }
        let other_store = Places::new(&url, None, elsewhere);
        assert!(!allows(&other_store, "t/data/1.lance"));
    }

    #[cfg(unix)]
    #[test]
    fn a_link_out_of_the_tables_folder_is_asked_about() {
        use std::os::unix::fs::symlink;

        let base = tempfile::tempdir().unwrap();
        let (table, other) = (base.path().join("t"), base.path().join("other"));
        for folder in [table.join("data"), other.clone()] {
            std::fs::create_dir_all(folder).unwrap();
        }
        for file in [table.join("data/own"), other.join("x")] {
            std::fs::write(file, "abc").unwrap();
        }
        symlink(other.join("x"), table.join("data/file")).unwrap();
        symlink(&other, table.join("_versions")).unwrap();
        symlink(base.path().join("gone"), table.join("nowhere")).unwrap();
        symlink(table.join("loop"), table.join("loop")).unwrap();
        symlink(table.join("data"), table.join("inside")).unwrap();
        symlink(&table, base.path().join("via")).unwrap();

        // The table by its own name, and through a link.
        for name in ["t", "via"] {
            let root = base.path().join(name);
            let url = Url::from_directory_path(&root).unwrap();
            let at = |path: &str| Path::from_absolute_path(root.join(path)).unwrap();
            let places = |answer| {
                let root = Path::from_absolute_path(&root).unwrap();
                Places::new(&url, Some(root), Arc::new(move |_, _| answer))
            };
            for (path, own) in [
                ("", true),
                ("data/own", true),
                ("inside/own", true),
                // Not there yet: a write.
                ("data/new", true),
                ("_indices/new/file", true),
                ("data/file", false),
                ("_versions", false),
                ("_versions/x", false),
                ("_versions/new", false),
                ("nowhere", false),
                ("nowhere/new", false),
                ("loop", false),
            ] {
                for write in [false, true] {
                    let check = |places: Places| {
                        let user = Principal::local_user();
                        places.check(&user, &at(path), write).is_ok()
                    };
                    assert_eq!(check(places(false)), own, "{name}/{path}");
                    assert!(check(places(true)), "{name}/{path}");
                }
            }
        }
    }

    /// Resolving links must look at the file with that name, not at the decoded one.
    #[cfg(unix)]
    #[test]
    fn a_link_with_a_percent_sign_in_its_name_is_resolved() {
        let base = tempfile::tempdir().unwrap();
        let table = base.path().join("t");
        std::fs::create_dir(&table).unwrap();
        std::os::unix::fs::symlink(base.path(), table.join("a%20b")).unwrap();
        let root = Path::from_absolute_path(&table).unwrap();
        let url = Url::from_directory_path(&table).unwrap();
        let places = Places::new(&url, Some(root.clone()), Arc::new(|_, _| false));
        let check = |name: &str| {
            let path = Path::parse(format!("{root}/{name}")).unwrap();
            places.check(&Principal::local_user(), &path, false)
        };
        check("a%20b").unwrap_err();
        check("a b").unwrap();
    }

    #[test]
    fn a_table_at_the_top_of_a_bucket_owns_the_bucket() {
        let url = Url::parse("s3://b").unwrap();
        let places = Places::new(&url, Some(Path::default()), Arc::new(|_, _| false));
        assert!(allows(&places, "data/1.lance"));
    }

    #[test]
    fn local_places_are_named_as_the_policy_reads_them() {
        let url = Url::parse("file:///t").unwrap();
        let places = Places::new(&url, None, Arc::new(|place, _| place == "file:/a/b"));
        assert!(allows(&places, "a/b"));
    }

    /// `50%` and `50%25` are two files: allowing one does not allow the other.
    #[test]
    fn a_name_with_a_percent_sign_is_asked_as_it_is() {
        let url = Url::parse("file:///t").unwrap();
        let places = Places::new(&url, None, Arc::new(|place, _| place == "file:/a/50%"));
        let check = |path: Path| places.check(&Principal::local_user(), &path, false);
        check(Path::from_url_path("/a/50%25").unwrap()).unwrap();
        check(Path::parse("a/50%25").unwrap()).unwrap_err();
    }

    #[test]
    fn a_refusal_names_the_place_and_no_credentials() {
        let url = Url::parse("s3://u:secret@b/t").unwrap();
        let places = Places::new(&url, None, Arc::new(|_, _| false));
        let error = places
            .check(&Principal::local_user(), &Path::from("x/1.lance"), true)
            .unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivInsufficientPermissions
        );
        let shown = error.to_string();
        assert!(shown.contains("PATH `s3://b/x/1.lance`"), "{shown}");
        assert!(!shown.contains("secret"), "{shown}");
    }

    #[test]
    fn elsewhere_is_asked_without_a_user_but_with_an_azure_container() {
        for (url, asked) in [
            ("s3://u:secret@b/t", "s3://b/x/1.lance"),
            (
                "abfss://c@acc.dfs.core.windows.net/t",
                "abfss://c@acc.dfs.core.windows.net/x/1.lance",
            ),
        ] {
            let url = Url::parse(url).unwrap();
            let places = Places::new(&url, None, Arc::new(move |place, _| place == asked));
            assert!(allows(&places, "x/1.lance"), "{asked}");
        }
    }
}
