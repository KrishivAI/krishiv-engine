// SPDX-License-Identifier: Apache-2.0
//! Which files a table may use: its own folder, and elsewhere only what the session allows.

use std::fmt;
use std::sync::Arc;

use krishiv_common::error::{KrishivError, KrishivInsufficientPermissions};
use krishiv_common::principal::Principal;
use object_store::path::Path;
use url::Url;

/// Whether a table may use the file or folder named, in the qualified form the session's path
/// policy reads (`file:/a/b`, `s3://bucket/a/b`), outside the table's own folder.
pub type ElsewhereCheck = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// The places one store serves for one table.
///
/// The session checks the folder the user named. A table's metadata can name files in
/// other folders (external data paths, branches), and nobody but this check looks at those.
#[derive(Clone)]
pub(crate) struct Places {
    /// The table's folder, when it is in this store.
    root: Option<Path>,
    /// What comes before a path of this store in its qualified form: `file:`, `s3://bucket`.
    origin: String,
    elsewhere: ElsewhereCheck,
}

impl Places {
    /// The places of the store `url` is in; `root` is the table's folder if that store has it.
    pub(crate) fn new(url: &Url, root: Option<Path>, elsewhere: ElsewhereCheck) -> Self {
        let origin = match url.scheme() {
            "file" => "file:".to_owned(),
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
        Self {
            root,
            origin,
            elsewhere,
        }
    }

    /// Refuses `path` unless it is the table's folder, below it, or allowed elsewhere.
    pub(crate) fn check(
        &self,
        principal: &Principal,
        path: &Path,
        write: bool,
    ) -> Result<(), KrishivError> {
        if self.root.as_ref().is_some_and(|r| path.prefix_matches(r)) {
            return Ok(());
        }
        // A `Path`'s text is the file's or object's own name (`50%` and `50%25` are two files), so
        // it is asked as it is: decoded, it would name another file than the one opened.
        let place = format!("{}/{path}", self.origin);
        if (self.elsewhere)(&place) {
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
        let elsewhere: ElsewhereCheck = Arc::new(|place| place.starts_with("s3://b/shared/"));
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

    #[test]
    fn a_table_at_the_top_of_a_bucket_owns_the_bucket() {
        let url = Url::parse("s3://b").unwrap();
        let places = Places::new(&url, Some(Path::default()), Arc::new(|_| false));
        assert!(allows(&places, "data/1.lance"));
    }

    #[test]
    fn local_places_are_named_as_the_policy_reads_them() {
        let url = Url::parse("file:///t").unwrap();
        let places = Places::new(&url, None, Arc::new(|place| place == "file:/a/b"));
        assert!(allows(&places, "a/b"));
    }

    /// `50%` and `50%25` are two files: allowing one does not allow the other.
    #[test]
    fn a_name_with_a_percent_sign_is_asked_as_it_is() {
        let url = Url::parse("file:///t").unwrap();
        let places = Places::new(&url, None, Arc::new(|place| place == "file:/a/50%"));
        let check = |path: Path| places.check(&Principal::local_user(), &path, false);
        check(Path::from_url_path("/a/50%25").unwrap()).unwrap();
        check(Path::parse("a/50%25").unwrap()).unwrap_err();
    }

    #[test]
    fn a_refusal_names_the_place_and_no_credentials() {
        let url = Url::parse("s3://u:secret@b/t").unwrap();
        let places = Places::new(&url, None, Arc::new(|_| false));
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
            let places = Places::new(&url, None, Arc::new(move |place| place == asked));
            assert!(allows(&places, "x/1.lance"), "{asked}");
        }
    }
}
