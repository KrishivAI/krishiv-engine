// SPDX-License-Identifier: Apache-2.0
//! [`KeepsPipelineCatalog`]: no session reads or writes the files of the server's durable pipeline catalog, whatever
//! its rights. They hold every pipeline's definition, and who can write them can change any pipeline.

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, Privilege, Securable,
};

use super::own_refusals::OwnRefusals;
use super::path_prefix::resolve_links;
use crate::pipelines::{canonical_storage, located};

/// The place of the catalog, in the form paths are compared in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CatalogPlace {
    /// `file:`, or the canonical scheme and bucket (`s3://bucket`).
    store: String,
    segments: Vec<String>,
    /// The folder of a catalog on the local file system.
    folder: Option<PathBuf>,
}

impl CatalogPlace {
    /// The place of `location`, a canonical storage location: the links on a local path are resolved.
    pub(crate) fn of(location: &str) -> Option<Self> {
        let place = located(location);
        if let Some(local) = place.strip_prefix("file://") {
            let resolved = resolve_links(Path::new(local))?;
            return Some(Self {
                store: "file:".to_owned(),
                segments: names_of(&resolved),
                folder: Some(resolved),
            });
        }
        let (scheme, rest) = place.split_once("://")?;
        let (authority, key) = rest.split_once('/').unwrap_or((rest, ""));
        Some(Self {
            store: format!("{scheme}://{authority}"),
            segments: segments(key),
            folder: None,
        })
    }

    /// The folder of a local catalog, which the local store keeps out of: a listing follows links that no policy sees.
    pub(crate) fn folder(&self) -> Option<&Path> {
        self.folder.as_deref()
    }

    /// Whether the path or glob `text` can reach a file of the catalog: it lies in the catalog, or above it.
    fn reached_by(&self, text: &str) -> bool {
        let Some((scheme, rest)) = text.split_once(':') else {
            return false;
        };
        if scheme.eq_ignore_ascii_case("file") {
            return self.store == "file:" && (self.holds(rest) || self.holds_resolved(rest));
        }
        let Some(rest) = rest.strip_prefix("//") else {
            return false;
        };
        let (authority, key) = rest.split_once('/').unwrap_or((rest, ""));
        let same_store = match canonical_storage(&format!("{scheme}://{authority}")) {
            Ok(store) => store == self.store,
            // An Azure path without an account takes it from the settings: the container decides.
            Err(_) => self.is_container(authority),
        };
        same_store && self.holds(key)
    }

    fn is_container(&self, authority: &str) -> bool {
        let container = authority.split('@').next().unwrap_or_default();
        self.store
            .strip_prefix("abfss://")
            .and_then(|rest| rest.split('@').next())
            .is_some_and(|own| own.eq_ignore_ascii_case(container))
    }

    /// Asked of the path as written and with its escapes read: which of the two a store takes depends on the store.
    fn holds(&self, path: &str) -> bool {
        self.overlaps(path) || (path.contains('%') && self.overlaps(&located(path)))
    }

    /// [`Self::holds`] of the local path that `path` leads to. What the links below a glob's folder lead to is for
    /// the store to refuse.
    fn holds_resolved(&self, path: &str) -> bool {
        self.resolves_into(path) || (path.contains('%') && self.resolves_into(&located(path)))
    }

    fn resolves_into(&self, path: &str) -> bool {
        let literal = literal_of(path);
        let (folder, started) = if literal.len() < path.len() {
            let (folder, started) = literal.rsplit_once('/').unwrap_or(("", literal));
            (
                format!("{folder}/"),
                Some(started).filter(|s| !s.is_empty()),
            )
        } else {
            (path.to_owned(), None)
        };
        let folder = krishiv_exec::files::native_path(&format!("file:{folder}"));
        // A path whose links cannot be followed may lead anywhere.
        resolve_links(&folder).is_none_or(|at| self.meets(&names_of(&at), started))
    }

    fn overlaps(&self, path: &str) -> bool {
        let literal = literal_of(path);
        let is_glob = literal.len() < path.len();
        let mut asked = segments(literal);
        // The last name of a glob's text is only the start of a name.
        let started = if is_glob && !literal.ends_with('/') {
            asked.pop()
        } else {
            None
        };
        self.meets(&asked, started.as_deref())
    }

    /// Whether the names `asked`, and below them a name that starts with `started`, lead into the catalog or above it.
    fn meets(&self, asked: &[String], started: Option<&str>) -> bool {
        if !asked.iter().zip(&self.segments).all(|(a, b)| a == b) {
            return false;
        }
        match (started, self.segments.get(asked.len())) {
            (Some(start), Some(next)) => next.starts_with(start),
            _ => true,
        }
    }
}

/// What every match of a glob starts with: the text before its first special character.
fn literal_of(path: &str) -> &str {
    path.split(['*', '?', '[', '{', '\\']).next().unwrap_or("")
}

/// The names of a resolved local path, as [`segments`] gives them for a location: a drive is its first name.
fn names_of(path: &Path) -> Vec<String> {
    let name = |part: Component<'_>| match part {
        Component::Normal(name) => Some(name.to_string_lossy().into_owned()),
        Component::Prefix(drive) => {
            let drive = drive.as_os_str().to_string_lossy();
            Some(drive.trim_start_matches(r"\\?\").to_owned())
        }
        _ => None,
    };
    path.components().filter_map(name).collect()
}

/// The names of a path, with `.`, `..` and empty ones folded as a URL parser folds them.
fn segments(path: &str) -> Vec<String> {
    let mut names = Vec::new();
    for name in path.split('/') {
        match name {
            "" | "." => {}
            ".." => {
                names.pop();
            }
            name => names.push(name.to_owned()),
        }
    }
    names
}

/// Refuses every path that reaches the pipeline catalog and leaves every other decision to `inner`.
pub(crate) struct KeepsPipelineCatalog {
    place: CatalogPlace,
    inner: Arc<dyn AccessPolicy>,
    own: OwnRefusals,
}

impl KeepsPipelineCatalog {
    pub(crate) fn new(place: CatalogPlace, inner: Arc<dyn AccessPolicy>) -> Self {
        Self {
            place,
            inner,
            own: OwnRefusals::default(),
        }
    }

    fn refuses(&self, path: &OptionValue) -> bool {
        match path {
            OptionValue::Plain(text) => self.place.reached_by(text),
            // An Azure path arrives so: `container@account` reads as user information.
            OptionValue::Url(url) => self.place.reached_by(url.expose_secret().expose_secret()),
            OptionValue::Secret(_) => false,
        }
    }
}

impl AccessPolicy for KeepsPipelineCatalog {
    fn version(&self) -> PolicyVersion {
        self.inner.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        if let Securable::Path(path) = securable
            && self.refuses(path)
        {
            self.own.refused(securable, privilege);
            return Box::pin(std::future::ready(Ok(AccessDecision::Deny {
                reason: "the path holds the server's pipeline catalog".to_owned(),
            })));
        }
        self.own.passed_on();
        self.inner.check(principal, securable, privilege)
    }

    fn column_level(&self) -> bool {
        self.inner.column_level()
    }

    fn denied(&self, principal: &Principal, securable: &Securable, privilege: Privilege) {
        if !self.own.take(securable, privilege) {
            self.inner.denied(principal, securable, privilege);
        }
    }

    fn prefetch<'a>(
        &'a self,
        principal: &'a Principal,
        items: &'a [(Securable, Privilege)],
    ) -> BoxFuture<'a, ()> {
        self.inner.prefetch(principal, items)
    }

    fn decides(&self, securable: &Securable) -> bool {
        self.inner.decides(securable)
    }

    fn refusal_label(&self) -> Option<&'static str> {
        if self.own.latest() {
            return None;
        }
        self.inner.refusal_label()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn place(location: &str) -> CatalogPlace {
        CatalogPlace::of(location).unwrap()
    }

    #[test]
    fn a_path_in_the_catalog_or_above_it_reaches_it() {
        let catalog = place("s3://bucket/krishiv/catalog");
        for path in [
            "s3://bucket/krishiv/catalog",
            "s3://bucket/krishiv/catalog/heads/1.json",
            "s3a://bucket/krishiv/catalog/",
            "s3n://BUCKET/krishiv/catalog",
            "s3://bucket/krishiv",
            "s3://bucket",
            "s3://bucket/",
            "s3://bucket/x/../krishiv//catalog/./runs",
            "s3://bucket/krishiv/c%61talog/heads",
            "s3://bucket/*/catalog/heads",
            "s3://bucket/krishiv/cat*",
            "s3://bucket/{krishiv,other}/x",
        ] {
            assert!(catalog.reached_by(path), "{path}");
        }
        for path in [
            "s3://bucket/krishiv/catalog2",
            "s3://bucket/krishiv/data/x",
            "s3://bucket/logs-*",
            "s3://other/krishiv/catalog",
            "gs://bucket/krishiv/catalog",
            "file:/krishiv/catalog",
            "jdbc:postgresql://bucket/krishiv",
        ] {
            assert!(!catalog.reached_by(path), "{path}");
        }
    }

    #[test]
    fn an_azure_catalog_is_one_place_under_every_name() {
        let catalog = place("abfss://box@acc.dfs.core.windows.net/cat");
        for path in [
            "abfs://box@acc.dfs.core.windows.net/cat/heads",
            "wasbs://box@acc.blob.core.windows.net/cat",
            "az://box/cat/heads",
        ] {
            assert!(catalog.reached_by(path), "{path}");
        }
        assert!(!catalog.reached_by("az://other/cat"));
        assert!(!catalog.reached_by("abfss://box@acc2.dfs.core.windows.net/cat"));
    }

    #[test]
    fn a_local_catalog_is_compared_with_its_links_resolved() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let catalog = place(&format!("file://{}/cat", root.display()));
        assert!(catalog.reached_by(&format!("file:{}/cat/heads", root.display())));
        assert!(catalog.reached_by(&format!("file:{}", root.display())));
        assert!(!catalog.reached_by(&format!("file:{}/data", root.display())));
    }

    #[cfg(unix)]
    #[test]
    fn a_link_into_a_local_catalog_reaches_it() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        std::fs::create_dir_all(root.join("cat/heads")).unwrap();
        std::fs::write(root.join("cat/heads/1.json"), "{}").unwrap();
        std::fs::create_dir(root.join("data")).unwrap();
        symlink(root.join("cat"), root.join("data/folder")).unwrap();
        symlink(root.join("cat/heads/1.json"), root.join("data/file.json")).unwrap();
        symlink(&root, root.join("data/above")).unwrap();
        symlink(root.join("nothing"), root.join("data/broken")).unwrap();
        symlink(root.join("data"), root.join("plain")).unwrap();
        let at = root.display();
        // The place itself may be given through a link.
        for catalog in [
            place(&format!("file://{at}/cat")),
            place(&format!("file://{at}/data/folder")),
        ] {
            assert_eq!(catalog.folder(), Some(&*root.join("cat")));
            for path in [
                "data/folder",
                "data/folder/heads/1.json",
                "data/folder/new",
                "data/folder/he*",
                "data/f%6Flder/heads",
                "data/file.json",
                "data/above",
                "data/above/c*",
                "plain/folder/heads",
                "data/broken",
            ] {
                assert!(catalog.reached_by(&format!("file:{at}/{path}")), "{path}");
                assert!(catalog.reached_by(&format!("file://{at}/{path}")), "{path}");
            }
            for path in ["data/x", "plain/x", "data/above/d*", "plain/*", "plain/f*"] {
                assert!(!catalog.reached_by(&format!("file:{at}/{path}")), "{path}");
            }
        }
    }
}
