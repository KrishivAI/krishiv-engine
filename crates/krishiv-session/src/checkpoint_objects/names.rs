// SPDX-License-Identifier: Apache-2.0
//! The names of checkpoint objects, and which objects may be deleted.
//!
//! An object is `{dir}/krishiv-checkpoint/{cluster}/{session}/{checkpoint}/p{partition}-n{node}-i{incarnation}-{counter}`.
//! `{dir}` belongs to the user and can hold anything, other clusters' checkpoints included. So every delete goes
//! through this file, and it only ever answers with names it could have written itself:
//!
//! - [`CheckpointPlace::owned`]: the objects of one checkpoint, from the list its writer kept;
//! - [`Aged`]: what a daily scan of the server's own cluster found, once nothing in this process uses it.
//!
//! Anything else is kept: a name that does not parse back to exactly itself, another cluster's object, an object from
//! the future. A kept object costs storage, a deleted one can be somebody's data.

use std::collections::BTreeMap;
use std::sync::Arc;

use object_store::path::Path;

/// The folder under the checkpoint directory that holds only checkpoint objects. A bucket rule can name it.
pub(crate) const FOLDER: &str = "krishiv-checkpoint";

/// A UUID in its canonical form (36 characters, lower case), the only form an id has in an object name.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Id(Arc<str>);

impl Id {
    /// `text` when it is a canonical UUID and not the nil one, which an unset id would be.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let canonical = text.len() == 36
            && text.bytes().enumerate().all(|(i, b)| match i {
                8 | 13 | 18 | 23 => b == b'-',
                _ => matches!(b, b'0'..=b'9' | b'a'..=b'f'),
            });
        let nil = text.bytes().all(|b| matches!(b, b'0' | b'-'));
        (canonical && !nil).then(|| Self(Arc::from(text)))
    }

    /// The id as text.
    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

/// The last part of an object's name: which attempt wrote it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Part {
    /// The partition of the checkpoint.
    pub(crate) partition: u32,
    /// The node that wrote it; 0 in one process.
    pub(crate) node: u64,
    /// The start of that node; 0 in one process.
    pub(crate) incarnation: u64,
    /// Never the same twice in one incarnation, so no name is used again.
    pub(crate) counter: u64,
}

impl Part {
    fn name(self) -> String {
        let Self {
            partition,
            node,
            incarnation,
            counter,
        } = self;
        format!("p{partition}-n{node}-i{incarnation}-{counter}")
    }

    /// The part whose name is exactly `text`: `p01-…` or `p+1-…` is not one.
    fn parse(text: &str) -> Option<Self> {
        let mut fields = text.split('-');
        let part = Self {
            partition: fields.next()?.strip_prefix('p')?.parse().ok()?,
            node: fields.next()?.strip_prefix('n')?.parse().ok()?,
            incarnation: fields.next()?.strip_prefix('i')?.parse().ok()?,
            counter: fields.next()?.parse().ok()?,
        };
        (part.name() == text).then_some(part)
    }
}

/// The folder of one cluster's checkpoints under a checkpoint directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ClusterPlace {
    folder: Path,
}

impl ClusterPlace {
    /// The folder of `cluster` under the directory `dir`, a path inside its store.
    pub(crate) fn new(dir: &Path, cluster: &Id) -> Self {
        Self {
            folder: dir.clone().join(FOLDER).join(cluster.as_str()),
        }
    }

    /// What a scan lists.
    pub(crate) fn folder(&self) -> &Path {
        &self.folder
    }

    /// The place of one checkpoint of `session`.
    pub(crate) fn checkpoint(&self, session: Id, checkpoint: Id) -> CheckpointPlace {
        CheckpointPlace {
            cluster: self.clone(),
            session,
            checkpoint,
        }
    }

    /// The checkpoint and part that `path` names, when this cluster could have written it.
    fn parse(&self, path: &Path) -> Option<(CheckpointPlace, Part)> {
        let rest = path
            .as_ref()
            .strip_prefix(self.folder.as_ref())?
            .strip_prefix('/')?;
        let mut names = rest.split('/');
        let session = Id::parse(names.next()?)?;
        let checkpoint = Id::parse(names.next()?)?;
        let part = Part::parse(names.next()?)?;
        if names.next().is_some() {
            return None;
        }
        let place = self.checkpoint(session, checkpoint);
        // The name built from what was read must be the name that was read.
        (place.object(part) == *path).then_some((place, part))
    }

    /// The first half of a scan: of the `listed` objects (path and time of last change, milliseconds since 1970),
    /// those of this cluster that are more than `min_age_ms` older than `now_ms`.
    pub(crate) fn aged(
        &self,
        listed: impl IntoIterator<Item = (Path, i64)>,
        now_ms: i64,
        min_age_ms: i64,
    ) -> Aged {
        let mut found: BTreeMap<(Id, Id), Vec<Path>> = BTreeMap::new();
        for (path, changed_ms) in listed {
            // An object from the future gives a negative age: the clocks disagree, so its age is not known.
            let old = now_ms
                .checked_sub(changed_ms)
                .is_some_and(|age| age > min_age_ms.max(0));
            if !old {
                continue;
            }
            if let Some((place, _)) = self.parse(&path) {
                found
                    .entry((place.session, place.checkpoint))
                    .or_default()
                    .push(path);
            }
        }
        Aged(found)
    }
}

/// The folder of one checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CheckpointPlace {
    cluster: ClusterPlace,
    session: Id,
    checkpoint: Id,
}

impl CheckpointPlace {
    /// The name of the object of `part`.
    pub(crate) fn object(&self, part: Part) -> Path {
        self.cluster
            .folder
            .clone()
            .join(self.session.as_str())
            .join(self.checkpoint.as_str())
            .join(part.name())
    }

    /// Of the `written` names, those that are objects of this checkpoint. Its cleanup deletes these and no others.
    pub(crate) fn owned(&self, written: impl IntoIterator<Item = Path>) -> Vec<Path> {
        written
            .into_iter()
            .filter(|path| {
                self.cluster
                    .parse(path)
                    .is_some_and(|(place, _)| place == *self)
            })
            .collect()
    }
}

/// Old objects of this cluster by session and checkpoint. Whether they are still in use is not known yet, so they can
/// only be taken out through [`Self::unused`].
#[derive(Debug)]
#[must_use]
pub(crate) struct Aged(BTreeMap<(Id, Id), Vec<Path>>);

impl Aged {
    /// The second half of a scan: the objects that may be deleted. `in_use` says whether the session (first) is alive
    /// or anything still holds the checkpoint (second): a query can read a checkpoint after its session has ended.
    ///
    /// It is asked now, after the listing: asked before, a session that started in between would be missing.
    pub(crate) fn unused(self, mut in_use: impl FnMut(&Id, &Id) -> bool) -> Vec<Path> {
        self.0
            .into_iter()
            .filter(|((session, checkpoint), _)| !in_use(session, checkpoint))
            .flat_map(|(_, paths)| paths)
            .collect()
    }
}

#[cfg(test)]
mod tests;
