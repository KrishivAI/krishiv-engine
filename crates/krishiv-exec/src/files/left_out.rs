// SPDX-License-Identifier: Apache-2.0
//! What a listing under a `_krishiv_log` directory notices beside its files: the data files the log
//! does not list, which the read leaves out, and the listed ones that are gone.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, PoisonError};

use krishiv_common::error::{
    ErrorClass, KrishivCommittedFileMissing, KrishivConcurrentCommit, KrishivError,
};
use krishiv_common::secret::OptionValue;
use object_store::path::Path;

use super::{FileReads, LocatedPath};

/// How many of the files left out a warning names.
const NAMED: usize = 3;

/// The data files one listing left out because the directory's commit log does not list them. The
/// matches of a glob are listed at the same time, so they share it.
#[derive(Debug, Default)]
pub(super) struct LeftOut(Mutex<Tally>);

#[derive(Debug, Default)]
struct Tally {
    count: u64,
    /// The first [`NAMED`] by name, whatever order they were found in.
    first: BTreeSet<String>,
}

impl LeftOut {
    /// Notes a file the read leaves out.
    pub(super) fn add(&self, file: &Path) {
        let mut tally = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        tally.count += 1;
        let name: &str = file.as_ref();
        if tally.first.len() < NAMED || tally.first.last().is_some_and(|last| name < last.as_str())
        {
            tally.first.insert(name.to_owned());
            if tally.first.len() > NAMED {
                tally.first.pop_last();
            }
        }
    }

    /// How many files were left out, and the first of them.
    pub(super) fn found(&self) -> Option<(u64, String)> {
        let tally = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        (tally.count > 0).then(|| {
            let names: Vec<&str> = tally.first.iter().map(String::as_str).collect();
            (tally.count, names.join(", "))
        })
    }

    /// Logs one warning for the read of `at` when files were left out.
    pub(super) fn warn(&self, at: &LocatedPath) {
        if let Some((count, first)) = self.found() {
            tracing::warn!(
                path = %at.display,
                files = count,
                first = %first,
                "a read left out data files that the directory's commit log (_krishiv_log) does not \
                 list: another tool added them, or a write or an overwrite by Krishiv has not \
                 finished or was stopped. To read files another tool added, load them from a \
                 directory of their own and append them with Krishiv"
            );
        }
    }
}

impl FileReads {
    /// The read option `ignoreMissingFiles`, or else the session conf.
    pub(super) fn ignores_missing_files(&self, options: &BTreeMap<String, OptionValue>) -> bool {
        let on = |v: &str| v.trim().eq_ignore_ascii_case("true");
        let option = options
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("ignoreMissingFiles"))
            .map(|(_, v)| v.as_plain().is_some_and(on));
        option.unwrap_or_else(|| {
            self.session
                .get_unregistered("spark.sql.files.ignoreMissingFiles")
                .is_some_and(on)
        })
    }
}

/// `count` files that the commit log lists for the read of `at` are not there; `first` is the first
/// of them, relative to `at`.
pub(super) fn committed_file_missing(at: &LocatedPath, first: &str, count: usize) -> KrishivError {
    let root = at.display.trim_end_matches('/');
    KrishivCommittedFileMissing {
        root: at.display.clone(),
        count: count.to_string(),
        path: format!("{root}/{first}"),
    }
    .into()
}

/// Whether listing again can help: the log changed while the read listed.
pub(super) fn may_pass(e: &KrishivError) -> bool {
    matches!(
        e.error_class(),
        ErrorClass::KrishivConcurrentCommit | ErrorClass::KrishivCommittedFileMissing
    )
}

/// The error of a read of `at` that listed as often as it may. A file missing in the last two tries
/// (`before` is the text of the try before) is gone for good; a different one each time is an
/// overwrite that keeps running.
pub(super) fn gave_up(at: &str, before: Option<&str>, last: KrishivError) -> KrishivError {
    if last.error_class() == ErrorClass::KrishivCommittedFileMissing
        && before != Some(last.to_string().as_str())
    {
        return KrishivConcurrentCommit {
            root: at.to_owned(),
            version: "the version this read started at".to_owned(),
        }
        .into();
    }
    last
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at() -> LocatedPath {
        LocatedPath {
            store: crate::files::StoreId::new("file"),
            path: Path::from("t"),
            display: "file:/t".to_owned(),
        }
    }

    #[test]
    fn the_first_names_and_the_count_are_kept() {
        let left = LeftOut::default();
        assert_eq!(left.found(), None);
        for name in ["t/e", "t/b", "t/d", "t/a", "t/c"] {
            left.add(&Path::from(name));
        }
        assert_eq!(left.found(), Some((5, "t/a, t/b, t/c".to_owned())));
    }

    #[test]
    fn a_file_missing_twice_is_gone_and_another_each_time_is_an_overwrite() {
        let gone = committed_file_missing(&at(), "p=1/a.parquet", 2);
        let text = gone.to_string();
        assert!(text.contains("file:/t/p=1/a.parquet"), "{text}");
        assert!(may_pass(&gone));
        let same = gave_up("file:/t", Some(&text), gone);
        assert_eq!(same.error_class(), ErrorClass::KrishivCommittedFileMissing);
        let other = committed_file_missing(&at(), "p=1/b.parquet", 2);
        let other = gave_up("file:/t", Some(&text), other);
        assert_eq!(other.error_class(), ErrorClass::KrishivConcurrentCommit);
    }
}
