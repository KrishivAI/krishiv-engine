// SPDX-License-Identifier: Apache-2.0
//! The `protocol` action Krishiv writes itself (design note `0.4-delta-actions` §3.2, "An
//! injected `protocol` is closed over feature dependencies").
//!
//! [`close`] builds the protocol a statement commits from the protocol it read and the features
//! it adds or drops, the way delta-spark's `Protocol.withFeatures` does
//! (`actions/TableFeatureSupport.scala`):
//! - every feature added brings the features it requires, recursively ([`FEATURES`], Krishiv's
//!   copy of the kernel's `feature_requirements`);
//! - the result is a table-features protocol: `minWriterVersion` 7, and `minReaderVersion` 3 when
//!   some reader-writer feature is supported;
//! - a legacy `(1, 2)`..`(3, 6)` table keeps the features its old versions implied, listed
//!   explicitly: a writer-only one in `writerFeatures`, a reader-writer one (`columnMapping` of a
//!   `(2, 5)`/`(2, 6)` table) in both lists when the protocol goes to reader 3;
//! - reader version 2 implies `columnMapping`'s reader side (also on a `(2, 7)` table that lists
//!   it only in `writerFeatures`), so a table that keeps only that reader feature stays at
//!   reader 2, and one that gets another reader-writer feature goes to reader 3 with
//!   `columnMapping` in both lists.
//!
//! A protocol that is still open (a supported feature whose requirement is not) is an internal
//! error and is never written. The kernel's own check (`validate_feature_requirements`) is private;
//! the tests load each injectable feature's protocol through a kernel `Snapshot`, which runs it,
//! so this copy cannot drift unnoticed on a kernel bump.

use std::collections::BTreeSet;

use serde_json::{Value, json};

/// One table feature Krishiv knows how to add to a protocol.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Feature {
    /// The feature's name in `readerFeatures`/`writerFeatures`.
    pub(crate) name: &'static str,
    /// A reader-writer feature (listed in both lists), else writer-only.
    pub(crate) reader_writer: bool,
    /// The features it requires to be supported (kernel `FeatureRequirement::Supported`).
    pub(crate) requires: &'static [&'static str],
    /// The legacy `(minReaderVersion, minWriterVersion)` that implies it, if any.
    pub(crate) legacy: Option<(i32, i32)>,
}

const fn writer(name: &'static str, legacy: Option<(i32, i32)>) -> Feature {
    Feature {
        name,
        reader_writer: false,
        requires: &[],
        legacy,
    }
}

const fn reader_writer(name: &'static str, legacy: Option<(i32, i32)>) -> Feature {
    Feature {
        name,
        reader_writer: true,
        requires: &[],
        legacy,
    }
}

/// Krishiv's copy of the kernel's feature table (delta_kernel 0.30.1
/// `table_features/mod.rs`) for the features a protocol Krishiv writes may hold. Requirements
/// other than "supported" (`Enabled`, `NotEnabled`) concern configuration, not the protocol, and
/// are checked on the metaData side.
pub(crate) const FEATURES: &[Feature] = &[
    writer("appendOnly", Some((1, 2))),
    writer("invariants", Some((1, 2))),
    writer("checkConstraints", Some((1, 3))),
    writer("changeDataFeed", Some((1, 4))),
    writer("generatedColumns", Some((1, 4))),
    reader_writer("columnMapping", Some((2, 5))),
    writer("identityColumns", Some((1, 6))),
    reader_writer("deletionVectors", None),
    writer("domainMetadata", None),
    writer("inCommitTimestamp", None),
    Feature {
        name: "rowTracking",
        reader_writer: false,
        requires: &["domainMetadata"],
        legacy: None,
    },
    Feature {
        name: "clustering",
        reader_writer: false,
        requires: &["domainMetadata"],
        legacy: None,
    },
    writer("allowColumnDefaults", None),
    reader_writer("timestampNtz", None),
    reader_writer("typeWidening", None),
    reader_writer("typeWidening-preview", None),
    reader_writer("v2Checkpoint", None),
    reader_writer("vacuumProtocolCheck", None),
];

/// The entry of `name` in [`FEATURES`].
pub(crate) fn feature(name: &str) -> Option<&'static Feature> {
    FEATURES.iter().find(|f| f.name == name)
}

/// A protocol with every feature it supports listed (legacy versions' implied ones included).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Protocol {
    /// `minReaderVersion`.
    pub(crate) reader: i32,
    /// `minWriterVersion`.
    pub(crate) writer: i32,
    /// The reader-writer features supported.
    pub(crate) reader_features: BTreeSet<String>,
    /// Every feature supported (a reader-writer one is a writer feature too).
    pub(crate) writer_features: BTreeSet<String>,
}

impl Protocol {
    /// The protocol `(reader, writer)` with its listed features (`None`: not a table-features
    /// version), its legacy versions' implied features made explicit.
    pub(crate) fn new(
        reader: i32,
        writer: i32,
        reader_features: Option<Vec<String>>,
        writer_features: Option<Vec<String>>,
    ) -> Self {
        let mut r: BTreeSet<String> = match reader_features {
            Some(f) if reader >= 3 => f.into_iter().collect(),
            _ => BTreeSet::new(),
        };
        let mut w: BTreeSet<String> = match writer_features {
            Some(f) if writer >= 7 => f.into_iter().collect(),
            _ => BTreeSet::new(),
        };
        if writer < 7 {
            for f in FEATURES {
                if let Some((lr, lw)) = f.legacy
                    && writer >= lw
                    && (!f.reader_writer || reader >= lr)
                {
                    w.insert(f.name.to_owned());
                    if f.reader_writer {
                        r.insert(f.name.to_owned());
                    }
                }
            }
        }
        // Reader version 2 implies column mapping's reader side: a `(2, 7)` table lists
        // `columnMapping` only in `writerFeatures`, and it is still a reader-writer feature.
        if reader == 2 && w.contains("columnMapping") {
            r.insert("columnMapping".to_owned());
        }
        // A reader-writer feature is a writer feature too.
        w.extend(r.iter().cloned());
        Self {
            reader,
            writer,
            reader_features: r,
            writer_features: w,
        }
    }

    /// The protocol of `snapshot`.
    pub(crate) fn of_snapshot(snapshot: &delta_kernel::Snapshot) -> Self {
        let p = snapshot.table_configuration().protocol();
        let names = |f: Option<&[delta_kernel::table_features::TableFeature]>| {
            f.map(|f| f.iter().map(ToString::to_string).collect())
        };
        Self::new(
            p.min_reader_version(),
            p.min_writer_version(),
            names(p.reader_features()),
            names(p.writer_features()),
        )
    }

    /// Whether `name` is supported.
    pub(crate) fn supports(&self, name: &str) -> bool {
        self.writer_features.contains(name)
    }

    /// The `protocol` action, as a log line's JSON value.
    pub(crate) fn to_action(&self) -> Value {
        let mut p = json!({
            "minReaderVersion": self.reader,
            "minWriterVersion": self.writer,
        });
        if self.reader >= 3 {
            p["readerFeatures"] = json!(self.reader_features);
        }
        if self.writer >= 7 {
            p["writerFeatures"] = json!(self.writer_features);
        }
        json!({ "protocol": p })
    }
}

/// The protocol a commit writes when it read `read` and adds `add` and drops `drop` (feature
/// names): `Ok(None)` when it supports exactly what `read` does (nothing to write).
///
/// # Errors
/// A message for an internal error: a feature outside [`FEATURES`], a dropped feature the
/// protocol does not support or that another supported feature requires, or a protocol the
/// kernel would reject.
pub(crate) fn close(
    read: &Protocol,
    add: &[String],
    drop: &[String],
) -> Result<Option<Protocol>, String> {
    let mut reader_features = read.reader_features.clone();
    let mut writer_features = read.writer_features.clone();
    let mut todo: Vec<String> = add.to_vec();
    while let Some(name) = todo.pop() {
        let f = feature(&name).ok_or_else(|| {
            format!("Krishiv cannot add the table feature `{name}` to a Delta protocol")
        })?;
        if writer_features.insert(f.name.to_owned()) {
            todo.extend(f.requires.iter().map(|r| (*r).to_owned()));
        }
        if f.reader_writer {
            reader_features.insert(f.name.to_owned());
        }
    }
    for name in drop {
        if add.contains(name) {
            return Err(format!(
                "the table feature `{name}` is both added and dropped"
            ));
        }
        if !writer_features.remove(name) {
            return Err(format!(
                "cannot drop the table feature `{name}`: the protocol does not support it"
            ));
        }
        reader_features.remove(name);
    }
    // Closed: every supported feature's requirements are supported.
    for name in &writer_features {
        if let Some(f) = feature(name)
            && let Some(missing) = f.requires.iter().find(|r| !writer_features.contains(**r))
        {
            return Err(format!(
                "the table feature `{name}` requires `{missing}`, which the protocol would not support"
            ));
        }
    }
    if drop.is_empty()
        && reader_features == read.reader_features
        && writer_features == read.writer_features
    {
        return Ok(None);
    }
    // Reader 2 implies `columnMapping` and nothing else: a reader-2 table that keeps exactly that
    // reader feature (only writer-only features added or dropped) stays at reader 2.
    let only_implied_by_reader_two =
        reader_features.len() == 1 && reader_features.contains("columnMapping") && read.reader == 2;
    let reader = if only_implied_by_reader_two {
        2
    } else if !reader_features.is_empty() {
        3
    } else if !drop.is_empty() {
        1
    } else {
        read.reader
    };
    let closed = Protocol {
        reader,
        writer: 7,
        // At reader 2 the set holds the implied `columnMapping` (not written as a list).
        reader_features: if reader >= 2 {
            reader_features
        } else {
            BTreeSet::new()
        },
        writer_features,
    };
    // The kernel's own shape check (`Protocol::try_new` through deserialization).
    serde_json::from_value::<delta_kernel::actions::Protocol>(
        closed.to_action()["protocol"].clone(),
    )
    .map_err(|e| format!("the protocol Krishiv built is not a valid Delta protocol: {e}"))?;
    Ok(Some(closed))
}

/// The protocol delta-spark writes for a new table that supports `kernel`'s features (the
/// kernel's create protocol, a table-features `(3, 7)`) and `add` (features the kernel's create
/// cannot enable, such as `allowColumnDefaults`): delta-spark starts a table at `(1, 2)` and adds
/// each feature through `withFeature`, so the legacy `appendOnly` and `invariants` are listed, and
/// a table whose only reader-writer feature is `columnMapping` stays at reader 2
/// (`DEFAULTS.json`: `(1, 7)` with `allowColumnDefaults, invariants, appendOnly`; with column
/// mapping `(2, 7)` with `columnMapping` added to that list).
///
/// # Errors
/// A message for an internal error: a feature outside [`FEATURES`] (see [`close`]).
pub(crate) fn for_new_table(kernel: &Protocol, add: &[&str]) -> Result<Protocol, String> {
    let base = Protocol::new(1, 2, None, None);
    let features: Vec<String> = kernel
        .writer_features
        .iter()
        .cloned()
        .chain(add.iter().map(|f| (*f).to_owned()))
        .collect();
    let mut closed = close(&base, &features, &[])?.unwrap_or(base);
    if !closed.reader_features.is_empty()
        && closed.reader_features.iter().all(|f| f == "columnMapping")
    {
        closed.reader = 2;
    }
    Ok(closed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_table_with_column_defaults_has_delta_sparks_protocol() {
        let kernel = |r: &[&str], w: &[&str]| Protocol::new(3, 7, Some(s(r)), Some(s(w)));
        let p = for_new_table(&kernel(&[], &[]), &["allowColumnDefaults"]).unwrap();
        assert_eq!((p.reader, p.writer), (1, 7));
        assert_eq!(
            p.writer_features,
            set(&["allowColumnDefaults", "appendOnly", "invariants"])
        );
        assert_eq!(
            p.to_action()["protocol"].get("readerFeatures"),
            None,
            "no reader list below reader 3"
        );
        let p = for_new_table(
            &kernel(&["columnMapping"], &["columnMapping"]),
            &["allowColumnDefaults"],
        )
        .unwrap();
        assert_eq!((p.reader, p.writer), (2, 7));
        assert_eq!(
            p.writer_features,
            set(&[
                "allowColumnDefaults",
                "appendOnly",
                "columnMapping",
                "invariants"
            ])
        );
        let p = for_new_table(
            &kernel(&["deletionVectors"], &["deletionVectors"]),
            &["allowColumnDefaults"],
        )
        .unwrap();
        assert_eq!((p.reader, p.writer), (3, 7));
        assert_eq!(p.reader_features, set(&["deletionVectors"]));
        // The protocol loads through the kernel's own shape check.
        serde_json::from_value::<delta_kernel::actions::Protocol>(
            p.to_action()["protocol"].clone(),
        )
        .unwrap();
    }

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| (*x).to_owned()).collect()
    }

    fn set(v: &[&str]) -> BTreeSet<String> {
        v.iter().map(|x| (*x).to_owned()).collect()
    }

    #[test]
    fn a_legacy_table_lists_its_implied_features() {
        let p = Protocol::new(1, 2, None, None);
        assert_eq!(p.writer_features, set(&["appendOnly", "invariants"]));
        assert!(p.reader_features.is_empty());
        let p = Protocol::new(2, 5, None, None);
        assert_eq!(
            p.writer_features,
            set(&[
                "appendOnly",
                "changeDataFeed",
                "checkConstraints",
                "columnMapping",
                "generatedColumns",
                "invariants"
            ])
        );
        assert_eq!(p.reader_features, set(&["columnMapping"]));
        // Writer 5 without reader 2 does not imply column mapping's reader side.
        let p = Protocol::new(1, 5, None, None);
        assert!(!p.supports("columnMapping"));
    }

    #[test]
    fn row_tracking_brings_domain_metadata_and_keeps_legacy_features() {
        let read = Protocol::new(1, 2, None, None);
        let p = close(&read, &s(&["rowTracking"]), &[]).unwrap().unwrap();
        assert_eq!((p.reader, p.writer), (1, 7));
        assert_eq!(
            p.writer_features,
            set(&["appendOnly", "domainMetadata", "invariants", "rowTracking"])
        );
        assert!(p.to_action()["protocol"].get("readerFeatures").is_none());
    }

    #[test]
    fn a_column_mapping_table_goes_to_reader_three_with_both_lists() {
        let read = Protocol::new(2, 5, None, None);
        let p = close(&read, &s(&["deletionVectors"]), &[])
            .unwrap()
            .unwrap();
        assert_eq!((p.reader, p.writer), (3, 7));
        assert_eq!(
            p.reader_features,
            set(&["columnMapping", "deletionVectors"])
        );
        assert!(p.writer_features.contains("columnMapping"));
        assert!(p.writer_features.contains("deletionVectors"));
        assert!(p.writer_features.contains("checkConstraints"));
    }

    #[test]
    fn an_implied_feature_adds_nothing() {
        let read = Protocol::new(1, 2, None, None);
        assert_eq!(close(&read, &s(&["appendOnly"]), &[]).unwrap(), None);
        let read = Protocol::new(1, 7, None, Some(s(&["domainMetadata", "rowTracking"])));
        assert_eq!(close(&read, &s(&["domainMetadata"]), &[]).unwrap(), None);
    }

    #[test]
    fn an_unknown_feature_is_refused() {
        let read = Protocol::new(1, 2, None, None);
        let e = close(&read, &s(&["variantType"]), &[]).unwrap_err();
        assert!(e.contains("variantType"), "{e}");
    }

    #[test]
    fn a_drop_removes_the_feature_and_refuses_a_required_one() {
        let read = Protocol::new(1, 7, None, Some(s(&["domainMetadata", "rowTracking"])));
        let e = close(&read, &[], &s(&["domainMetadata"])).unwrap_err();
        assert!(e.contains("rowTracking"), "{e}");
        let p = close(&read, &[], &s(&["rowTracking"])).unwrap().unwrap();
        assert_eq!(p.writer_features, set(&["domainMetadata"]));
        let e = close(&read, &[], &s(&["appendOnly"])).unwrap_err();
        assert!(e.contains("does not support"), "{e}");
    }

    #[test]
    fn reader_two_implies_column_mapping_on_a_table_features_protocol() {
        let read = Protocol::new(2, 7, None, Some(s(&["columnMapping", "invariants"])));
        assert_eq!(read.reader_features, set(&["columnMapping"]));
        // A reader-writer feature: reader 3, column mapping in both lists.
        let p = close(&read, &s(&["deletionVectors"]), &[])
            .unwrap()
            .unwrap();
        assert_eq!((p.reader, p.writer), (3, 7));
        assert_eq!(
            p.reader_features,
            set(&["columnMapping", "deletionVectors"])
        );
        // A writer-only feature or a drop of one: reader 2 stays, no readerFeatures list.
        let p = close(&read, &s(&["changeDataFeed"]), &[]).unwrap().unwrap();
        assert_eq!((p.reader, p.writer), (2, 7));
        assert!(p.to_action()["protocol"].get("readerFeatures").is_none());
        assert!(p.supports("columnMapping"));
        let p = close(&read, &[], &s(&["invariants"])).unwrap().unwrap();
        assert_eq!((p.reader, p.writer), (2, 7));
        assert_eq!(p.writer_features, set(&["columnMapping"]));
        // Dropping column mapping leaves reader 1.
        let p = close(&read, &[], &s(&["columnMapping"])).unwrap().unwrap();
        assert_eq!((p.reader, p.writer), (1, 7));
        assert_eq!(p.writer_features, set(&["invariants"]));
    }

    #[test]
    fn a_legacy_column_mapping_table_keeps_reader_two_for_a_writer_only_feature() {
        let read = Protocol::new(2, 5, None, None);
        let p = close(&read, &s(&["changeDataFeed", "domainMetadata"]), &[])
            .unwrap()
            .unwrap();
        assert_eq!((p.reader, p.writer), (2, 7));
        assert!(p.supports("columnMapping"));
        assert!(p.supports("domainMetadata"));
    }

    #[test]
    fn dropping_the_last_reader_feature_leaves_reader_one() {
        let read = Protocol::new(
            3,
            7,
            Some(s(&["deletionVectors"])),
            Some(s(&["deletionVectors"])),
        );
        let p = close(&read, &[], &s(&["deletionVectors"]))
            .unwrap()
            .unwrap();
        assert_eq!((p.reader, p.writer), (1, 7));
        assert!(p.writer_features.is_empty());
    }
}
