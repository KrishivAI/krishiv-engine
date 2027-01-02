// SPDX-License-Identifier: Apache-2.0
//! What a read names of an Iceberg table, for every catalog that serves them (I1): the last part of a name
//! (`cat.db.t.branch_x`, `cat.db.t.files`), the version an `AS OF` clause or a selector picks, and the metadata the
//! analyzer gets for it.
//!
//! The order of names is Iceberg's (`SparkCatalog.load`, 1.12.0): the full name first; only when it is no table, its
//! prefix with the last part as a metadata table (any letter case), then as a selector (case-sensitive). The
//! metadata a selector returns names the **base table**, so policies, masks and pins are the base table's.

use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::plan::{
    ReadDialect, ReadRequest, RefOptions, Selector, VersionSpec,
};
use krishiv_connectors_iceberg::{
    CHANGES_TABLE, IcebergMetadata, IcebergRead, MetadataTableKind, WriteBranch, pinned_version,
};
use krishiv_plan::analyzer::{
    FileMetadata, SparkProfile, TableColumn, TableIdent, TableKind, TableMeta,
};
use krishiv_plan::{Canonical, TableRead, TableVersionSpec, WriteBranchRequest};
use krishiv_types::StructType;

use super::unsupported;

/// A table Iceberg derives from another one and names after it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Derived {
    /// A metadata table: `t.files`.
    Metadata(MetadataTableKind),
    /// The changelog, `t.changes`: every row its snapshots inserted or deleted.
    Changes,
}

impl Derived {
    /// The derived table `name`, in any letter case.
    fn parse(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case(CHANGES_TABLE) {
            return Some(Self::Changes);
        }
        MetadataTableKind::parse(name).map(Self::Metadata)
    }
}

/// What the end of a name asks of the table before it: a derived table (`t.files`, `t.changes`), a version (`t.branch_x`,
/// `t.tag_x`, `t.snapshot_id_<n>`, `t.at_timestamp_<millis>`), or a version of a metadata table (`t.files.branch_x`).
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Part {
    derived: Option<Derived>,
    selector: Option<Selector>,
}

/// A table a name may be about once the whole name is known to be no table.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Candidate<'a> {
    pub(super) namespace: &'a [String],
    pub(super) table: &'a str,
    pub(super) part: Part,
}

/// The tables `namespace.last` may be about, in the order they are tried: the first that exists is the one read.
/// `db.t.files.branch_x` is a version of a table `db.t.files`, and without one a version of the metadata table of
/// `db.t`. Empty when the last part is no metadata table and no selector, or the name is too short.
pub(super) fn candidates<'a>(namespace: &'a [String], last: &str) -> Vec<Candidate<'a>> {
    let [parent @ .., table] = namespace else {
        return Vec::new();
    };
    if parent.is_empty() {
        return Vec::new();
    }
    let candidate = |part| Candidate {
        namespace: parent,
        table: table.as_str(),
        part,
    };
    if let Some(derived) = Derived::parse(last) {
        return vec![candidate(Part {
            derived: Some(derived),
            selector: None,
        })];
    }
    let Some(selector) = Selector::parse(last) else {
        return Vec::new();
    };
    let mut found = vec![candidate(Part {
        derived: None,
        selector: Some(selector.clone()),
    })];
    if let (Some(kind), [parent @ .., base]) = (MetadataTableKind::parse(table), parent)
        && !parent.is_empty()
    {
        found.push(Candidate {
            namespace: parent,
            table: base,
            part: Part {
                derived: Some(Derived::Metadata(kind)),
                selector: Some(selector),
            },
        });
    }
    found
}

/// `Catalog::base_tables` of a catalog of Iceberg tables: the tables a name with a metadata table or a version at its
/// end may belong to, in the order they are tried: `db.t.files`, then `db.t` for `db.t.files.branch_x`.
pub(super) fn base_idents(id: &TableIdent) -> Vec<TableIdent> {
    let bases = candidates(&id.namespace, &id.name).into_iter();
    let ident = |base: Candidate<'_>| TableIdent {
        catalog: id.catalog.clone(),
        namespace: base.namespace.to_vec(),
        name: base.table.to_owned(),
    };
    bases.map(ident).collect()
}

/// A derived table as a declared table opens it.
#[derive(Clone, Copy, Debug)]
pub(super) enum DerivedRead {
    Metadata {
        kind: MetadataTableKind,
        snapshot: Option<i64>,
    },
    /// The changes of the version of the table the scan opens.
    /// Under the read rules of the session's Spark version.
    Changes(ReadDialect),
}

/// What [`describe`] says of a read.
pub(super) struct Described {
    pub(super) meta: TableMeta,
    /// The version of the table the scan opens.
    pub(super) spec: VersionSpec,
    /// The derived table the scan reads in the table's place.
    pub(super) derived: Option<DerivedRead>,
}

/// Whether a write can start from the state `meta` was loaded in through `read`: the table as it is now or the head
/// of a branch, asked for without a time-travel clause or a pin. A read the session's branch setting left on the
/// table itself counts too: a row-level statement reads its target so, and is refused before this where the
/// setting sends its write elsewhere.
pub(super) fn is_writable(meta: &TableMeta, read: &TableRead) -> bool {
    match read {
        TableRead::Current | TableRead::WriteBranch(_) => {
            matches!(meta.canonical, Canonical::Current | Canonical::Branch(_))
        }
        TableRead::SessionBranch(_) => matches!(meta.canonical, Canonical::Current),
        _ => false,
    }
}

/// The branch a write to the table loaded as `meta` through `read` commits to: `None` for the table itself and for a
/// state no write can start from. A branch named by an option or a setting may be new; one in the name exists.
pub(super) fn write_branch(meta: &TableMeta, read: &TableRead) -> Option<WriteBranch> {
    match (&meta.canonical, read) {
        (Canonical::Branch(name), TableRead::WriteBranch(_)) => {
            Some(WriteBranch::OrNew(name.clone()))
        }
        (Canonical::Branch(name), TableRead::Current) => Some(WriteBranch::Existing(name.clone())),
        _ => None,
    }
}

/// The rules of the Spark version the caller's session follows.
pub(super) fn dialect(profile: SparkProfile) -> ReadDialect {
    if profile < SparkProfile::V4_1 {
        ReadDialect::Legacy
    } else {
        ReadDialect::Current
    }
}

/// The state a write to `named_read` starts from, that being what the table's name alone says (`named`: it has a
/// selector) and `request` the option and settings that may name a branch.
fn write_read(
    metadata: &IcebergMetadata,
    dialect: ReadDialect,
    named: bool,
    named_read: IcebergRead,
    request: &WriteBranchRequest,
) -> Result<IcebergRead, KrishivError> {
    let branch = match &named_read.canonical {
        Canonical::Current => named.then_some("main"),
        Canonical::Branch(name) => Some(name.as_str()),
        // No write starts from a snapshot or a tag, whatever the request says: the caller refuses it.
        _ => return Ok(named_read),
    };
    match metadata.write_branch(dialect, branch, request)? {
        Some(target) if Some(target.as_str()) != branch => metadata.resolve_write_branch(&target),
        _ => Ok(named_read),
    }
}

/// The metadata of the table `catalog.namespace.name` as `read` and `selector` ask for it, and the version its scan
/// opens. `None` when the selector makes the name no table.
///
/// # Errors
/// Iceberg's message for a clause and selector that contradict each other or name what is not there.
pub(super) fn describe(
    catalog: &str,
    namespace: &[String],
    name: &str,
    metadata: &IcebergMetadata,
    profile: SparkProfile,
    part: Part,
    read: &TableRead,
) -> Result<Option<Described>, KrishivError> {
    let (clause, options) = match read {
        // The name alone chooses here; `write_read` weighs it against the request.
        TableRead::Current
        | TableRead::Pinned(_)
        | TableRead::WriteBranch(_)
        | TableRead::SessionBranch(_) => (None, RefOptions::default()),
        TableRead::Spec(TableVersionSpec::ReaderOptions { clause, options }) => {
            let option = |key: &str| options.get(key).cloned();
            let options = RefOptions {
                snapshot_id: option("snapshot-id"),
                as_of_timestamp: option("as-of-timestamp"),
                branch: option("branch"),
                tag: option("tag"),
            };
            (clause.clone().map(TableVersionSpec::from), options)
        }
        TableRead::Spec(spec) => (Some(spec.clone()), RefOptions::default()),
        _ => {
            return Err(unsupported(format!(
                "this kind of read on the Iceberg catalog `{catalog}`"
            )));
        }
    };
    let ident = TableIdent {
        catalog: catalog.to_owned(),
        namespace: namespace.to_vec(),
        name: name.to_owned(),
    };
    let request = ReadRequest {
        selector: part.selector,
        clause,
        options,
    };
    if let Some(derived) = part.derived {
        // The session's branch does not reach here: Iceberg's metadata tables and changelogs have no properties, so
        // none has `write.wap.enabled`.
        let (dialect, pin) = (dialect(profile), read.pin());
        let found = match derived {
            Derived::Metadata(kind) => {
                metadata.read_metadata_table(kind, dialect, &request, pin)?
            }
            Derived::Changes => Some(metadata.read_changes(dialect, &request, pin)?),
        };
        return Ok(found.map(|found| {
            let (columns, column_comments) = columns(&found.columns);
            Described {
                meta: TableMeta {
                    ident,
                    columns,
                    pin: found.pin,
                    canonical: found.canonical,
                    kind: TableKind::Table,
                    file_metadata: FileMetadata::None,
                    column_comments,
                    identity: None,
                },
                spec: pin.map_or(VersionSpec::Current, pinned_version),
                derived: Some(match derived {
                    Derived::Metadata(kind) => DerivedRead::Metadata {
                        kind,
                        snapshot: found.snapshot,
                    },
                    Derived::Changes => DerivedRead::Changes(dialect),
                }),
            }
        }));
    }
    let named = request.selector.is_some();
    let version = match read.pin() {
        // The pin already says what the name and clause chose.
        Some(pin) => pinned_version(pin),
        None if !named && !matches!(read, TableRead::Spec(_)) => match read {
            TableRead::SessionBranch(branch) => metadata.session_branch_version(branch)?,
            _ => VersionSpec::Current,
        },
        None => match metadata.read_version(dialect(profile), &request)? {
            Some(version) => version,
            None => return Ok(None),
        },
    };
    let resolved = metadata.resolve_read(&version)?;
    let read = match read {
        TableRead::WriteBranch(request) => {
            write_read(metadata, dialect(profile), named, resolved, request)?
        }
        _ => resolved,
    };
    let (columns, column_comments) = columns(&read.snapshot.schema);
    let scan = read.version();
    let meta = TableMeta {
        ident,
        columns,
        pin: read.pin,
        canonical: read.canonical,
        kind: TableKind::Table,
        file_metadata: FileMetadata::None,
        column_comments,
        identity: None,
    };
    Ok(Some(Described {
        meta,
        spec: scan,
        derived: None,
    }))
}

/// The fields of `schema` as a table's columns, and the comments of those that have one.
fn columns(schema: &StructType) -> (Vec<TableColumn>, BTreeMap<String, String>) {
    let mut columns = Vec::new();
    let mut comments = BTreeMap::new();
    for f in schema.fields() {
        columns.push(TableColumn::new(
            f.name(),
            f.data_type().clone(),
            f.nullable(),
        ));
        if let Some(c) = f.metadata().comment() {
            comments.insert(f.name().to_owned(), c.to_owned());
        }
    }
    (columns, comments)
}

/// The branch a read follows, for the table's identity; `None` for a fixed snapshot, which a tag is too.
pub(super) fn followed_branch(canonical: &Canonical) -> Option<&str> {
    match canonical {
        Canonical::Current => Some("main"),
        Canonical::Branch(name) => Some(name),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(canonical: Canonical) -> TableMeta {
        TableMeta {
            ident: TableIdent {
                catalog: "lake".to_owned(),
                namespace: vec!["db".to_owned()],
                name: "t".to_owned(),
            },
            columns: Vec::new(),
            pin: None,
            canonical,
            kind: TableKind::Table,
            file_metadata: FileMetadata::None,
            column_comments: std::collections::BTreeMap::new(),
            identity: None,
        }
    }

    /// The candidates of the name `parts` as `namespace.table metadata selector?`.
    fn tried(parts: &[&str]) -> Vec<String> {
        let mut namespace: Vec<String> = parts.iter().map(|&p| p.to_owned()).collect();
        let last = namespace.pop().unwrap();
        candidates(&namespace, &last)
            .iter()
            .map(|c| {
                let kind = match c.part.derived {
                    None => "-",
                    Some(Derived::Metadata(kind)) => kind.name(),
                    Some(Derived::Changes) => "changes",
                };
                let version = c.part.selector.is_some();
                format!("{}.{} {kind} {version}", c.namespace.join("."), c.table)
            })
            .collect()
    }

    #[test]
    fn a_name_that_is_no_table_is_tried_in_icebergs_order() {
        assert_eq!(tried(&["db", "t", "FILES"]), ["db.t files false"]);
        assert_eq!(tried(&["db", "t", "Changes"]), ["db.t changes false"]);
        assert_eq!(tried(&["db", "t", "branch_x"]), ["db.t - true"]);
        // Iceberg has no branch of a changelog.
        assert_eq!(
            tried(&["db", "t", "changes", "branch_x"]),
            ["db.t.changes - true"]
        );
        assert_eq!(
            tried(&["db", "t", "files", "branch_x"]),
            ["db.t.files - true", "db.t files true"]
        );
        // A table called `files`, a metadata table after a selector, and names that mean nothing.
        assert_eq!(tried(&["db", "files", "branch_x"]), ["db.files - true"]);
        assert_eq!(
            tried(&["db", "t", "branch_x", "files"]),
            ["db.t.branch_x files false"]
        );
        for none in [&["db", "files"][..], &["db", "t", "other"], &["files"]] {
            assert!(tried(none).is_empty(), "{none:?}");
        }
    }

    #[test]
    fn the_bases_of_a_name_are_the_tables_it_is_tried_as() {
        let base = |namespace: &[&str], name: &str| {
            base_idents(&TableIdent {
                catalog: "lake".to_owned(),
                namespace: namespace.iter().map(|&p| p.to_owned()).collect(),
                name: name.to_owned(),
            })
            .iter()
            .map(|b| format!("{}.{}", b.namespace.join("."), b.name))
            .collect::<Vec<_>>()
        };
        assert_eq!(base(&["db", "t"], "files"), ["db.t"]);
        assert_eq!(base(&["db", "t"], "branch_x"), ["db.t"]);
        assert_eq!(
            base(&["db", "t", "files"], "branch_x"),
            ["db.t.files", "db.t"]
        );
        assert!(base(&["db"], "files").is_empty());
    }

    #[test]
    fn a_write_starts_from_the_table_or_a_branch_only() {
        let current = TableRead::Current;
        let asked = TableRead::WriteBranch(WriteBranchRequest {
            option: Some("b".to_owned()),
            wap_branch: None,
            wap_id: None,
        });
        let clause = TableRead::Spec(TableVersionSpec::Version("b".to_owned()));
        let b = || Canonical::Branch("b".to_owned());
        let named = Some(WriteBranch::Existing("b".to_owned()));
        let new = Some(WriteBranch::OrNew("b".to_owned()));
        for (canonical, read, writable, branch) in [
            (Canonical::Current, &current, true, None),
            (Canonical::Current, &asked, true, None),
            (b(), &current, true, named),
            (b(), &asked, true, new),
            (b(), &clause, false, None),
            (Canonical::Snapshot(7), &current, false, None),
            (Canonical::Snapshot(7), &asked, false, None),
        ] {
            let m = meta(canonical);
            assert_eq!(
                is_writable(&m, read),
                writable,
                "{:?} {read:?}",
                m.canonical
            );
            assert_eq!(write_branch(&m, read), branch, "{:?} {read:?}", m.canonical);
        }
    }
}
