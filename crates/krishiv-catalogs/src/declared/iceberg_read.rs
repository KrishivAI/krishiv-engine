// SPDX-License-Identifier: Apache-2.0
//! What a read names of an Iceberg table, for every catalog that serves them (I1): the last part of a name
//! (`cat.db.t.branch_x`, `cat.db.t.files`), the version an `AS OF` clause or a selector picks, and the metadata the
//! analyzer gets for it.
//!
//! The order of names is Iceberg's (`SparkCatalog.load`, 1.12.0): the full name first; only when it is no table, its
//! prefix with the last part as a metadata table (any letter case), then as a selector (case-sensitive). The
//! metadata a selector returns names the **base table**, so policies, masks and pins are the base table's.

use krishiv_common::error::{KrishivCatalogTableUnsupported, KrishivError};
use krishiv_connectors_iceberg::plan::{
    ReadDialect, ReadRequest, RefOptions, Selector, VersionSpec, WriteDestination,
};
use krishiv_connectors_iceberg::{IcebergMetadata, IcebergRead, WriteBranch, pinned_version};
use krishiv_plan::analyzer::{
    FileMetadata, SparkProfile, TableColumn, TableIdent, TableKind, TableMeta,
};
use krishiv_plan::{Canonical, TableRead, TableVersionSpec, WriteBranchRequest};

use super::table::is_metadata_table;
use super::{quoted, unsupported};

/// What the last part of a name means when the whole name is no table and its prefix is one.
pub(super) enum LastPart {
    /// `t.files`: one of Iceberg's metadata tables.
    MetadataTable,
    /// `t.branch_x`, `t.tag_x`, `t.snapshot_id_<n>`, `t.at_timestamp_<millis>`.
    Selector(Selector),
}

impl LastPart {
    /// `part` as a metadata table or a selector; `None` when it is neither.
    pub(super) fn parse(part: &str) -> Option<Self> {
        if is_metadata_table(part) {
            return Some(Self::MetadataTable);
        }
        Selector::parse(part).map(Self::Selector)
    }
}

/// The table a name with a [`LastPart`] belongs to: the namespace's own prefix and the table. `None` when the name
/// is too short to have one.
pub(super) fn base_table(namespace: &[String]) -> Option<(&[String], &str)> {
    match namespace {
        [parent @ .., table] if !parent.is_empty() => Some((parent, table)),
        _ => None,
    }
}

/// `Catalog::base_table` of a catalog of Iceberg tables: the table of [`base_table`] when the last part of `id` may
/// name a metadata table or a version.
pub(super) fn base_ident(id: &TableIdent) -> Option<TableIdent> {
    LastPart::parse(&id.name)?;
    let (parent, table) = base_table(&id.namespace)?;
    Some(TableIdent {
        catalog: id.catalog.clone(),
        namespace: parent.to_vec(),
        name: table.to_owned(),
    })
}

/// The refusal of the metadata table `name` of the table `namespace` spells (design P3-T067 §4.1): its bounds would
/// show values a masked column hides.
pub(super) fn metadata_table_refused(
    catalog: &str,
    parent: &[String],
    table: &str,
    name: &str,
) -> KrishivError {
    let relation = parent
        .iter()
        .map(String::as_str)
        .chain([table])
        .map(quoted)
        .collect::<Vec<_>>()
        .join(".");
    KrishivCatalogTableUnsupported {
        catalog: quoted(catalog),
        relation_name: relation,
        feature: format!("the Iceberg metadata table {}", quoted(name)),
    }
    .into()
}

/// Whether a write can start from the state `meta` was loaded in through `read`: the table as it is now or the head
/// of a branch, asked for without a time-travel clause or a pin. `named`: the name has a selector, so the branch is the
/// statement's own and not the one of the session's setting. A read the setting left on the table itself counts too, as
/// the plain read it is; a row-level statement reads its target with [`TableRead::WriteBranch`].
pub(super) fn is_writable(meta: &TableMeta, read: &TableRead, named: bool) -> bool {
    match read {
        TableRead::SessionBranch(_) if !named => matches!(meta.canonical, Canonical::Current),
        TableRead::Current | TableRead::WriteBranch(_) | TableRead::SessionBranch(_) => {
            matches!(
                meta.canonical,
                Canonical::Current | Canonical::Branch(_) | Canonical::Staged(_)
            )
        }
        _ => false,
    }
}

/// The branch a write to the table loaded as `meta` through `read` commits to: `None` for the table itself and for a
/// state no write can start from. A branch named by an option or a setting may be new; one in the name (`named`, as for
/// [`is_writable`]) exists.
pub(super) fn write_branch(meta: &TableMeta, read: &TableRead, named: bool) -> Option<WriteBranch> {
    match (&meta.canonical, read) {
        (Canonical::Branch(name), TableRead::WriteBranch(_)) => {
            Some(WriteBranch::OrNew(name.clone()))
        }
        (Canonical::Staged(id), TableRead::WriteBranch(_)) => Some(WriteBranch::Staged(id.clone())),
        (Canonical::Branch(name), TableRead::Current) => Some(WriteBranch::Existing(name.clone())),
        (Canonical::Branch(name), TableRead::SessionBranch(_)) if named => {
            Some(WriteBranch::Existing(name.clone()))
        }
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
        WriteDestination::Branch(target) if Some(target.as_str()) != branch => {
            metadata.resolve_write_branch(&target)
        }
        WriteDestination::Staged(id) => metadata.resolve_staged_write(&id),
        WriteDestination::Table | WriteDestination::Branch(_) => Ok(named_read),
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
    selector: Option<Selector>,
    read: &TableRead,
) -> Result<Option<(TableMeta, VersionSpec)>, KrishivError> {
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
    let named = selector.is_some();
    let version = match read.pin() {
        // The pin already says what the name and clause chose.
        Some(pin) => pinned_version(pin),
        None if !named && !matches!(read, TableRead::Spec(_)) => match read {
            TableRead::SessionBranch(branch) => metadata.session_branch_version(branch)?,
            _ => VersionSpec::Current,
        },
        None => {
            let request = ReadRequest {
                selector,
                clause,
                options,
            };
            match metadata.read_version(dialect(profile), &request)? {
                Some(version) => version,
                None => return Ok(None),
            }
        }
    };
    let resolved = metadata.resolve_read(&version)?;
    let read = match read {
        TableRead::WriteBranch(request) => {
            write_read(metadata, dialect(profile), named, resolved, request)?
        }
        _ => resolved,
    };
    let mut columns = Vec::new();
    let mut column_comments = std::collections::BTreeMap::new();
    for f in read.snapshot.schema.fields() {
        columns.push(TableColumn::new(
            f.name(),
            f.data_type().clone(),
            f.nullable(),
        ));
        if let Some(c) = f.metadata().comment() {
            column_comments.insert(f.name().to_owned(), c.to_owned());
        }
    }
    let scan = read.version();
    let meta = TableMeta {
        ident: TableIdent {
            catalog: catalog.to_owned(),
            namespace: namespace.to_vec(),
            name: name.to_owned(),
        },
        columns,
        pin: read.pin,
        canonical: read.canonical,
        kind: TableKind::Table,
        file_metadata: FileMetadata::None,
        column_comments,
        identity: None,
    };
    Ok(Some((meta, scan)))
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

    #[test]
    fn a_write_starts_from_the_table_or_a_branch_only() {
        let current = TableRead::Current;
        let asked = TableRead::WriteBranch(WriteBranchRequest {
            option: Some("b".to_owned()),
            wap_branch: None,
            wap_id: None,
        });
        let session = TableRead::SessionBranch("audit".into());
        let clause = TableRead::Spec(TableVersionSpec::Version("b".to_owned()));
        let b = || Canonical::Branch("b".to_owned());
        let existing = Some(WriteBranch::Existing("b".to_owned()));
        let new = Some(WriteBranch::OrNew("b".to_owned()));
        for (canonical, read, named, writable, branch) in [
            (Canonical::Current, &current, false, true, None),
            (Canonical::Current, &asked, false, true, None),
            (Canonical::Current, &session, false, true, None),
            (b(), &current, true, true, existing.clone()),
            (b(), &asked, false, true, new),
            // The branch of the session's setting is read; one in the name is written too.
            (b(), &session, false, false, None),
            (b(), &session, true, true, existing),
            (b(), &clause, false, false, None),
            (Canonical::Snapshot(7), &current, true, false, None),
            (Canonical::Snapshot(7), &asked, true, false, None),
            (Canonical::Snapshot(7), &session, true, false, None),
            (
                Canonical::Staged("w1".to_owned()),
                &asked,
                false,
                true,
                Some(WriteBranch::Staged("w1".to_owned())),
            ),
        ] {
            let m = meta(canonical);
            let case = format!("{:?} {read:?} {named}", m.canonical);
            assert_eq!(is_writable(&m, read, named), writable, "{case}");
            assert_eq!(write_branch(&m, read, named), branch, "{case}");
        }
    }
}
