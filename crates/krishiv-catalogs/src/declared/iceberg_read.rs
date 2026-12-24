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
    ReadDialect, ReadRequest, RefOptions, Selector, VersionSpec,
};
use krishiv_connectors_iceberg::{IcebergMetadata, pinned_version};
use krishiv_plan::analyzer::{
    FileMetadata, SparkProfile, TableColumn, TableIdent, TableKind, TableMeta,
};
use krishiv_plan::{TableRead, TableVersionSpec};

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

/// Whether a read with this selector is of the table as it is now, the only one a write may start from.
pub(super) fn is_current(selector: Option<&Selector>, read: &TableRead) -> bool {
    selector.is_none() && matches!(read, TableRead::Current)
}

/// The rules of the Spark version the caller's session follows.
fn dialect(profile: SparkProfile) -> ReadDialect {
    if profile < SparkProfile::V4_1 {
        ReadDialect::Legacy
    } else {
        ReadDialect::Current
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
        TableRead::Current | TableRead::Pinned(_) => (None, RefOptions::default()),
        TableRead::Spec(TableVersionSpec::ReaderOptions { clause, options }) => {
            let option = |key: &str| options.get(key).cloned();
            let options = RefOptions {
                snapshot_id: option("snapshot-id"),
                as_of_timestamp: option("as-of-timestamp"),
                branch: option("branch"),
                tag: option("tag"),
            };
            (clause.as_deref().cloned(), options)
        }
        TableRead::Spec(spec) => (Some(spec.clone()), RefOptions::default()),
        _ => {
            return Err(unsupported(format!(
                "this kind of read on the Iceberg catalog `{catalog}`"
            )));
        }
    };
    let version = match read.pin() {
        // The pin already says what the name and clause chose.
        Some(pin) => pinned_version(pin),
        None if is_current(selector.as_ref(), read) => VersionSpec::Current,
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
    let read = metadata.resolve_read(&version)?;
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
    };
    Ok(Some((meta, scan)))
}
