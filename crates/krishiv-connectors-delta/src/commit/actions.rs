// SPDX-License-Identifier: Apache-2.0
//! The Delta log actions Krishiv writes itself (design note `0.4-delta-actions` r4, DF-0b).
//!
//! delta_kernel 0.30.1 writes `txn`, `domainMetadata` and additive schema changes
//! (`add_column(_at)`, `set_nullable`) itself; it cannot write a `metaData` that changes anything
//! else, a `protocol` on an existing table, or `cdc`. A statement stages those as
//! [`TableActions`] on its [`super::StagedCommit`]; `prepare` checks them against the snapshot
//! the statement read **before anything is committed**, and `KrishivCommitter`
//! (`commit/committer.rs`) writes them into the kernel transaction's commit file (§3.2).
//!
//! What goes where (§3.1):
//!
//! | Change | How |
//! |---|---|
//! | `txn`, `domainMetadata`, add column / nested add / drop NOT NULL | kernel ([`SchemaOp`]) |
//! | type widening, rename, drop, comment, full schema replace, TBLPROPERTIES | injected `metaData` ([`MetadataChange`]) |
//! | column defaults | injected `metaData` + `protocol` |
//! | protocol upgrade, DROP FEATURE | injected `protocol` ([`ProtocolChange`]), with `metaData` when properties change |
//! | the cube of an added file (liquid clustering) | `tags` and `clusteringProvider` on the kernel's `add` |
//! | `cdc` files of a change-data-feed table | injected `cdc` ([`CdcFile`]) |
//! | CHECK constraint, generated column, identity column | refused (§3.3, decision (a)) |
//!
//! Rules `prepare` enforces:
//! - **One `metaData`, one `protocol` per commit** (§3.2): kernel schema operations and an
//!   injected `metaData` never meet in one commit (internal error). A [`super::StagedCommit`]
//!   only ever commits an update transaction (creates and replaces have their own paths), so the
//!   kernel never emits a `protocol` beside an injected one.
//! - **Protocol closure** (`protocol::close` in `commit/protocol.rs`).
//! - **Shape rule** (§3.2, §2.8): a commit that carries adds or removes may change only
//!   properties other than row tracking, In-Commit Timestamps, column mapping and partitioning;
//!   comments; and, on a column-mapped table, rename, drop and widening of non-partition columns.
//!   A replace (`overwriteSchema`, RTAS) may change the schema but keeps partitioning, row
//!   tracking and ICT; with files it also keeps the mapping mode and each partition column's
//!   physical name and type (the adds are keyed by them).
//! - **Refusals**, each before any commit: CHECK/generated/identity metadata and their features
//!   (`DELTA_UNSUPPORTED_FEATURES_FOR_WRITE`, §3.3); a feature Krishiv's writer does not honour
//!   (the same class); `variant` columns (the same class); enabling In-Commit Timestamps on an
//!   existing table (`KRISHIV_UNSUPPORTED_FEATURE`), except where `OnIct::Enable` allows it; a
//!   replace with files changing
//!   partitioning, the mapping mode or a partition column's physical name or type
//!   (`UNSUPPORTED_FEATURE.TABLE_OPERATION`); widening a partition column inside a write
//!   (`KRISHIV_UNSUPPORTED_FEATURE`); a column mapping mode change other than none to name
//!   (`KRISHIV_UNSUPPORTED_FEATURE`); rename or drop without column mapping
//!   (`DELTA_UNSUPPORTED_RENAME_COLUMN`, `DELTA_UNSUPPORTED_DROP_COLUMN`, as delta-spark).
//!
//! After an injected commit the kernel's post-commit snapshot is stale for metadata and protocol
//! (§2.3, §2.6): Krishiv reads only `commits_since_checkpoint` from it, and no `.crc` is written.
//! **Never read a post-commit snapshot after an injected commit; reload at the committed
//! version.**
//!
//! # Known differences
//! - Enabling In-Commit Timestamps on an existing table is refused on the kernel's commit path.
//!   Krishiv's own path allows it on a writer 7 table; delta-spark also upgrades writer 2 to 6
//!   tables for it, which Krishiv refuses (design note `0.4-delta-own-commit` §2).
//! - A column mapping mode change other than none to name on an existing table is refused as
//!   `KRISHIV_UNSUPPORTED_FEATURE`; delta-spark refuses it as
//!   `DELTA_UNSUPPORTED_COLUMN_MAPPING_MODE_CHANGE`, which is not in the registry yet.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use delta_kernel::Snapshot;
use delta_kernel::actions::Metadata;
use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::{DataType, StructField, StructType};
use krishiv_common::error::{
    DeltaUnsupportedDropColumn, DeltaUnsupportedRenameColumn, InternalError, KrishivError,
    KrishivUnsupportedFeature,
};
use serde_json::{Value, json};

use super::column_mapping::{self, FieldInfo, Mode};
use super::protocol::{self, Protocol};
use super::{PartitionValues, StagedCommit, StagedRemoves};
use crate::features::{WRITABLE, table_operation, unsupported_for_write};
use crate::optimize::plan::Cube;

/// The feature named by [`ict_refused`].
pub const ENABLE_ICT_FEATURE: &str = "enabling In-Commit Timestamps on an existing Delta table";
/// The feature named when a write would widen a partition column.
pub const WIDEN_PARTITION_IN_WRITE_FEATURE: &str =
    "widening a partition column of a Delta table inside a write";
/// The operation named when a replace with files changes partitioning.
pub const REPLACE_PARTITIONING_OPERATION: &str =
    "overwriteSchema or REPLACE that changes the partitioning of an existing Delta table";
/// The table operation refused when a replace with data files changes the column mapping mode,
/// or a partition column's physical name or type, of an existing table: the files' partition
/// values are keyed by the read table's physical names.
pub const REPLACE_LAYOUT_OPERATION: &str = "overwriteSchema or REPLACE with data files that \
    changes the column mapping mode, or a partition column's physical name or type, of an \
    existing Delta table";
/// delta-spark 4.4.1's `<advice>` for a rename or drop without column mapping
/// (`DeltaErrors.columnMappingAdviceMessage` with column mapping's minimum protocol `(2, 5)`).
pub const COLUMN_MAPPING_ADVICE: &str = "
Please enable Column Mapping on your Delta table with mapping mode 'name'.
You can use one of the following commands.

ALTER TABLE table_name SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')

Note, if your table is not on the required protocol version it will be upgraded.
Column mapping requires at least protocol (2, 5)
";

/// `DELTA_UNSUPPORTED_RENAME_COLUMN`: a column renamed on a table without column mapping.
/// A column mapping mode change delta-spark refuses on an existing table (it allows only none to
/// name). delta-spark's class is `DELTA_UNSUPPORTED_COLUMN_MAPPING_MODE_CHANGE`, not vendored yet.
fn mode_change_refused(from: Mode, to: Mode) -> KrishivError {
    let name = |m: Mode| match m {
        Mode::None => "none",
        Mode::Name => "name",
        Mode::Id => "id",
    };
    unsupported(&format!(
        "changing the column mapping mode of an existing Delta table from '{}' to '{}'",
        name(from),
        name(to)
    ))
}

fn rename_without_mapping() -> KrishivError {
    DeltaUnsupportedRenameColumn {
        advice: COLUMN_MAPPING_ADVICE.to_owned(),
    }
    .into()
}

/// `DELTA_UNSUPPORTED_DROP_COLUMN`: a column dropped on a table without column mapping.
fn drop_without_mapping() -> KrishivError {
    DeltaUnsupportedDropColumn {
        advice: COLUMN_MAPPING_ADVICE.to_owned(),
    }
    .into()
}

/// The property that turns In-Commit Timestamps on.
const ICT_KEY: &str = "delta.enableInCommitTimestamps";
/// Properties of In-Commit Timestamps' enablement.
const ICT_PREFIXES: &[&str] = &["delta.enableInCommitTimestamps", "delta.inCommitTimestamp"];
/// Properties of row tracking.
const ROW_TRACKING_PREFIXES: &[&str] = &["delta.enableRowTracking", "delta.rowTracking."];
/// The property of a CHECK constraint (`delta.constraints.<name>`).
const CONSTRAINT_PREFIX: &str = "delta.constraints.";
/// Field metadata of a generated column.
const GENERATION_KEY: &str = "delta.generationExpression";
/// Field metadata prefix of an identity column.
const IDENTITY_PREFIX: &str = "delta.identity.";
/// Field metadata of a column default.
const DEFAULT_KEY: &str = "CURRENT_DEFAULT";

/// An additive schema change the kernel writes itself (§3.1 row 3).
#[derive(Debug, Clone, PartialEq)]
pub enum SchemaOp {
    /// `add_column`: a top-level column.
    AddColumn(StructField),
    /// `add_column_at`: a column inside the struct at `parent`.
    AddColumnAt {
        /// The struct column.
        parent: ColumnName,
        /// The new field.
        field: StructField,
    },
    /// `set_nullable`: drop NOT NULL.
    SetNullable(ColumnName),
}

/// A `metaData` Krishiv writes itself: the whole new action.
#[derive(Debug, Clone, PartialEq)]
pub enum MetadataChange {
    /// An evolution of the read metadata (same table id): type widening, rename, drop, comments,
    /// properties, column defaults. Columns are matched by column-mapping id on a mapped table,
    /// by name otherwise.
    Evolve(Metadata),
    /// A replace of the schema (`overwriteSchema`, RTAS of an existing table): any schema, but
    /// with files it keeps partitioning, row tracking and In-Commit Timestamps.
    Replace(Metadata),
}

impl MetadataChange {
    /// The new metadata.
    #[must_use]
    pub fn metadata(&self) -> &Metadata {
        match self {
            Self::Evolve(m) | Self::Replace(m) => m,
        }
    }
}

/// A `protocol` change Krishiv writes itself, closed over feature requirements.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProtocolChange {
    /// Features to support (with the features they require).
    pub add: Vec<String>,
    /// Features to stop supporting (DROP FEATURE).
    pub drop: Vec<String>,
}

/// A change data file (`cdc` action) of a change-data-feed table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcFile {
    /// Its path, relative to the table root, under `_change_data/`.
    pub path: String,
    /// Its partition values by physical name.
    pub partition_values: PartitionValues,
    /// Its size in bytes.
    pub size: i64,
    /// `tags`.
    pub tags: BTreeMap<String, String>,
}

/// The actions a statement asks Krishiv to write beside the kernel's (DF-0b's internal API, for
/// schema evolution DF-6, CDF writes DF-5, constraints DF-7 and protocol features DF-11).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TableActions {
    /// Additive schema changes, written by the kernel.
    pub schema_ops: Vec<SchemaOp>,
    /// An injected `metaData`.
    pub metadata: Option<MetadataChange>,
    /// An injected `protocol`.
    pub protocol: Option<ProtocolChange>,
    /// Injected `cdc` actions.
    pub cdc: Vec<CdcFile>,
    /// The cubes of the added files that liquid clustering wrote, by the path in the `add`: the
    /// kernel writes neither an `add`'s `tags` nor its `clusteringProvider`.
    pub(crate) cubes: HashMap<String, Cube>,
    /// The commit puts the table back to an earlier version.
    pub(crate) restore: Option<Restore>,
}

/// What a restore commits beside its removes. Krishiv's own path writes it, any other commit that
/// lands first is a conflict, and the sink mark beside it does not answer for the write: it goes
/// down with the table.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Restore {
    /// Files added again: scan metadata rows of the version the table goes back to. Their `add`s
    /// keep the statistics, tags, deletion vector and row ids they had there.
    pub(crate) adds: Vec<StagedRemoves>,
}

impl Restore {
    /// Whether any file is added again.
    pub(crate) fn has_files(&self) -> bool {
        self.adds.iter().any(|a| a.selection.contains(&true))
    }
}

impl TableActions {
    /// Whether nothing beyond the kernel's own actions is asked for.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.schema_ops.is_empty()
            && self.metadata.is_none()
            && self.protocol.is_none()
            && self.cdc.is_empty()
            && self.cubes.is_empty()
            && self.restore.is_none()
    }

    /// Whether the commit does more than add, remove and record changed data, so that it cannot
    /// be a prepared part of a commit.
    pub(crate) fn changes_table(&self) -> bool {
        !self.schema_ops.is_empty()
            || self.metadata.is_some()
            || self.protocol.is_some()
            || !self.cubes.is_empty()
            || self.restore.is_some()
    }
}

/// What [`prepare`] checked, ready for the committer: log lines as JSON values.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Injected {
    /// The `protocol` action, when the protocol changes.
    pub(crate) protocol: Option<Value>,
    /// The `metaData` action.
    pub(crate) metadata: Option<Value>,
    /// The `cdc` actions.
    pub(crate) cdc: Vec<Value>,
    /// The cubes of added files, by path.
    pub(crate) cubes: HashMap<String, Cube>,
    /// The commit changes metadata (conflict checker input, §3.4).
    pub(crate) changes_metadata: bool,
    /// The commit changes the protocol (conflict checker input, §3.4).
    pub(crate) changes_protocol: bool,
    /// The commit turns In-Commit Timestamps on ([`OnIct::Enable`]): the caller writes the
    /// enablement's version and time into `metadata`.
    pub(crate) enables_ict: bool,
}

impl Injected {
    /// Whether the committer has nothing to add to the kernel's actions.
    pub(crate) fn writes_nothing(&self) -> bool {
        self.protocol.is_none()
            && self.metadata.is_none()
            && self.cdc.is_empty()
            && self.cubes.is_empty()
    }
}

fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

/// The `KRISHIV_UNSUPPORTED_FEATURE` refusal of enabling In-Commit Timestamps on an existing
/// table (§3.2 statement table).
#[must_use]
pub fn ict_refused() -> KrishivError {
    unsupported(ENABLE_ICT_FEATURE)
}

fn is_true(configuration: &HashMap<String, String>, key: &str) -> bool {
    configuration
        .get(key)
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

/// The entries of `configuration` whose key starts with one of `prefixes`.
fn with_prefixes<'a>(
    configuration: &'a HashMap<String, String>,
    prefixes: &[&str],
) -> BTreeMap<&'a str, &'a str> {
    configuration
        .iter()
        .filter(|(k, _)| prefixes.iter().any(|p| k.starts_with(p)))
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect()
}

/// A metaData whose schema, configuration or description differ from `read`'s and which keeps
/// everything else (id, name, format, partitioning, creation time): the starting point of an
/// evolution ([`MetadataChange::Evolve`]).
///
/// # Errors
/// A schema the kernel cannot serialize (internal error).
pub fn evolve_metadata(
    read: &Metadata,
    schema: Option<&StructType>,
    configuration: Option<HashMap<String, String>>,
    description: Option<Option<String>>,
) -> Result<Metadata, KrishivError> {
    let schema_string = match schema {
        Some(s) => serde_json::to_string(s)
            .map_err(|e| internal(format!("a Delta schema that does not serialize: {e}")))?,
        None => read.schema_string().clone(),
    };
    Ok(Metadata::from_parts(
        read.id().to_owned(),
        read.name().map(str::to_owned),
        description.unwrap_or_else(|| read.description().map(str::to_owned)),
        read.format_provider().to_owned(),
        read.format_options().clone(),
        schema_string,
        read.partition_columns().to_vec(),
        read.created_time(),
        configuration.unwrap_or_else(|| read.configuration().clone()),
    ))
}

/// The table features a metaData's configuration and schema need (kernel enablement and
/// `PROTOCOL.md`): each must be supported by the protocol the commit leaves.
fn needed_features(
    configuration: &HashMap<String, String>,
    schema: &StructType,
) -> BTreeSet<&'static str> {
    let mut need = BTreeSet::new();
    if Mode::of(configuration).is_mapped() {
        need.insert("columnMapping");
    }
    for (key, feature) in [
        ("delta.enableChangeDataFeed", "changeDataFeed"),
        ("delta.enableDeletionVectors", "deletionVectors"),
        ("delta.appendOnly", "appendOnly"),
        ("delta.enableRowTracking", "rowTracking"),
        (ICT_KEY, "inCommitTimestamp"),
    ] {
        if is_true(configuration, key) {
            need.insert(feature);
        }
    }
    if configuration
        .get("delta.checkpointPolicy")
        .map(String::as_str)
        == Some("v2")
    {
        need.insert("v2Checkpoint");
    }
    for f in column_mapping::walk(schema) {
        if f.field.metadata.contains_key(DEFAULT_KEY) {
            need.insert("allowColumnDefaults");
        }
    }
    if has_type(schema, &|t| {
        matches!(
            t,
            DataType::Primitive(delta_kernel::schema::PrimitiveType::TimestampNtz)
        )
    }) {
        need.insert("timestampNtz");
    }
    need
}

/// Whether some column's type, or a type inside it (struct fields, array elements, map keys and
/// values), satisfies `pred`.
fn has_type(schema: &StructType, pred: &dyn Fn(&DataType) -> bool) -> bool {
    fn inside(t: &DataType, pred: &dyn Fn(&DataType) -> bool) -> bool {
        pred(t)
            || match t {
                DataType::Struct(s) => s.fields().any(|f| inside(&f.data_type, pred)),
                DataType::Array(a) => inside(a.element_type(), pred),
                DataType::Map(m) => inside(m.key_type(), pred) || inside(m.value_type(), pred),
                _ => false,
            }
    }
    schema.fields().any(|f| inside(&f.data_type, pred))
}

/// The refusals a metaData carries: CHECK constraints, generated and identity columns (§3.3)
/// and `variant` columns, which Krishiv's writer does not write.
pub(in crate::commit) fn refused_features(
    configuration: &HashMap<String, String>,
    schema: &StructType,
) -> BTreeSet<&'static str> {
    let mut refused = BTreeSet::new();
    if configuration
        .keys()
        .any(|k| k.starts_with(CONSTRAINT_PREFIX))
    {
        refused.insert("checkConstraints");
    }
    for f in column_mapping::walk(schema) {
        if f.field.metadata.contains_key(GENERATION_KEY) {
            refused.insert("generatedColumns");
        }
        if f.field
            .metadata
            .keys()
            .any(|k| k.starts_with(IDENTITY_PREFIX))
        {
            refused.insert("identityColumns");
        }
    }
    // Krishiv's writer writes no `variant` value yet (`features.rs`: `variantType` is refused
    // for writes until the writer passes the Variant round trip).
    if has_type(schema, &|t| matches!(t, DataType::Variant(_))) {
        refused.insert("variantType");
    }
    refused
}

/// Whether the staged commit carries data-file actions.
fn has_files(staged: &StagedCommit) -> bool {
    staged.adds.iter().any(|b| b.num_rows() > 0)
        || staged
            .removes
            .iter()
            .chain(&staged.dv_updates)
            .any(|r| r.selection.iter().any(|s| *s))
        || !staged.dv_descriptors.is_empty()
        || (staged.actions.restore.as_ref()).is_some_and(Restore::has_files)
}

/// What a commit path does with a metaData that turns In-Commit Timestamps on for an existing
/// table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnIct {
    /// The path cannot write the enablement: [`ict_refused`].
    Refuse,
    /// The path writes the enablement's version and time ([`Injected::enables_ict`]). Allowed for
    /// an evolved metaData without data files on a writer 7 table, else [`ict_refused`].
    Enable,
}

/// What a commit path does with a metaData that turns In-Commit Timestamps on for an existing
/// table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnIct {
    /// The path cannot write the enablement: [`ict_refused`].
    Refuse,
    /// The path writes the enablement's version and time ([`Injected::enables_ict`]). Allowed for
    /// an evolved metaData without data files on a writer 7 table, else [`ict_refused`].
    Enable,
}

/// Checks `staged.actions` against `snapshot`, the snapshot its statement read, and builds what
/// the committer writes. Runs before any attempt, so a refusal leaves no commit.
///
/// # Errors
/// The refusals of the module documentation; an internal error for a staging that breaks the
/// one-action, closure or shape rules (a caller's bug, never a user's statement).
pub(crate) fn prepare(
    snapshot: &Snapshot,
    staged: &StagedCommit,
    on_ict: OnIct,
) -> Result<Injected, KrishivError> {
    let actions = &staged.actions;
    let table = staged.table.as_str();
    if !actions.schema_ops.is_empty() && actions.metadata.is_some() {
        return Err(internal(
            "a Delta commit holds kernel schema operations and an injected metaData: build the \
             whole new metaData instead (one metaData per commit)",
        ));
    }
    if !actions.schema_ops.is_empty() && actions.protocol.is_some() {
        return Err(internal(
            "a Delta commit holds kernel schema operations and an injected protocol: the kernel \
             may write its own protocol for them (one protocol per commit)",
        ));
    }
    let files = has_files(staged);
    let read_protocol = Protocol::of_snapshot(snapshot);
    let read_metadata = snapshot.table_configuration().metadata();

    // The protocol, closed over feature requirements.
    let new_protocol = match &actions.protocol {
        None => None,
        Some(change) => {
            let closed =
                protocol::close(&read_protocol, &change.add, &change.drop).map_err(internal)?;
            if let Some(p) = &closed {
                let refused: Vec<&str> = p
                    .writer_features
                    .iter()
                    .map(String::as_str)
                    .filter(|f| !WRITABLE.contains(f))
                    .collect();
                if !refused.is_empty() {
                    return Err(unsupported_for_write(table, &refused));
                }
            }
            closed
        }
    };
    let effective = new_protocol.as_ref().unwrap_or(&read_protocol);

    let enables_ict = actions.metadata.as_ref().is_some_and(|change| {
        !is_true(read_metadata.configuration(), ICT_KEY)
            && is_true(change.metadata().configuration(), ICT_KEY)
    });
    // A legacy protocol is not upgraded for them (design note `0.4-delta-own-commit` §2).
    let may_enable_ict = on_ict == OnIct::Enable
        && matches!(actions.metadata, Some(MetadataChange::Evolve(_)))
        && !files
        && read_protocol.writer >= 7;
    let metadata = match &actions.metadata {
        None => None,
        Some(change) => Some(check_metadata(
            table,
            read_metadata,
            effective,
            change,
            files,
            enables_ict && !may_enable_ict,
        )?),
    };

    // cdc files: only on a change-data-feed table, only under `_change_data/`.
    let cdf_on = actions
        .metadata
        .as_ref()
        .map_or(read_metadata.configuration(), |m| {
            m.metadata().configuration()
        });
    let mut cdc = Vec::with_capacity(actions.cdc.len());
    for file in &actions.cdc {
        if !is_true(cdf_on, "delta.enableChangeDataFeed") {
            return Err(internal(format!(
                "a cdc action on the Delta table {table}, which does not have the change data feed on"
            )));
        }
        if !file.path.starts_with("_change_data/")
            || file
                .path
                .split('/')
                .any(|s| s.is_empty() || s == "." || s == "..")
        {
            return Err(internal(format!(
                "the cdc file `{}` is not under `_change_data/`",
                file.path
            )));
        }
        let mut action = json!({
            "path": file.path,
            "partitionValues": file.partition_values.iter().collect::<BTreeMap<_, _>>(),
            "size": file.size,
            "dataChange": false,
        });
        if !file.tags.is_empty() {
            action["tags"] = json!(file.tags);
        }
        cdc.push(json!({ "cdc": action }));
    }

    Ok(Injected {
        cubes: actions.cubes.clone(),
        changes_protocol: new_protocol.is_some(),
        protocol: new_protocol.map(|p| p.to_action()),
        changes_metadata: metadata.is_some() || !actions.schema_ops.is_empty(),
        metadata,
        cdc,
        enables_ict,
    })
}

/// Checks an injected metaData (see the module) and returns its log line.
fn check_metadata(
    table: &str,
    read: &Metadata,
    protocol: &Protocol,
    change: &MetadataChange,
    files: bool,
    refuse_ict: bool,
) -> Result<Value, KrishivError> {
    let new = change.metadata();
    let replace = matches!(change, MetadataChange::Replace(_));
    let read_config = read.configuration();
    let new_config = new.configuration();
    let read_schema = read
        .parse_schema()
        .map_err(|e| internal(format!("the read Delta schema does not parse: {e}")))?;
    let new_schema = new
        .parse_schema()
        .map_err(|e| internal(format!("the new Delta schema does not parse: {e}")))?;

    // §3.3 (a): no CHECK constraint, generated or identity column is ever written.
    let refused = refused_features(new_config, &new_schema);
    if !refused.is_empty() {
        return Err(unsupported_for_write(
            table,
            &refused.into_iter().collect::<Vec<_>>(),
        ));
    }
    if refuse_ict {
        return Err(ict_refused());
    }
    if !replace && new.id() != read.id() {
        return Err(internal(format!(
            "an evolved metaData of the Delta table {table} has another table id"
        )));
    }
    // Partitioning.
    if new.partition_columns() != read.partition_columns() {
        if replace && files {
            return Err(table_operation(table, REPLACE_PARTITIONING_OPERATION));
        }
        if !replace {
            return Err(internal(format!(
                "an evolved metaData of the Delta table {table} changes its partition columns"
            )));
        }
    }
    for c in new.partition_columns() {
        if !new_schema.contains(c) {
            return Err(internal(format!(
                "the partition column `{c}` is not a column of the new schema"
            )));
        }
    }
    // A replace with files: the adds are keyed by the read table's physical partition columns,
    // so the mapping mode and each partition column's physical name and type stay as read.
    if replace && files {
        let layout = |config: &HashMap<String, String>, schema: &StructType, c: &str| {
            schema.field(c).map(|f| {
                let info = FieldInfo {
                    path: vec![c.to_owned()],
                    field: f,
                };
                let physical = if Mode::of(config).is_mapped() {
                    info.physical_name().map(str::to_owned)
                } else {
                    Some(c.to_owned())
                };
                (physical, f.data_type.clone())
            })
        };
        let same = Mode::of(read_config) == Mode::of(new_config)
            && new.partition_columns().iter().all(|c| {
                layout(read_config, &read_schema, c) == layout(new_config, &new_schema, c)
            });
        if !same {
            return Err(table_operation(table, REPLACE_LAYOUT_OPERATION));
        }
    }
    // Properties that change the shape of a commit's adds or commitInfo.
    if files {
        let mut fixed: Vec<&str> = ROW_TRACKING_PREFIXES.to_vec();
        fixed.extend(ICT_PREFIXES);
        if !replace {
            fixed.push(column_mapping::MODE_KEY);
        }
        if with_prefixes(read_config, &fixed) != with_prefixes(new_config, &fixed) {
            return Err(internal(format!(
                "a Delta commit with data files changes row tracking, In-Commit Timestamps or \
                 column mapping properties of {table}: that needs a metadata-only commit"
            )));
        }
    }
    // Features the new metadata needs must be supported.
    let missing: Vec<&str> = needed_features(new_config, &new_schema)
        .into_iter()
        .filter(|f| !protocol.supports(f))
        .collect();
    if !missing.is_empty() {
        return Err(internal(format!(
            "the new metaData of the Delta table {table} needs the table features [{}], which \
             its protocol does not support: add them in the same commit",
            missing.join(", ")
        )));
    }

    let read_mode = Mode::of(read_config);
    let new_mode = Mode::of(new_config);
    if read_mode.is_mapped() && !new_mode.is_mapped() {
        return Err(internal(format!(
            "turning column mapping off on the Delta table {table}"
        )));
    }
    // delta-spark changes the mode of an existing table only from none to name.
    if !replace && read_mode != new_mode && (read_mode.is_mapped() || new_mode != Mode::Name) {
        return Err(mode_change_refused(read_mode, new_mode));
    }
    if new_mode.is_mapped() {
        check_mapping(
            table,
            read_config,
            new_config,
            &read_schema,
            &new_schema,
            read_mode.is_mapped(),
            !replace && !read_mode.is_mapped(),
        )?;
    }
    if !replace {
        check_columns(
            table,
            &read_schema,
            &new_schema,
            read.partition_columns(),
            read_mode.is_mapped() && new_mode.is_mapped(),
            protocol,
            files,
        )?;
    }
    let value = serde_json::to_value(new)
        .map_err(|e| internal(format!("a Delta metaData that does not serialize: {e}")))?;
    Ok(json!({ "metaData": value }))
}

/// The column-mapping invariants of a mapped new schema (§3.2 "Column mapping").
fn check_mapping(
    table: &str,
    read_config: &HashMap<String, String>,
    new_config: &HashMap<String, String>,
    read_schema: &StructType,
    new_schema: &StructType,
    read_mapped: bool,
    enabling: bool,
) -> Result<(), KrishivError> {
    let bad = |m: String| internal(format!("column mapping of the Delta table {table}: {m}"));
    // Turning mapping on for an existing table: its files were written with logical names, so
    // each column that already exists keeps its own name as physical name (delta-spark;
    // `column_mapping::enable_on_existing`).
    let existing: BTreeSet<Vec<String>> = if enabling {
        column_mapping::walk(read_schema)
            .into_iter()
            .map(|f| f.path)
            .collect()
    } else {
        BTreeSet::new()
    };
    let read_max = column_mapping::max_column_id(read_config).map_err(|e| bad(e.to_string()))?;
    let new_max = column_mapping::max_column_id(new_config).map_err(|e| bad(e.to_string()))?;
    if new_max < read_max {
        return Err(bad(format!(
            "maxColumnId goes down from {read_max} to {new_max}"
        )));
    }
    let read_ids: HashMap<i64, Option<String>> = if read_mapped {
        column_mapping::walk(read_schema)
            .iter()
            .filter_map(|f| f.id().map(|id| (id, f.physical_name().map(str::to_owned))))
            .collect()
    } else {
        HashMap::new()
    };
    let mut seen = BTreeSet::new();
    let mut physical: BTreeMap<Vec<String>, BTreeSet<String>> = BTreeMap::new();
    for f in column_mapping::walk(new_schema) {
        let (Some(id), Some(name)) = (f.id(), f.physical_name()) else {
            return Err(bad(format!("`{}` has no id or physical name", f.dotted())));
        };
        if !seen.insert(id) {
            return Err(bad(format!("the id {id} is used twice")));
        }
        if id > new_max {
            return Err(bad(format!(
                "`{}` has id {id} above maxColumnId {new_max}",
                f.dotted()
            )));
        }
        if existing.contains(&f.path) && name != f.field.name {
            return Err(bad(format!(
                "turning column mapping on gives the existing column `{}` the physical name \
                 `{name}`: an existing column keeps its own name",
                f.dotted()
            )));
        }
        let parent = f.path[..f.path.len() - 1].to_vec();
        if !physical.entry(parent).or_default().insert(name.to_owned()) {
            return Err(bad(format!("the physical name `{name}` is used twice")));
        }
        match read_ids.get(&id) {
            Some(old) if old.as_deref() != Some(name) => {
                return Err(bad(format!("`{}` changes its physical name", f.dotted())));
            }
            None if read_mapped && id <= read_max => {
                return Err(bad(format!("`{}` reuses the id {id}", f.dotted())));
            }
            _ => {}
        }
    }
    Ok(())
}

/// The column changes of an evolution (see the module): matched by id on a mapped table, by
/// logical path otherwise.
fn check_columns(
    table: &str,
    read_schema: &StructType,
    new_schema: &StructType,
    partition_columns: &[String],
    mapped: bool,
    protocol: &Protocol,
    files: bool,
) -> Result<(), KrishivError> {
    let key = |f: &FieldInfo<'_>| -> String {
        match (mapped, f.id()) {
            (true, Some(id)) => format!("#{id}"),
            _ => f.dotted(),
        }
    };
    let read_fields = column_mapping::walk(read_schema);
    let new_fields: HashMap<String, FieldInfo<'_>> = column_mapping::walk(new_schema)
        .into_iter()
        .map(|f| (key(&f), f))
        .collect();
    let is_partition =
        |f: &FieldInfo<'_>| f.path.len() == 1 && partition_columns.contains(&f.path[0]);
    let shape = |what: &str| {
        internal(format!(
            "a Delta commit with data files {what} on {table}: that needs a metadata-only commit"
        ))
    };
    let widening_supported =
        protocol.supports("typeWidening") || protocol.supports("typeWidening-preview");
    let mut matched = BTreeSet::new();
    for old in &read_fields {
        let k = key(old);
        let Some(new) = new_fields.get(&k) else {
            // Gone: a drop (mapped), or a rename or drop (unmapped).
            if !mapped {
                // A rename keeps the number of fields under the same parent; a drop lowers it.
                let parent = &old.path[..old.path.len() - 1];
                let under = |fields: &mut dyn Iterator<Item = &FieldInfo<'_>>| {
                    fields
                        .filter(|f| f.path.len() == old.path.len() && f.path.starts_with(parent))
                        .count()
                };
                let renamed = under(&mut read_fields.iter()) == under(&mut new_fields.values());
                return Err(if renamed {
                    rename_without_mapping()
                } else {
                    drop_without_mapping()
                });
            }
            if is_partition(old) {
                return Err(internal(format!(
                    "dropping the partition column `{}`",
                    old.dotted()
                )));
            }
            continue;
        };
        matched.insert(k);
        if new.path != old.path {
            if is_partition(old) {
                return Err(internal(format!(
                    "renaming the partition column `{}`",
                    old.dotted()
                )));
            }
            if files && !mapped {
                return Err(shape("renames a column"));
            }
        }
        if new.field.nullable != old.field.nullable {
            if !new.field.nullable {
                return Err(internal(format!(
                    "setting NOT NULL on `{}` through an injected metaData",
                    old.dotted()
                )));
            }
            if files {
                return Err(shape("drops NOT NULL"));
            }
        }
        let (from, to) = (&old.field.data_type, &new.field.data_type);
        if column_mapping::shallow_type(from) != column_mapping::shallow_type(to) {
            let (DataType::Primitive(f), DataType::Primitive(t)) = (from, to) else {
                return Err(internal(format!("changing the type of `{}`", old.dotted())));
            };
            if !column_mapping::is_widening(f, t) {
                return Err(internal(format!(
                    "changing `{}` from {f:?} to {t:?}, which is not a Delta type widening",
                    old.dotted()
                )));
            }
            if !column_mapping::records_change(new.field, f, t) {
                return Err(internal(format!(
                    "the widening of `{}` is not recorded in delta.typeChanges",
                    old.dotted()
                )));
            }
            if !widening_supported {
                return Err(internal(format!(
                    "widening `{}` needs the typeWidening table feature",
                    old.dotted()
                )));
            }
            if files && is_partition(old) {
                return Err(unsupported(WIDEN_PARTITION_IN_WRITE_FEATURE));
            }
            if files && !mapped {
                return Err(shape("widens a column"));
            }
        }
    }
    if files && new_fields.keys().any(|k| !matched.contains(k)) {
        return Err(shape(
            "adds a column through an injected metaData (the kernel's add_column writes it)",
        ));
    }
    Ok(())
}
