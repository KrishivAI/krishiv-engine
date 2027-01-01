// SPDX-License-Identifier: Apache-2.0
//! What a relation reads: [`ReadSource`] (an unresolved read), [`Scan`] (a resolved one), [`StreamScan`] (a streaming one),
//! [`TableVersion`] and a read's time travel ([`TimeTravel`], [`TableVersionSpec`]). Split out of
//! `plan.rs` to keep it under 2,000 lines.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::secret::OptionValue;

use crate::walk::{Node, visit_distinct};
use crate::{BoundColumn, Expr};

use super::TableIdentity;

/// What an unresolved read reads.
///
/// Option values are typed ([`OptionValue`], ADR 0038): front ends build
/// them with [`OptionValue::from_user`], so secrets never print, not even
/// through `Debug`, and never enter the canonical encoding in plaintext. `Debug`
/// of a connector read prints its option keys only: before analysis nothing
/// has asked the connector which values are sensitive.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReadSource {
    /// A table, view or CTE by name (`spark.read.table`, `FROM t`).
    Table {
        /// Name parts, e.g. `["cat", "db", "t"]`.
        name: Vec<String>,
        /// Data source options.
        options: BTreeMap<String, OptionValue>,
        /// The time-travel clause (`VERSION AS OF 1`, `@v1`, ...); `None` reads the current
        /// version. Build with [`ReadSource::table`] and [`ReadSource::with_time_travel`].
        time_travel: Option<TimeTravel>,
    },
    /// Files of a format (`spark.read.parquet(path)`).
    #[non_exhaustive]
    Files {
        /// Format name, e.g. `parquet`, as written (compared
        /// case-insensitively; a resolved [`Scan`] holds it in lower case).
        format: String,
        /// Paths or globs, typed like options (built with
        /// [`OptionValue::from_user`] under the key `path`, as Spark keeps
        /// them as the `path` option): a signed URL's credentials are secret
        /// parts.
        paths: Vec<OptionValue>,
        /// Data source options.
        options: BTreeMap<String, OptionValue>,
        /// The schema the user declared (`spark.read.schema(..)`); `None`
        /// infers it from the files. Build with [`ReadSource::files`] and
        /// [`ReadSource::with_schema`].
        schema: Option<krishiv_types::StructType>,
        /// The time-travel clause of a path read (`` parquet.`p` VERSION AS OF 1 ``);
        /// see [`ReadSource::with_time_travel`].
        time_travel: Option<TimeTravel>,
    },
    /// Arrow data held in the session's relation store (Spark's
    /// `LocalRelation`). Built only from a lease; the analyzer resolves it
    /// to a [`Scan`] with the Arrow schema's columns.
    Local(crate::LocalRelation),
    /// A table read through a connector registered with the experimental
    /// connector SDK (`krishiv-connector-sdk`, `krishiv.experimental.connectorSdk`),
    /// or a stream read through a source registered on the engine runtime.
    /// A plan carries a connector to another process by name and version: a node without the connector, or
    /// with another major or an older minor version, refuses it (`KRISHIV_CONNECTOR_UNAVAILABLE`). A source
    /// without a version (a registered stream source) is local only and refused at encode.
    #[non_exhaustive]
    Connector {
        /// The name the connector was registered under (lower case).
        name: String,
        /// Options handed to the connector, typed like a file read's.
        options: BTreeMap<String, OptionValue>,
        /// The schema the user declared; `None` lets the connector report it.
        user_schema: Option<krishiv_types::StructType>,
        /// The version the connector had at analysis; `None` before it.
        version: Option<ConnectorVersion>,
        /// The snapshot of the connector's table the whole query reads; `None` for a connector
        /// without snapshots, or before one is chosen.
        snapshot: Option<u64>,
    },
}

impl std::fmt::Debug for ReadSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Table {
                name,
                options,
                time_travel,
            } => f
                .debug_struct("Table")
                .field("name", name)
                .field("options", options)
                .field("time_travel", time_travel)
                .finish(),
            Self::Files {
                format,
                paths,
                options,
                schema,
                time_travel,
            } => f
                .debug_struct("Files")
                .field("format", format)
                .field("paths", paths)
                .field("options", options)
                .field("schema", schema)
                .field("time_travel", time_travel)
                .finish(),
            Self::Local(relation) => f.debug_tuple("Local").field(relation).finish(),
            Self::Connector {
                name,
                options,
                user_schema,
                version,
                snapshot,
            } => f
                .debug_struct("Connector")
                .field("name", name)
                .field("options", &options.keys().collect::<Vec<_>>())
                .field("user_schema", user_schema)
                .field("version", version)
                .field("snapshot", snapshot)
                .finish(),
        }
    }
}

/// The version a registered connector reports, as a plan carries it. A node reads the plan with a
/// connector of the same `major`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnectorVersion {
    /// Changes when the connector's options or behaviour are no longer compatible.
    pub major: u16,
    /// Changes when something compatible is added.
    pub minor: u16,
}

impl std::fmt::Display for ConnectorVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

impl ReadSource {
    /// A read of the table, view or CTE `name` with `options`, of its current version.
    #[must_use]
    pub fn table(name: Vec<String>, options: BTreeMap<String, OptionValue>) -> Self {
        Self::Table {
            name,
            options,
            time_travel: None,
        }
    }

    /// The time-travel clause of this read, if it has one.
    #[must_use]
    pub fn time_travel(&self) -> Option<&TimeTravel> {
        match self {
            Self::Table { time_travel, .. } | Self::Files { time_travel, .. } => {
                time_travel.as_ref()
            }
            Self::Local(_) | Self::Connector { .. } => None,
        }
    }

    /// This read with the time-travel clause `travel`; a local relation or connector read is
    /// returned unchanged (it has no versions, and no syntax gives it a clause).
    #[must_use]
    pub fn with_time_travel(mut self, travel: TimeTravel) -> Self {
        match &mut self {
            Self::Table { time_travel, .. } | Self::Files { time_travel, .. } => {
                *time_travel = Some(travel);
            }
            Self::Local(_) | Self::Connector { .. } => {}
        }
        self
    }

    /// A read of files of `format` at `paths` whose schema is inferred.
    #[must_use]
    pub fn files(
        format: impl Into<String>,
        paths: Vec<OptionValue>,
        options: BTreeMap<String, OptionValue>,
    ) -> Self {
        Self::Files {
            format: format.into(),
            paths,
            options,
            schema: None,
            time_travel: None,
        }
    }

    /// A read through the connector registered as `name`, with its schema
    /// left to the connector.
    #[must_use]
    pub fn connector(name: impl Into<String>, options: BTreeMap<String, OptionValue>) -> Self {
        Self::Connector {
            name: name.into(),
            options,
            user_schema: None,
            version: None,
            snapshot: None,
        }
    }

    /// This read with the connector's `version` filled in; any other source is returned unchanged.
    #[must_use]
    pub fn with_connector_version(mut self, version: ConnectorVersion) -> Self {
        if let Self::Connector { version: v, .. } = &mut self {
            *v = Some(version);
        }
        self
    }

    /// This connector read of `snapshot`; any other source is returned unchanged.
    #[must_use]
    pub fn with_connector_snapshot(mut self, snapshot: Option<u64>) -> Self {
        if let Self::Connector { snapshot: s, .. } = &mut self {
            *s = snapshot;
        }
        self
    }

    /// This connector read with `options`; any other source is returned unchanged.
    #[must_use]
    pub fn with_connector_options(mut self, options: BTreeMap<String, OptionValue>) -> Self {
        if let Self::Connector { options: o, .. } = &mut self {
            *o = options;
        }
        self
    }

    /// This read with the user-declared `schema`; a table read is returned
    /// unchanged (Spark's `NamedTable` has no schema).
    #[must_use]
    pub fn with_schema(mut self, schema: krishiv_types::StructType) -> Self {
        match &mut self {
            Self::Files { schema: s, .. } => *s = Some(schema),
            Self::Connector { user_schema, .. } => *user_schema = Some(schema),
            Self::Table { .. } | Self::Local(_) => {}
        }
        self
    }
}

/// A resolved read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scan {
    /// What was read.
    pub source: ReadSource,
    /// Output attributes.
    pub output: Vec<BoundColumn>,
    /// The version pinned for the whole query and the schema it is read with (ADR 0037); `None`
    /// for sources without versions.
    pub version: Option<super::Pin>,
    /// The variant extractions pushed into this read (design 0.4-VS1 §3):
    /// each named variant column is returned as the struct of its fields
    /// ([`krishiv_io::VariantRequest::output_type`]) instead of the variant.
    /// Empty unless the variant-pushdown rule rewrote the scan.
    pub variant_requests: Vec<krishiv_io::VariantRequest>,
    /// Which table is read, for a process without its catalog; `None` for a source that is not an Iceberg or Delta
    /// table. Copied from the catalog's answer ([`TableMeta::identity`](crate::analyzer::TableMeta::identity)), never computed
    /// later.
    pub identity: Option<Arc<TableIdentity>>,
}

/// A streaming read: what `readStream` builds. It is built resolved, as [`PlanNode::Range`](crate::PlanNode::Range)
/// is: the reader knows the schema before the plan exists, so its column ids are kept by the analyzer.
///
/// A plan that holds one is a streaming plan ([`LogicalPlan::is_streaming`](crate::LogicalPlan::is_streaming)); it
/// runs only through `writeStream`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamScan {
    /// The table, or the format with its options; a source that is not files (`rate`, `kafka`) has no paths.
    pub source: ReadSource,
    /// The columns of a row, with their attribute ids.
    pub output: Vec<BoundColumn>,
}

impl crate::LogicalPlan {
    /// Whether this plan reads a stream anywhere, subqueries included (Spark's `isStreaming`).
    pub fn is_streaming(&self) -> bool {
        visit_distinct(Node::Plan(self), |n| match n {
            Node::Plan(p) if matches!(p.node, crate::PlanNode::StreamScan(_)) => {
                std::ops::ControlFlow::Break(())
            }
            _ => std::ops::ControlFlow::Continue(()),
        })
        .is_break()
    }

    /// Calls `f` with the source of every read in this plan, subqueries included, each distinct
    /// read once. In an analyzed plan the views are inlined, so their reads are among them.
    pub fn for_each_source(&self, f: &mut dyn FnMut(&ReadSource)) {
        let _ = visit_distinct(Node::Plan(self), |n| {
            if let Node::Plan(p) = n {
                match &p.node {
                    crate::PlanNode::Read(source) => f(source),
                    crate::PlanNode::Scan(scan) => f(&scan.source),
                    crate::PlanNode::StreamScan(scan) => f(&scan.source),
                    _ => {}
                }
            }
            std::ops::ControlFlow::Continue(())
        });
    }
}

/// Field-metadata key the analyzer puts on every field of the generated
/// `_metadata` struct, so a table column of that name and shape is never
/// taken for it.
pub(crate) const GENERATED_METADATA_KEY: &str = "krishiv.generated_file_metadata";

/// `t` without the analyzer's provenance marker on the fields of a generated
/// `_metadata` struct: what a stored column keeps when a query's output is
/// materialized (`CREATE TABLE .. AS SELECT _metadata`), so the stored
/// values are never mistaken for the generated column.
#[must_use]
pub fn without_generated_marker(t: &krishiv_types::DataType) -> krishiv_types::DataType {
    use krishiv_types::{DataType, StructField, StructType};
    let DataType::Struct(s) = t else {
        return t.clone();
    };
    DataType::Struct(StructType::new(s.fields().iter().map(|f| {
        let mut map = f.metadata().as_map().clone();
        map.remove(GENERATED_METADATA_KEY);
        StructField::new(f.name(), f.data_type().clone(), f.nullable())
            .with_metadata(krishiv_types::Metadata::from_map(map))
    })))
}

impl Scan {
    /// The hidden `_metadata` column of a file source this scan outputs
    /// (always last), if it does: a struct of the source's own fields.
    #[must_use]
    pub fn metadata_column(&self) -> Option<&BoundColumn> {
        let c = self.output.last()?;
        let krishiv_types::DataType::Struct(s) = &c.data_type else {
            return None;
        };
        // Every field is one of the source's own (a pruned scan keeps only
        // the fields read), so a user column of this name that holds anything
        // else is a table column.
        const FIELDS: [&str; 7] = [
            "file_path",
            "file_name",
            "file_size",
            "file_block_start",
            "file_block_length",
            "file_modification_time",
            "row_index",
        ];
        (c.name == "_metadata"
            && !s.fields().is_empty()
            && s.fields().iter().all(|f| {
                FIELDS.iter().any(|n| *n == f.name())
                    && f.metadata().as_map().contains_key(GENERATED_METADATA_KEY)
            }))
        .then_some(c)
    }
}

/// A table version: an Iceberg snapshot id or a Delta table version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TableVersion(pub i64);

/// A read's time-travel clause: `VERSION AS OF v`, `TIMESTAMP AS OF e` or the `@` suffix, or the
/// `versionAsOf` / `timestampAsOf` read options (Spark's `TimeTravelSpec`). The table's catalog
/// decides what a spec means; one that cannot travel refuses it (`UNSUPPORTED_FEATURE.TIME_TRAVEL`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TimeTravel {
    /// A version or a timestamp already evaluated.
    Spec(TableVersionSpec),
    /// `TIMESTAMP AS OF expr` before analysis evaluates it ([`TimeTravel::evaluated`]). After
    /// analysis, a clause analysis did not evaluate: either one Spark refuses
    /// (`INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.*`) or a valid one the folder cannot evaluate yet (a
    /// clock function such as `current_timestamp()`, an expression reading a named session zone).
    /// Never read it as invalid.
    Timestamp(Arc<Expr>),
    /// A clause the SQL lowering cannot represent as an expression (a timestamp expression
    /// with a construct it does not lower); it is refused.
    Unlowered,
    /// What the catalog resolved the clause to: only on a resolved scan, so that a scan bound again
    /// finds the pin it was read under. Never `Canonical::Current`, which is no clause.
    Resolved(super::Canonical),
}

impl TimeTravel {
    /// The spec once a timestamp's expression is evaluated: `micros` is its value (cast to a
    /// timestamp with ANSI off in the session zone), `None` while it is not.
    #[must_use]
    pub fn evaluated(&self, micros: Option<i64>) -> Self {
        match (self, micros) {
            (Self::Timestamp(_), Some(m)) => Self::Spec(TableVersionSpec::TimestampMicros(m)),
            _ => self.clone(),
        }
    }
}

/// A read's `VERSION AS OF` or `TIMESTAMP AS OF` clause, as [`TableVersionSpec`] spells them.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum VersionClause {
    /// `VERSION AS OF`.
    Version(String),
    /// `TIMESTAMP AS OF`: microseconds since the epoch, UTC.
    TimestampMicros(i64),
}

impl From<VersionClause> for TableVersionSpec {
    fn from(clause: VersionClause) -> Self {
        match clause {
            VersionClause::Version(v) => Self::Version(v),
            VersionClause::TimestampMicros(m) => Self::TimestampMicros(m),
        }
    }
}

/// The version a read travels to (Spark's DSv2 `loadTable(ident, version)` and
/// `loadTable(ident, timestamp)`; design `0.4-iceberg-branches-tags` §2.1).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TableVersionSpec {
    /// `VERSION AS OF`: an integer literal arrives as its text, a string as written; the
    /// catalog decides what it means (a snapshot id, a ref name, a Delta version).
    Version(String),
    /// `TIMESTAMP AS OF`: microseconds since the epoch, UTC.
    TimestampMicros(i64),
    /// A read with some of [`Self::REFERENCE_OPTIONS`], beside its clause if it has one. The
    /// table's format decides: Iceberg reads them, a source that does not know them ignores them.
    ReaderOptions {
        /// The read's own clause. Not a [`TableVersionSpec`], so reader options never nest.
        clause: Option<VersionClause>,
        /// The options set, keys in lower case.
        options: BTreeMap<String, String>,
    },
}

impl TableVersionSpec {
    /// The `VERSION AS OF` or `TIMESTAMP AS OF` clause alone, without reader options.
    #[must_use]
    pub fn clause(&self) -> Option<VersionClause> {
        match self {
            Self::Version(v) => Some(VersionClause::Version(v.clone())),
            Self::TimestampMicros(m) => Some(VersionClause::TimestampMicros(*m)),
            Self::ReaderOptions { clause, .. } => clause.clone(),
        }
    }

    /// Iceberg's read options that choose a snapshot or a ref (its `SparkReadOptions`).
    pub const REFERENCE_OPTIONS: [&str; 4] = ["snapshot-id", "as-of-timestamp", "branch", "tag"];

    /// `clause` with the [`Self::REFERENCE_OPTIONS`] among `options` (keys compared
    /// case-insensitively); `clause` itself when none is set.
    #[must_use]
    pub fn with_reference_options(
        clause: Option<Self>,
        options: &BTreeMap<String, OptionValue>,
    ) -> Option<Self> {
        let set: BTreeMap<String, String> = options
            .iter()
            .filter_map(|(k, v)| {
                let key = Self::REFERENCE_OPTIONS
                    .into_iter()
                    .find(|o| k.eq_ignore_ascii_case(o))?;
                Some((key.to_owned(), v.as_plain().unwrap_or_default().to_owned()))
            })
            .collect();
        if set.is_empty() {
            return clause;
        }
        // Merged into a clause that already carries options, so the chain never deepens.
        let (clause, options) = match clause {
            Some(Self::ReaderOptions {
                clause,
                mut options,
            }) => {
                options.extend(set);
                (clause, options)
            }
            other => (other.and_then(|c| c.clause()), set),
        };
        Some(Self::ReaderOptions { clause, options })
    }

    /// What Spark's `versionAsOf` / `timestampAsOf` read options choose (keys compared
    /// case-insensitively, as Spark's `CaseInsensitiveStringMap`), with `timestamp` turning the
    /// option's text into micros (a cast with ANSI off in the session zone; `None` when the text
    /// is no timestamp). Both set is [`TimeTravelOption::Both`] (Spark's `TimeTravelSpec.create`
    /// refuses it). `None` without either option.
    #[must_use]
    pub fn from_reader_options(
        options: &BTreeMap<String, OptionValue>,
        timestamp: impl FnOnce(&str) -> Option<i64>,
    ) -> Option<TimeTravelOption> {
        let find = |key: &str| {
            options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(key))
                .map(|(_, v)| v)
        };
        let text = |v: &OptionValue| v.as_plain().unwrap_or_default().to_owned();
        match (find("versionAsOf"), find("timestampAsOf")) {
            (None, None) => None,
            (Some(_), Some(_)) => Some(TimeTravelOption::Both),
            (Some(v), None) => Some(TimeTravelOption::Spec(Self::Version(text(v)))),
            (None, Some(t)) => {
                let t = text(t);
                Some(match timestamp(&t) {
                    Some(micros) => TimeTravelOption::Spec(Self::TimestampMicros(micros)),
                    None => TimeTravelOption::InvalidTimestamp(t),
                })
            }
        }
    }
}

/// What the time-travel read options choose ([`TableVersionSpec::from_reader_options`]).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TimeTravelOption {
    /// A version or timestamp.
    Spec(TableVersionSpec),
    /// `timestampAsOf` text that is no timestamp.
    InvalidTimestamp(String),
    /// Both options set.
    Both,
}
