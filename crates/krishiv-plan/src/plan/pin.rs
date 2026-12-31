// SPDX-License-Identifier: Apache-2.0
//! What a query pins of a table (ADR 0037 §4): the resolved spelling of a read ([`Canonical`]),
//! the version and schema it holds ([`Pin`]) and what the analyzer asks a catalog for
//! ([`TableRead`]).

use std::sync::Arc;

use super::source::{TableVersion, TableVersionSpec, TimeTravel};

/// A read's selector as the catalog resolved it: two spellings of one state are equal, so they
/// share a pin within a query.
///
/// The table's current state in every spelling (`t`, `t VERSION AS OF 'main'`) is
/// [`Self::Current`]. A tag, a snapshot id and a timestamp never move within a query, so they are
/// the snapshot they select. A branch keeps its name: it reads with the table's current schema,
/// unlike the snapshot at its head.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
#[non_exhaustive]
pub enum Canonical {
    /// The current version.
    #[default]
    Current,
    /// The head of the named branch.
    Branch(String),
    /// One snapshot, with its own schema.
    Snapshot(i64),
    /// What the catalog derives from a version of the table instead of its rows: a metadata table
    /// (`t.files`) or its changes (`t.changes`). A scan of it names the table `t` and shares its pin.
    Metadata {
        /// The derived table's name, in lower case: `files`, `changes`.
        table: String,
        /// The version it is derived from, never itself a `Metadata`.
        of: Box<Canonical>,
    },
}

impl Canonical {
    /// What a resolved scan with the clause `travel` reads; `None` for a clause no catalog
    /// resolved, which no resolved scan has.
    #[must_use]
    pub fn of_scan(travel: Option<&TimeTravel>) -> Option<Self> {
        match travel {
            None => Some(Self::Current),
            Some(TimeTravel::Resolved(canonical)) => Some(canonical.clone()),
            Some(_) => None,
        }
    }

    /// The version of the table itself: what [`Self::Metadata`] is derived from, else `self`.
    #[must_use]
    pub fn version(&self) -> &Self {
        match self {
            Self::Metadata { of, .. } => of,
            other => other,
        }
    }

    /// The name of the derived table [`Self::Metadata`] reads; `None` for a read of the table's rows.
    #[must_use]
    pub fn metadata_table(&self) -> Option<&str> {
        match self {
            Self::Metadata { table, .. } => Some(table),
            _ => None,
        }
    }
}

/// The state of a table a query holds: the version, and the schema it is read with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Pin {
    /// The pinned version.
    pub version: TableVersion,
    /// The schema the version is read with, set only when it is not the version's own (an Iceberg
    /// branch after a schema change without a commit). `None` is the version's own schema, always so
    /// for a format without schema ids. A catalog leaves an equal id out: the plan codec writes a
    /// set id as a feature older readers refuse, and equal states must be equal pins.
    pub schema_id: Option<i32>,
}

impl From<TableVersion> for Pin {
    fn from(version: TableVersion) -> Self {
        Self {
            version,
            schema_id: None,
        }
    }
}

/// Where a write says which branch it commits to, besides the table's name. Names are as written.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct WriteBranchRequest {
    /// The write option `branch`.
    pub option: Option<String>,
    /// The session setting `spark.wap.branch`: applies to tables with `write.wap.enabled` only.
    pub wap_branch: Option<String>,
    /// The session setting `spark.wap.id`: applies to tables with `write.wap.enabled` only.
    pub wap_id: Option<String>,
}

impl WriteBranchRequest {
    /// The read a write with this request asks of a catalog: [`TableRead::Current`] when nothing
    /// is set.
    #[must_use]
    pub fn into_read(self) -> TableRead {
        if self == Self::default() {
            TableRead::Current
        } else {
            TableRead::WriteBranch(self)
        }
    }
}

/// The state of a table a catalog is asked for.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum TableRead {
    /// The current version.
    #[default]
    Current,
    /// The version a time-travel clause or reader option selects. A catalog without time travel
    /// refuses it with `UNSUPPORTED_FEATURE.TIME_TRAVEL`.
    Spec(TableVersionSpec),
    /// The state a write starts from when an option or a session setting may name the branch it
    /// commits to; the catalog decides which one applies. A table without that branch answers with
    /// its current version, where the write starts the branch. A catalog without branches refuses
    /// an option and ignores the settings.
    WriteBranch(WriteBranchRequest),
    /// The current version, unless the table publishes audited writes and has the branch the session
    /// setting `spark.wap.branch` names: then that branch. Only for a read that selects no version;
    /// a catalog without branches answers with the current version.
    SessionBranch(Arc<str>),
    /// The state this query already holds.
    Pinned(Pin),
}

impl TableRead {
    /// The pin this read asks for, if it asks for one.
    #[must_use]
    pub fn pin(&self) -> Option<Pin> {
        match self {
            Self::Pinned(pin) => Some(*pin),
            Self::Current | Self::Spec(_) | Self::WriteBranch(_) | Self::SessionBranch(_) => None,
        }
    }

    /// This read for a source that does not know Iceberg's reference options, which Spark lets it
    /// ignore: the clause alone.
    #[must_use]
    pub fn without_reference_options(self) -> Self {
        match self {
            Self::Spec(TableVersionSpec::ReaderOptions { clause, .. }) => {
                clause.map_or(Self::Current, |c| Self::Spec(c.into()))
            }
            other => other,
        }
    }
}

impl From<Option<Pin>> for TableRead {
    fn from(pin: Option<Pin>) -> Self {
        pin.map_or(Self::Current, Self::Pinned)
    }
}
