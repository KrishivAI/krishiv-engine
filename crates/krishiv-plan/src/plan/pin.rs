// SPDX-License-Identifier: Apache-2.0
//! What a query pins of a table (ADR 0037 §4): the resolved spelling of a read ([`Canonical`]),
//! the version and schema it holds ([`Pin`]) and what the analyzer asks a catalog for
//! ([`TableRead`]).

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
    /// The state this query already holds.
    Pinned(Pin),
}

impl TableRead {
    /// The pin this read asks for, if it asks for one.
    #[must_use]
    pub fn pin(&self) -> Option<Pin> {
        match self {
            Self::Pinned(pin) => Some(*pin),
            Self::Current | Self::Spec(_) => None,
        }
    }

    /// This read for a source that does not know Iceberg's reference options, which Spark lets it
    /// ignore: the clause alone.
    #[must_use]
    pub fn without_reference_options(self) -> Self {
        match self {
            Self::Spec(TableVersionSpec::ReaderOptions { clause, .. }) => {
                clause.map_or(Self::Current, |c| Self::Spec(*c))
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
