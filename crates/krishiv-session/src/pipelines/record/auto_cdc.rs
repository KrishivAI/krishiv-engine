// SPDX-License-Identifier: Apache-2.0
//! The stored form of an Auto CDC flow's definition.
//!
//! Like the other stored types, it writes no source text in `Debug`: [`StoredDefinition`] shows it
//! through the public type.
//!
//! [`StoredDefinition`]: super::StoredDefinition

use serde::{Deserialize, Serialize};

use super::hex;
use crate::pipeline_graph::{AutoCdcSpec, CdcColumns, CdcExpr, ScdType};

/// A stored [`AutoCdcSpec`].
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredAutoCdc {
    source: String,
    keys: Vec<String>,
    sequence_by: StoredExpr,
    delete_when: Option<StoredExpr>,
    columns: Option<StoredColumns>,
    scd_type: StoredScdType,
    track_history: Option<StoredColumns>,
    case_sensitive: bool,
}

/// A stored [`CdcExpr`].
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum StoredExpr {
    Sql(String),
    Connect {
        #[serde(with = "hex")]
        expression: Vec<u8>,
        spark_version: String,
    },
}

/// A stored [`CdcColumns`].
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum StoredColumns {
    Only(Vec<String>),
    Except(Vec<String>),
}

/// A stored [`ScdType`].
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum StoredScdType {
    Type1,
    Type2,
}

impl From<CdcExpr> for StoredExpr {
    fn from(expression: CdcExpr) -> Self {
        match expression {
            CdcExpr::Sql(text) => Self::Sql(text),
            CdcExpr::Connect {
                expression,
                spark_version,
            } => Self::Connect {
                expression,
                spark_version,
            },
        }
    }
}

impl From<StoredExpr> for CdcExpr {
    fn from(expression: StoredExpr) -> Self {
        match expression {
            StoredExpr::Sql(text) => Self::Sql(text),
            StoredExpr::Connect {
                expression,
                spark_version,
            } => Self::Connect {
                expression,
                spark_version,
            },
        }
    }
}

impl From<CdcColumns> for StoredColumns {
    fn from(columns: CdcColumns) -> Self {
        match columns {
            CdcColumns::Only(names) => Self::Only(names),
            CdcColumns::Except(names) => Self::Except(names),
        }
    }
}

impl From<StoredColumns> for CdcColumns {
    fn from(columns: StoredColumns) -> Self {
        match columns {
            StoredColumns::Only(names) => Self::Only(names),
            StoredColumns::Except(names) => Self::Except(names),
        }
    }
}

impl From<AutoCdcSpec> for StoredAutoCdc {
    fn from(spec: AutoCdcSpec) -> Self {
        Self {
            source: spec.source,
            keys: spec.keys,
            sequence_by: spec.sequence_by.into(),
            delete_when: spec.delete_when.map(Into::into),
            columns: spec.columns.map(Into::into),
            scd_type: match spec.scd_type {
                ScdType::Type1 => StoredScdType::Type1,
                ScdType::Type2 => StoredScdType::Type2,
            },
            track_history: spec.track_history.map(Into::into),
            case_sensitive: spec.case_sensitive,
        }
    }
}

impl From<StoredAutoCdc> for AutoCdcSpec {
    fn from(stored: StoredAutoCdc) -> Self {
        Self {
            source: stored.source,
            keys: stored.keys,
            sequence_by: stored.sequence_by.into(),
            delete_when: stored.delete_when.map(Into::into),
            columns: stored.columns.map(Into::into),
            scd_type: match stored.scd_type {
                StoredScdType::Type1 => ScdType::Type1,
                StoredScdType::Type2 => ScdType::Type2,
            },
            track_history: stored.track_history.map(Into::into),
            case_sensitive: stored.case_sensitive,
        }
    }
}
