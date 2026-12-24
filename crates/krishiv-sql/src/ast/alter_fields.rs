// SPDX-License-Identifier: Apache-2.0
//! AST nodes of Iceberg's `ALTER TABLE` extensions: partition fields, the write order and the
//! identifier fields.

use super::*;

/// `ADD|DROP|REPLACE PARTITION FIELD ..`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PartitionFieldChange {
    /// `ADD PARTITION FIELD transform [AS name]`.
    Add {
        /// The new field.
        field: PartitionTransform,
        /// Its name, if given.
        name: Option<Ident>,
        /// Source text.
        span: Span,
    },
    /// `DROP PARTITION FIELD transform`: a transform, or the name of a partition field.
    Drop {
        /// The field to drop.
        field: PartitionTransform,
        /// Source text.
        span: Span,
    },
    /// `REPLACE PARTITION FIELD transform WITH transform [AS name]`.
    Replace {
        /// The field to drop.
        from: PartitionTransform,
        /// The new field.
        to: PartitionTransform,
        /// The new field's name, if given.
        name: Option<Ident>,
        /// Source text.
        span: Span,
    },
}

/// `WRITE [DISTRIBUTED BY PARTITION] [[LOCALLY] ORDERED BY fields | UNORDERED]`, its clauses in any
/// order.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WriteSpec {
    /// `DISTRIBUTED BY PARTITION`.
    pub distributed_by_partition: bool,
    /// The ordering clause, if there is one.
    pub ordering: Option<WriteOrdering>,
    /// Source text.
    pub span: Span,
}

/// The ordering clause of a [`WriteSpec`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WriteOrdering {
    /// `UNORDERED`.
    Unordered,
    /// `[LOCALLY] ORDERED BY fields`.
    Ordered {
        /// `LOCALLY`: sorted within a task only.
        locally: bool,
        /// The sort fields.
        fields: Vec<WriteOrderItem>,
    },
}

/// One field of `WRITE ORDERED BY`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WriteOrderItem {
    /// The sorted column or transform.
    pub transform: PartitionTransform,
    /// `ASC` (`true`) or `DESC` (`false`), if written.
    pub asc: Option<bool>,
    /// `NULLS FIRST` (`true`) or `NULLS LAST` (`false`), if written.
    pub nulls_first: Option<bool>,
    /// Source text.
    pub span: Span,
}

/// `SET|DROP IDENTIFIER FIELDS columns`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct IdentifierFields {
    /// `SET` (else `DROP`).
    pub set: bool,
    /// The columns.
    pub columns: Vec<ColumnName>,
    /// Source text.
    pub span: Span,
}
