// SPDX-License-Identifier: Apache-2.0
//! The records of the log. The kind numbers are those of the stored format,
//! so each variant names its own.

use std::sync::Arc;

use krishiv_common::Principal;

use super::{Digest, MemberId, Opaque, QueryChange, QueryId, Secret, Submit, Term, UnixMillis};

/// One entry of the cluster's state.
#[derive(Debug, Clone, PartialEq)]
pub enum Record {
    /// Kind 100: the protocol version in which the cluster writes from here
    /// on.
    ClusterVersion {
        /// The version.
        protocol: u32,
    },
    /// Kind 101: a node of the cluster, as it is from here on.
    Worker(Worker),
    /// Kind 102: the first record of every leader.
    TermStart {
        /// The leader's term.
        term: Term,
        /// The leader.
        member: MemberId,
        /// The version of its binary.
        binary_version: String,
        /// How the term before it ended. `None` in the first term, and in
        /// the records of release 0.4, which do not say it.
        previous: Option<TermEnd>,
    },
    /// Kind 103: where the cluster comes from.
    ClusterOrigin(ClusterOrigin),
    /// Kind 104: a query that the leader accepted, or the cancel of one that
    /// it does not know.
    Query {
        /// Its id.
        id: QueryId,
        /// What is known of it.
        query: NewQuery,
    },
    /// Kind 105: a change of one query.
    QueryChange {
        /// The query.
        id: QueryId,
        /// The change.
        change: QueryChange,
    },
    /// Kind 106: an ended query is forgotten.
    QueryRemoved {
        /// The query.
        id: QueryId,
        /// Whether a person asked for it. Without that a write whose outcome
        /// is still to be looked up after a restore stays.
        dismissed: bool,
    },
    /// Kind 107: one change of the catalog.
    Catalog {
        /// The catalog revision from here on.
        revision: u64,
        /// The change.
        change: CatalogChange,
    },
    /// Kind 108: the configuration of the resource groups.
    Resources {
        /// The catalog revision from here on.
        revision: u64,
        /// The whole configuration.
        config: Opaque,
    },
    /// Kind 109: what the resource groups have used of their quotas. It
    /// replaces the one before.
    QuotaUse {
        /// When the running period began.
        period_start: UnixMillis,
        /// The use of each group.
        groups: Vec<GroupUse>,
    },
    /// Kind 110: something that a person has to know and acknowledge.
    Notice(Notice),
    /// Kind 111: a token no longer counts.
    TokenRevoked {
        /// The catalog revision from here on.
        revision: u64,
        /// The token's id, never the token.
        token: String,
        /// When the token would have ended by itself.
        expires: UnixMillis,
        /// Now. Revoked tokens that have ended by then are forgotten.
        at: UnixMillis,
    },
    /// Kind 112: a new key for page tokens and confirmations. The one before
    /// it stays valid, older ones do not.
    MacKey {
        /// The key's number, one more than the last.
        number: u64,
        /// The key.
        key: Secret<32>,
        /// When it was made.
        at: UnixMillis,
    },
}

/// How a term ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TermEnd {
    /// The leader passed it on.
    HandedOver,
    /// The leader was lost.
    Lost,
}

/// Where a cluster comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusterOrigin {
    /// It was created new, as incarnation 1.
    CreatedNew {
        /// The cluster's id, a UUID.
        cluster: [u8; 16],
        /// 1.
        incarnation: u64,
    },
    /// It goes on from an older copy of its state. Whatever was running in
    /// that copy has ended, with a result that nobody knows.
    Restored {
        /// The cluster's id.
        cluster: [u8; 16],
        /// Higher than that of the copy.
        incarnation: u64,
        /// The export or the log that the copy came from.
        source: String,
        /// The last index of the copy.
        position: u64,
        /// When it was restored.
        at: UnixMillis,
    },
}

/// What a node does in the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRole {
    /// It runs tasks.
    Worker,
    /// It keeps the log, and can lead.
    Coordinator,
}

/// What an administrator wants a worker to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wish {
    /// Take tasks.
    Active,
    /// Finish the running tasks and take no new ones.
    Drain {
        /// How long the running tasks may take, in milliseconds.
        grace_ms: u64,
    },
    /// Drain, pass the outputs on and end. It cannot be taken back.
    Leave {
        /// How long the running tasks may take, in milliseconds.
        grace_ms: u64,
    },
}

/// The administrator's call that set a [`Wish`], so that a repeat of the call
/// gets the first answer, also from a new leader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WishCall {
    /// The id of the request.
    pub request: String,
    /// The answer it got.
    pub answer: Opaque,
}

/// A node of the cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Worker {
    /// The node's id, kept in its work directory.
    pub node: String,
    /// The identity in the certificate that registered the node first, when
    /// the cluster uses TLS. Another one cannot take the node's id.
    pub certificate: Option<String>,
    /// Its role.
    pub role: NodeRole,
    /// What it is asked to do.
    pub wish: Wish,
    /// Grows by one with each change of the wish. A worker follows only a
    /// higher one than it has seen.
    pub wish_revision: u64,
    /// The call that set the wish.
    pub call: Option<WishCall>,
    /// Whether it was removed. Its id is never used again.
    pub removed: bool,
}

/// A query's first record.
#[derive(Debug, Clone, PartialEq)]
pub enum NewQuery {
    /// The leader accepted it.
    Submitted(Arc<Submit>),
    /// A cancel came for an id that no record has. It is kept so that a late
    /// submit of the same principal is refused.
    CancelledBefore {
        /// Who cancelled.
        principal: Principal,
        /// When.
        at: UnixMillis,
    },
}

/// The kinds of definitions in the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CatalogKind {
    /// A function.
    Function,
    /// A grant.
    Grant,
    /// A row filter.
    RowFilter,
    /// A column mask.
    ColumnMask,
}

/// One change of the catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogChange {
    /// The definition of this kind and name is now this one.
    Put {
        /// Its kind.
        kind: CatalogKind,
        /// Its name.
        name: String,
        /// The definition.
        definition: Opaque,
    },
    /// The definition is gone.
    Remove {
        /// Its kind.
        kind: CatalogKind,
        /// Its name.
        name: String,
    },
    /// Every function that an earlier release kept in a file of its own has
    /// been taken over. A cluster that never had such a file says it when it
    /// is created.
    FunctionsImported,
}

/// What one resource group has used in the running period.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupUse {
    /// The group.
    pub group: String,
    /// CPU time in milliseconds.
    pub cpu_ms: u64,
    /// Scanned bytes.
    pub scanned_bytes: u64,
}

/// Something that a person has to know.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Notice {
    /// It happened.
    Raised {
        /// Its number, one more than the last.
        number: u64,
        /// What happened.
        text: String,
        /// When.
        at: UnixMillis,
    },
    /// Somebody has seen it.
    Acknowledged {
        /// Its number.
        number: u64,
        /// Who.
        by: String,
        /// When.
        at: UnixMillis,
    },
}

impl Record {
    /// The number of the kind in the stored format.
    #[must_use]
    pub const fn kind(&self) -> u32 {
        match self {
            Self::ClusterVersion { .. } => 100,
            Self::Worker(_) => 101,
            Self::TermStart { .. } => 102,
            Self::ClusterOrigin(_) => 103,
            Self::Query { .. } => 104,
            Self::QueryChange { .. } => 105,
            Self::QueryRemoved { .. } => 106,
            Self::Catalog { .. } => 107,
            Self::Resources { .. } => 108,
            Self::QuotaUse { .. } => 109,
            Self::Notice(_) => 110,
            Self::TokenRevoked { .. } => 111,
            Self::MacKey { .. } => 112,
        }
    }
}

impl NewQuery {
    /// The principal that the query belongs to.
    #[must_use]
    pub fn principal(&self) -> &Principal {
        match self {
            Self::Submitted(submit) => &submit.principal,
            Self::CancelledBefore { principal, .. } => principal,
        }
    }

    /// The digest of the submit message, `None` for a cancel.
    #[must_use]
    pub fn digest(&self) -> Option<&Digest> {
        match self {
            Self::Submitted(submit) => Some(&submit.digest),
            Self::CancelledBefore { .. } => None,
        }
    }
}
