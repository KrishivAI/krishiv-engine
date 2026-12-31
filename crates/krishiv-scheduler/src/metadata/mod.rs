// SPDX-License-Identifier: Apache-2.0
//! The cluster's metadata: what a leader has to remember when it is replaced.
//!
//! The state is a log of [`Record`]s and nothing else. [`ClusterState`] is
//! what the records add up to, and it changes only through
//! [`ClusterState::apply`], on the leader, on a follower and after a restart
//! alike. A leader asks its [`Ledger`] before it saves a record: that checks
//! the record with the same rules, against the saved state and every record
//! that is still on its way. [`MetaStore`] is the log itself.
//!
//! What a new leader can do without is not here: free slots, running
//! attempts, failure counts and the owners of sessions.

mod ids;
mod ledger;
mod query;
mod record;
mod rules;
mod state;
mod store;
#[cfg(any(test, feature = "testing"))]
pub mod testing;

pub use ids::{
    BatchId, CacheId, Digest, FillId, Opaque, PayloadRef, QueryId, Secret, StageId, UnixMillis,
};
pub use krishiv_plan_codec::task::MemberId;
pub use ledger::Ledger;
pub use query::{
    AttemptUsage, End, Extent, FailureInfo, FillToken, Holder, Intent, IntentTarget, MapOutput,
    ObjectPlace, Outputs, PinnedTable, PlanPlace, PlanRevision, Published, QueryChange,
    ReleasedPartition, ReleasedResults, Rerun, StageRerun, Submit, TableIdentity, TableIntent,
    TableVersion, Usage, WriteOutcome, WriteTarget,
};
pub use record::{
    CatalogChange, CatalogKind, ClusterOrigin, GroupUse, NewQuery, NodeRole, Notice, Record,
    TermEnd, Wish, WishCall, Worker,
};
pub use state::{ClusterState, Effect, Phase, Query, Refusal, Stage, TermInfo};
pub use store::{Batch, Index, Leadership, MetaStore, Replica, StoreError, StoreResult, Term};

#[cfg(test)]
mod tests;
