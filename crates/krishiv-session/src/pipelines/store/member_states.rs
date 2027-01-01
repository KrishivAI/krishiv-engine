// SPDX-License-Identifier: Apache-2.0
//! What the incremental refreshes of a pipeline's members recorded (design `0.4-ivm-refresh-core-interface.md`
//! §11.2): the counterpart of the `state` of a view in the view store, for views a pipeline owns.
//!
//! A member has no entry in the view store, so `REFRESH MATERIALIZED VIEW` does not find it. Its state goes when
//! a deploy removes the member, and the next run deletes its files; a changed definition keeps it, and the next
//! refresh sees the change.

use super::{DatasetName, PipelineCatalog};
use crate::mv::store::MvState;

/// The recorded state of one member.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct MemberState {
    /// The id of the member's table at the last refresh: a table created again has another one.
    pub(crate) table_id: Option<String>,
    pub(crate) state: MvState,
}

impl MemberState {
    /// The queries whose saved state may still be in the pipeline's storage.
    pub(super) fn root_ids(&self) -> impl Iterator<Item = &str> {
        let state = &self.state;
        let root = state.root.iter().map(|root| root.query_id.as_str());
        let pending = (state.pending_root.iter()).map(|root| root.query_id.as_str());
        let old = (state.abandoned_roots.iter()).map(|root| root.query_id.as_str());
        root.chain(pending).chain(old)
    }
}

/// A [`MemberState`] as the catalog holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredMemberState {
    pub(crate) member: MemberState,
    /// Another number after every write, never used twice in a catalog.
    pub(crate) revision: u64,
}

impl PipelineCatalog {
    /// The state the last refresh of `member` recorded.
    #[cfg_attr(
        not(any(test, all(feature = "delta", feature = "streaming-state"))),
        expect(dead_code, reason = "only the incremental refresh uses it")
    )]
    pub(crate) fn member_state(
        &self,
        pipeline_id: &str,
        member: &DatasetName,
    ) -> Option<&StoredMemberState> {
        self.member_states.get(pipeline_id)?.get(member)
    }

    /// Records the state of `member` for a run of `version`, when the recorded one is still at `expected`
    /// (`None`: there is none), and returns the new revision. `None`, writing nothing, when it is not, or when a
    /// deploy after `version` removed the member.
    #[cfg_attr(
        not(any(test, all(feature = "delta", feature = "streaming-state"))),
        expect(dead_code, reason = "only the incremental refresh uses it")
    )]
    pub(crate) fn replace_member_state(
        &mut self,
        pipeline_id: &str,
        member: &DatasetName,
        version: u64,
        expected: Option<u64>,
        state: MemberState,
    ) -> Option<u64> {
        let found = self.member_state(pipeline_id, member).map(|s| s.revision);
        if found != expected || self.removed_after(pipeline_id, member, version) {
            return None;
        }
        self.member_state_revision += 1;
        let revision = self.member_state_revision;
        self.member_states
            .entry(pipeline_id.to_owned())
            .or_default()
            .insert(
                member.clone(),
                StoredMemberState {
                    member: state,
                    revision,
                },
            );
        Some(revision)
    }

    /// The saved state of the members that deploys removed, until [`Self::forget_removed_roots`]: each the member
    /// and the id of the query that wrote it.
    #[cfg_attr(
        not(any(test, all(feature = "delta", feature = "streaming-state"))),
        expect(dead_code, reason = "only the incremental refresh uses it")
    )]
    pub(crate) fn removed_roots(&self, pipeline_id: &str) -> &[(DatasetName, String)] {
        (self.removed_roots.get(pipeline_id)).map_or(&[], Vec::as_slice)
    }

    /// Takes the `deleted` ones out of [`Self::removed_roots`].
    #[cfg_attr(
        not(any(test, all(feature = "delta", feature = "streaming-state"))),
        expect(dead_code, reason = "only the incremental refresh uses it")
    )]
    pub(crate) fn forget_removed_roots(
        &mut self,
        pipeline_id: &str,
        deleted: &[(DatasetName, String)],
    ) {
        if let Some(roots) = self.removed_roots.get_mut(pipeline_id) {
            roots.retain(|root| !deleted.contains(root));
        }
    }

    /// Whether a deploy after `version` removed `member`: an open run of `version` then records nothing of it.
    pub(super) fn removed_after(
        &self,
        pipeline_id: &str,
        member: &DatasetName,
        version: u64,
    ) -> bool {
        self.removed_at
            .get(pipeline_id)
            .and_then(|all| all.get(member))
            .is_some_and(|at| *at > version)
    }
}
