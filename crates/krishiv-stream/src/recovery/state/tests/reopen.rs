// SPDX-License-Identifier: Apache-2.0
//! Going on in the same instances after a clean end (0.4 F14), and every case that must clone instead.

use std::collections::BTreeSet;

use futures::TryStreamExt as _;

use super::durable::durable;
use super::*;
use crate::generation::{
    EndReason, GenerationEnd, GenerationStart, OnCorruptCheckpoint, VerifyOutcome,
};
use crate::recovery::Started;

/// One query: its log, its state and what it may take.
struct Query {
    store: Arc<InMemory>,
    state: QueryState,
    log: TestLog,
    budget: Arc<InstanceBudget>,
    pool: Arc<dyn MemoryPool>,
}

impl Query {
    async fn new() -> Self {
        let (store, state) = durable();
        Self {
            store,
            state,
            log: log().await,
            budget: InstanceBudget::new(8),
            pool: pool(1024 * MIB),
        }
    }

    async fn start(&self) -> (Started, OpenState) {
        self.start_with(OnCorruptCheckpoint::Previous).await
    }

    async fn start_with(&self, on_corrupt: OnCorruptCheckpoint) -> (Started, OpenState) {
        let checks = starting(&self.state, plan(2), &self.budget, &self.pool);
        let mut config = config(&self.state);
        config.on_corrupt_checkpoint = on_corrupt;
        let started = start(&self.log, &config, &checks).await.unwrap();
        let open = checks.open(&started).await.unwrap();
        (started, open)
    }

    /// A checkpoint of `open` at `epoch`.
    async fn checkpoint(&self, started: &Started, open: &mut OpenState, epoch: u64) -> Manifest {
        let m = manifest(epoch, started.generation, 2, commit(open, epoch).await);
        append(&self.log, &m).await;
        m
    }

    /// Ends the run as planned, with what the close says.
    async fn end(&self, started: &Started, closed_at: Option<u64>) {
        let end = GenerationEnd {
            reason: EndReason::Graceful,
            verify: VerifyOutcome::NotNeeded,
            state_removed: false,
            last_manifest: closed_at,
            closed_at,
        };
        self.log.create_end(started.generation, &end).await.unwrap();
    }

    /// A first run with one checkpoint, closed; what the close said.
    async fn first_run(&self) -> (Started, Option<u64>) {
        let (started, mut open) = self.start().await;
        assert!(!started.reopen, "nothing to go on from");
        let m = self.checkpoint(&started, &mut open, 1).await;
        let (claim, closed_at) = open.close_at(Some(&m)).await;
        drop(claim);
        (started, closed_at)
    }

    /// How many files of the state have `part` in their path.
    async fn files(&self, part: &str) -> usize {
        let files = self.store.list(Some(&Path::from("q/state")));
        let files: Vec<_> = files.try_collect().await.unwrap();
        (files.iter())
            .filter(|f| f.location.as_ref().contains(part))
            .count()
    }

    /// Whether a compaction ended within two seconds: it writes its files, then a manifest that names them.
    async fn compacted(&self) -> bool {
        let tables = self.files("/compacted/").await;
        let mut manifests = None;
        for _ in 0..200 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            let now = self.files("/manifest/").await;
            match manifests {
                Some(before) if now > before => return true,
                None if self.files("/compacted/").await > tables => manifests = Some(now),
                _ => {}
            }
        }
        false
    }

    /// The instances there are, as their directories.
    async fn instances(&self) -> BTreeSet<String> {
        let files: Vec<_> = self
            .store
            .list(Some(&Path::from("q/state")))
            .try_collect()
            .await
            .unwrap();
        files
            .iter()
            .map(|f| {
                let parts: Vec<_> = f.location.parts().take(5).collect();
                Path::from_iter(parts).to_string()
            })
            .collect()
    }

    /// The next start clones: two more instances, the rows of epoch 1.
    async fn clones(&self) {
        let before = self.instances().await;
        let (started, open) = self.start().await;
        assert!(!started.reopen);
        assert_eq!(rows(&open, 1).await, expected(2, 1));
        assert_eq!(self.instances().await.len(), before.len() + 2);
        drop(open.close().await);
    }
}

#[tokio::test]
async fn runs_after_clean_ends_go_on_in_the_same_instances() {
    let q = Query::new().await;
    let (started, closed_at) = q.first_run().await;
    assert_eq!(closed_at, Some(1));
    q.end(&started, closed_at).await;
    let first = q.instances().await;
    assert_eq!(first.len(), 2);

    for epoch in 2..=4 {
        let (started, mut open) = q.start().await;
        assert!(started.reopen);
        assert_eq!(rows(&open, epoch - 1).await, expected(2, epoch - 1));
        let m = q.checkpoint(&started, &mut open, epoch).await;
        let (claim, closed_at) = open.close_at(Some(&m)).await;
        drop(claim);
        assert_eq!(closed_at, Some(epoch));
        q.end(&started, closed_at).await;
        assert_eq!(q.instances().await, first);
    }
}

/// A compaction after the last checkpoint leaves files that only the instance names. The check that a start owes in the
/// background reads the files of the checkpoint, so such a start clones; one that owes none checks them itself.
#[tokio::test]
async fn files_that_the_background_check_never_reads_are_not_gone_on_with() {
    let q = Query::new().await;
    let (started, mut open) = q.start().await;
    let mut epoch = 0;
    let newest = loop {
        epoch += 1;
        assert!(epoch < 40, "no compaction after a checkpoint");
        let m = q.checkpoint(&started, &mut open, epoch).await;
        if epoch >= 4 && q.compacted().await {
            break m;
        }
    };
    let (claim, closed_at) = open.close_at(Some(&newest)).await;
    drop(claim);
    assert_eq!(closed_at, Some(epoch));
    q.end(&started, closed_at).await;
    let first = q.instances().await;

    let (started, open) = q.start_with(OnCorruptCheckpoint::Fail).await;
    assert!(started.reopen && started.background.is_none());
    assert_eq!(rows(&open, epoch).await, expected(2, epoch));
    assert_eq!(q.instances().await, first);
    let (claim, closed_at) = open.close_at(Some(&newest)).await;
    drop(claim);
    assert_eq!(closed_at, Some(epoch));
    q.end(&started, closed_at).await;

    let (started, open) = q.start().await;
    assert!(started.reopen && started.background.is_some());
    assert_eq!(rows(&open, epoch).await, expected(2, epoch));
    assert!(q.instances().await.len() > first.len());
}

/// A run without a commit leaves the instances as it found them: the one after it may go on as well.
#[tokio::test]
async fn a_run_without_a_commit_is_still_clean() {
    let q = Query::new().await;
    let (started, closed_at) = q.first_run().await;
    q.end(&started, closed_at).await;
    let (started, open) = q.start().await;
    let restored = started.restored.clone();
    let (claim, closed_at) = open.close_at(restored.as_ref()).await;
    drop(claim);
    assert_eq!(closed_at, Some(1));
    q.end(&started, closed_at).await;
    let (started, open) = q.start().await;
    assert!(started.reopen);
    assert_eq!(rows(&open, 1).await, expected(2, 1));
}

#[tokio::test]
async fn a_run_that_died_or_ended_without_the_proof_is_cloned() {
    let q = Query::new().await;
    q.first_run().await;
    // No end record at all.
    q.clones().await;

    let q = Query::new().await;
    let (started, _) = q.first_run().await;
    q.end(&started, None).await;
    q.clones().await;
}

/// The epoch the close vouches for must be the one that is restored.
#[tokio::test]
async fn a_proof_for_another_epoch_is_cloned() {
    let q = Query::new().await;
    let (started, _) = q.first_run().await;
    q.end(&started, Some(2)).await;
    q.clones().await;
}

/// A run in between may have opened the instances, whatever it left behind.
#[tokio::test]
async fn a_run_after_the_clean_end_makes_the_next_one_clone() {
    let q = Query::new().await;
    let (started, closed_at) = q.first_run().await;
    q.end(&started, closed_at).await;
    let (second, mut open) = q.start().await;
    assert!(second.reopen);
    // Its second epoch is in the instances, but no manifest names it.
    commit(&mut open, 2).await;
    drop(open.close().await);
    q.clones().await;
}

/// A start that has its log entry but no generation record yet may still open the instances.
#[tokio::test]
async fn a_start_that_left_only_its_log_entry_makes_the_next_one_clone() {
    let q = Query::new().await;
    let (started, closed_at) = q.first_run().await;
    q.end(&started, closed_at).await;
    let checks = starting(&q.state, plan(2), &q.budget, &q.pool);
    let slow = start(&q.log, &config(&q.state), &checks).await.unwrap();
    assert!(slow.reopen);
    drop(checks);
    for path in [
        GenerationStart::path(slow.generation),
        crate::generation::GenerationRestore::path(slow.generation),
    ] {
        q.log.root.delete(&path).await.unwrap();
    }
    q.clones().await;
}

/// The close vouches for the newest manifest only when every instance holds exactly its state.
#[tokio::test]
async fn a_close_vouches_only_for_exactly_the_manifests_state() {
    let q = Query::new().await;
    // An epoch after the manifest.
    let (started, mut open) = q.start().await;
    let m = q.checkpoint(&started, &mut open, 1).await;
    commit(&mut open, 2).await;
    assert_eq!(open.close_at(Some(&m)).await.1, None);

    // A handle that went to a task, and no manifest.
    let (started, mut open) = q.start().await;
    let m = q.checkpoint(&started, &mut open, 2).await;
    let handles = open.handles.get_mut(&StateOperatorId(0)).unwrap();
    drop(handles.pop());
    assert_eq!(open.close_at(Some(&m)).await.1, None);
    let (_, open) = q.start().await;
    assert_eq!(open.close_at(None).await.1, None);
}
