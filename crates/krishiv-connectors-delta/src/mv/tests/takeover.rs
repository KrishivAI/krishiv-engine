// SPDX-License-Identifier: Apache-2.0
//! Two runs of one pipeline on one table: the second starts with a higher token while the first
//! is paused between its sink commit and its checkpoint. Each epoch is in the table once, and
//! every kind of commit of the first run is refused from the second run's first commit on.

use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::ErrorClass;
use krishiv_exec::mv_table::{
    MvCommit, SinkCommit, SinkFence, commit_append, commit_delta, commit_overwrite,
};

use super::delta_apply::keyed;
use super::sink::{batch, committed, group};
use super::*;
use crate::commit::RetryLimits;
use crate::mv::{DeltaMvTable, MvWriter};

const OLD: u64 = 5;
const NEW: u64 = 6;

fn by(token: u64, epoch: u64) -> MvCommit {
    group(epoch).with_fence(SinkFence::new(own(), Some("pipe"), Some(token), 1).unwrap())
}

fn rows(keys: std::ops::Range<i64>) -> Vec<(i64, i64)> {
    keys.map(|k| (k, k * 10)).collect()
}

struct Runs {
    env: Env,
    sink: DeltaMvTable,
}

impl Runs {
    fn new(own_commit: bool) -> Self {
        let env = Env::bare();
        let retry = RetryLimits {
            max_attempts: 5,
            timeout: Duration::from_secs(30),
            backoff_min: Duration::from_millis(1),
            backoff_max: Duration::from_millis(2),
            own_commit,
        };
        let sink = (env.mv.clone()).with_writer(MvWriter::new(Arc::clone(&env.pool), retry));
        Self { env, sink }
    }

    fn append(&self, c: &MvCommit, keys: &[i64]) -> krishiv_exec::Result<SinkCommit> {
        let (head, rows) = (v(self.env.head()), vec![batch(keys)]);
        (self.env.rt).block_on(commit_append(&self.sink, c, head, TABLE_ID, rows))
    }

    fn overwrite(&self, c: &MvCommit, keys: &[i64]) -> krishiv_exec::Result<SinkCommit> {
        let (schema, rows) = (batch(&[]).schema(), vec![batch(keys)]);
        (self.env.rt).block_on(commit_overwrite(&self.sink, c, TABLE_ID, schema, rows))
    }

    fn delta(&self, c: &MvCommit, change: &[(i64, i64, i64)]) -> krishiv_exec::Result<SinkCommit> {
        let (head, change) = (v(self.env.head()), keyed(change));
        (self.env.rt).block_on(commit_delta(&self.sink, c, head, TABLE_ID, &change))
    }

    /// Every kind of commit of the old run is refused and leaves the table as it is.
    fn assert_old_run_is_out(&self, epoch: u64) {
        let (head, live) = (self.env.head(), self.env.kv());
        let late = by(OLD, epoch);
        for (kind, r) in [
            ("append", self.append(&late, &[90])),
            ("overwrite", self.overwrite(&late, &[91])),
            ("delta", self.delta(&late, &[(92, 920, 1)])),
        ] {
            let err = r.expect_err(kind);
            assert_eq!(
                err.error_class(),
                ErrorClass::KrishivSinkWriterFencedLowerToken,
                "{kind}: {err}"
            );
        }
        assert_eq!(self.env.head(), head);
        assert_eq!(self.env.kv(), live);
    }
}

#[test]
fn a_replaced_run_cannot_write_and_each_epoch_is_there_once() {
    for own_commit in [false, true] {
        let t = Runs::new(own_commit);
        for e in 1..=3_i64 {
            let c = by(OLD, e.unsigned_abs());
            committed(&t.append(&c, &[2 * e - 2, 2 * e - 1]).unwrap());
        }
        // Epoch 3 landed, its checkpoint did not: the new run writes it again.
        let replay = t.append(&by(NEW, 3), &[4, 5]).unwrap();
        assert!(matches!(replay, SinkCommit::NoOp { .. }), "{replay:?}");
        assert_eq!(t.env.kv(), rows(0..6));

        committed(&t.append(&by(NEW, 4), &[6, 7]).unwrap());
        assert_eq!(t.env.kv(), rows(0..8));
        t.assert_old_run_is_out(5);

        committed(&t.delta(&by(NEW, 5), &[(0, 0, -1), (8, 80, 1)]).unwrap());
        assert_eq!(t.env.kv(), rows(1..9));
        t.assert_old_run_is_out(6);

        committed(&t.overwrite(&by(NEW, 6), &[20, 21]).unwrap());
        assert_eq!(t.env.kv(), rows(20..22));
        t.assert_old_run_is_out(7);
    }
}

/// The old run's newest commit is its own epoch, with its own token: the tag alone would answer
/// `NoOp`. The table's record of the scope names the higher token of the other query.
#[test]
fn a_replay_and_an_empty_group_are_refused_after_another_query_of_the_scope() {
    let t = Runs::new(false);
    committed(&t.append(&by(OLD, 1), &[0, 1]).unwrap());
    let next = MvCommit::new(other(), 1, std::collections::BTreeMap::new())
        .with_fence(SinkFence::new(other(), Some("pipe"), Some(NEW), 1).unwrap());
    committed(&t.append(&next, &[2, 3]).unwrap());

    t.assert_old_run_is_out(1);
    for r in [t.append(&by(OLD, 2), &[]), t.delta(&by(OLD, 2), &[])] {
        assert_eq!(
            r.unwrap_err().error_class(),
            ErrorClass::KrishivSinkWriterFencedLowerToken
        );
    }
    assert_eq!(t.env.kv(), rows(0..4));
}
