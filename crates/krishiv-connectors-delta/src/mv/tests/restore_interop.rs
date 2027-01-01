// SPDX-License-Identifier: Apache-2.0
//! Step 1 of `tests/scripts/delta_mv_restore_readback.sh` (`#[ignore]`d: the default gate never
//! runs it): a run writes epochs with deletion vectors, a second run with a higher token puts the
//! table back to an earlier epoch and goes on. `$KRISHIV_DELTA_RESTORE_OUT/KRISHIV-RESTORE.json`
//! has the rows Krishiv reads at each version and the `txn` versions the table must hold. Step 2
//! (`delta_mv_restore_readback.py`) has delta-spark read the same tables and compares.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use krishiv_exec::mv_table::{
    MvCommit, MvSink as _, SinkCommit, SinkFence, commit_append, commit_delta,
};

use super::delta_apply::keyed;
use super::sink::{batch, committed, group};
use super::*;
use crate::commit::RetryLimits;
use crate::mv::MvWriter;

const OUT_VAR: &str = "KRISHIV_DELTA_RESTORE_OUT";

fn by(token: u64, epoch: u64) -> MvCommit {
    group(epoch).with_fence(SinkFence::new(own(), Some("pipe"), Some(token), 1).unwrap())
}

/// A table at version 0 in `<out>/<name>/t`, kept after the test. Fails when it is there already.
fn table(out: &Path, name: &str) -> Env {
    let tmp = tempfile::Builder::new()
        .prefix(name)
        .rand_bytes(0)
        .disable_cleanup(true)
        .tempdir_in(out)
        .unwrap();
    let dir = tmp.path().join("t");
    std::fs::create_dir_all(dir.join("_delta_log")).unwrap();
    let mut env = Env::over(tmp, &dir);
    env.commit(&[
        info("CREATE TABLE", &json!({})),
        protocol(&["deletionVectors"]),
        metadata(TABLE_ID, &base_fields(), &[], &stream_config()),
    ]);
    env
}

/// Epochs 1 to 4 by token 5, a restore to epoch `to` by token 6, then two epochs of that run.
fn restored(out: &Path, name: &str, own_commit: bool, to: u64) -> Value {
    let env = table(out, name);
    let retry = RetryLimits {
        max_attempts: 5,
        timeout: Duration::from_secs(30),
        backoff_min: Duration::from_millis(1),
        backoff_max: Duration::from_millis(2),
        own_commit,
    };
    let sink = (env.mv.clone()).with_writer(MvWriter::new(Arc::clone(&env.pool), retry));
    let mut versions = Vec::new();
    let mut note = |done: krishiv_exec::Result<SinkCommit>| {
        let version = committed(&done.unwrap());
        versions.push(json!({"version": version, "rows": env.kv()}));
        version
    };
    let append = |c: &MvCommit, keys: &[i64]| {
        let rows = vec![batch(keys)];
        (env.rt).block_on(commit_append(&sink, c, v(env.head()), TABLE_ID, rows))
    };
    let delta = |c: &MvCommit, change: &[(i64, i64, i64)]| {
        let change = keyed(change);
        (env.rt).block_on(commit_delta(&sink, c, v(env.head()), TABLE_ID, &change))
    };
    // Epochs 3 and 4 delete from the file of epoch 1, each with a deletion vector.
    let at = [
        note(append(&by(5, 1), &[0, 1, 2, 3])),
        note(append(&by(5, 2), &[4, 5])),
        note(delta(&by(5, 3), &[(0, 0, -1), (6, 60, 1)])),
        note(delta(&by(5, 4), &[(1, 10, -1), (4, 40, -1), (7, 70, 1)])),
    ];
    let back = at[usize::try_from(to - 1).unwrap()];
    let restore = note((env.rt).block_on(sink.restore(&by(6, to), TABLE_ID, &v(back))));
    note(append(&by(6, to + 1), &[10, 11]));
    note(delta(&by(6, to + 2), &[(2, 20, -1), (12, 120, 1)]));
    let mut txns: BTreeMap<String, i64> = (by(6, to).fence().unwrap().delta_txns().unwrap())
        .into_iter()
        .collect();
    txns.insert(own().delta_app_id(), i64::try_from(to + 2).unwrap());
    json!({
        "path": format!("{name}/t"),
        "restore": restore,
        "restored_to": back,
        "versions": versions,
        "txns": txns,
    })
}

#[test]
#[ignore = "step 1 of tests/scripts/delta_mv_restore_readback.sh (step 2 needs Spark)"]
fn krishiv_restores_a_stream_sinks_table() {
    let out = PathBuf::from(
        std::env::var(OUT_VAR).unwrap_or_else(|_| panic!("{OUT_VAR} names the output directory")),
    );
    // Restored to epoch 1, a table ends at epoch 3, below the 4 it had: the newest `txn` counts.
    let tables = [
        restored(&out, "kernel_plain", false, 1),
        restored(&out, "kernel_vectors", false, 3),
        restored(&out, "own_plain", true, 1),
        restored(&out, "own_vectors", true, 3),
    ];
    std::fs::write(
        out.join("KRISHIV-RESTORE.json"),
        serde_json::to_vec_pretty(&json!(tables)).unwrap(),
    )
    .unwrap();
}
