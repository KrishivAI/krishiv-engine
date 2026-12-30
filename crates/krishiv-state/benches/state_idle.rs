// SPDX-License-Identifier: Apache-2.0
//! What idle SlateDB instances cost: resident memory, live tokio tasks and CPU time with 0, 200, 600 and 1,024 open
//! instances (the sizing of `krishiv.state.maxInstancesPerWorker`, ADR 0019 update 2026-12-22). Each instance has
//! one committed epoch and is then left alone. Linux only (`/proc/self`); elsewhere it prints nothing.
//!
//! `cargo bench -p krishiv-state --bench state_idle -- DIR`: the state files go under `DIR`, a new directory.

#![expect(clippy::panic, reason = "a bench whose setup fails stops loudly")]
#![expect(clippy::print_stdout, reason = "the bench's result is its output")]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use krishiv_state::key::encode_key;
use krishiv_state::{
    KeyGroup, SlateDbBackend, SlateDbOptions, StateBackend, StateNamespace, StateOperatorId,
    StateSlot, StateSlots,
};
use krishiv_types::stream::{EpochId, QueryId};

const STEPS: [u32; 4] = [0, 200, 600, 1024];
const IDLE: Duration = Duration::from_secs(10);

/// Resident memory of this process in KiB.
fn rss_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find_map(|l| l.strip_prefix("VmRSS:"))?;
    line.split_whitespace().next()?.parse().ok()
}

/// CPU time of this process so far, in nanoseconds, summed over its threads.
fn cpu_ns() -> Option<u64> {
    let mut total = 0;
    for task in std::fs::read_dir("/proc/self/task").ok()? {
        let stat = std::fs::read_to_string(task.ok()?.path().join("schedstat")).ok()?;
        total += stat.split_whitespace().next()?.parse::<u64>().ok()?;
    }
    Some(total)
}

#[tokio::main]
async fn main() {
    // `cargo bench` adds `--bench` to the arguments.
    let Some(dir) = std::env::args().skip(1).find(|a| !a.starts_with("--")) else {
        println!("usage: cargo bench -p krishiv-state --bench state_idle -- DIR");
        return;
    };
    let dir = PathBuf::from(dir);
    std::fs::create_dir(&dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display()));
    let backend =
        SlateDbBackend::local(&dir, &SlateDbOptions::default()).unwrap_or_else(|e| panic!("{e}"));
    let group = KeyGroup::new(0).unwrap_or_else(|| unreachable!("valid key group"));
    let mut open = Vec::new();
    let mut opened = 0;
    let slot = StateSlot(0);
    println!("instances  rss_mib  tasks  idle_cpu_percent_of_one_core");
    for step in STEPS {
        for operator in opened..step {
            let ns = StateNamespace {
                query: QueryId(1),
                operator: StateOperatorId(operator),
            };
            let mut handle = backend
                .open(&ns, 1, 0..1, &StateSlots::new([slot], []), None)
                .await
                .unwrap_or_else(|e| panic!("open: {e}"));
            handle.put(encode_key(group, slot, b"k"), Bytes::from_static(b"v"));
            handle
                .commit_epoch(EpochId(1))
                .await
                .unwrap_or_else(|e| panic!("commit: {e}"));
            open.push(handle);
        }
        opened = step;
        let before = cpu_ns();
        tokio::time::sleep(IDLE).await;
        let (Some(before), Some(after), Some(rss)) = (before, cpu_ns(), rss_kib()) else {
            println!("needs /proc/self");
            return;
        };
        let tasks = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();
        // Tenths of a percent, in integers.
        let permille = u128::from(after.saturating_sub(before)) * 1000 / IDLE.as_nanos();
        println!(
            "{step:>9}  {:>7}  {tasks:>5}  {}.{}",
            rss / 1024,
            permille / 10,
            permille % 10
        );
    }
}
