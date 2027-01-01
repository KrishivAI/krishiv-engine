// SPDX-License-Identifier: Apache-2.0
//! Our own state store in a local checkpoint root whose directories are swapped for links (T13). Each directory below
//! the root is moved out of it, whole, and a link to it put in its place: a store that followed the link would find
//! every file it asks for. Nothing may be read, written or deleted there.

#![cfg(all(unix, feature = "native", feature = "test-store"))]
#![expect(
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::fmt::Display;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures::TryStreamExt as _;
use krishiv_common::error::KrishivError;
use krishiv_io::BeneathStore;
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::key::{encode_key, slot_end, slot_start};
use krishiv_state::native::{NativeBackend, NativeOptions};
use krishiv_state::{
    KeyGroup, KeyRef, Restore, StateBackend, StateHandle, StateNamespace, StateOperatorId,
    StateSlot, StateSlots, StateSnapshot, VerifyDepth,
};
use krishiv_stream::anchored_files::AnchoredFiles;
use krishiv_types::stream::{EpochId, QueryId};

const SLOT: StateSlot = StateSlot(0);
const EPOCHS: u64 = 4;

/// What runs after the swap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    /// The next epoch of the running query: its data, its manifest and the syncs of both.
    Write,
    /// A new process that opens the last checkpoint and reads all of it.
    Read,
    Verify,
    VerifyFull,
    /// The running query lets old checkpoints go.
    Release,
    /// A later start removes what the earlier one left.
    Sweep,
}

/// What is done to the directory before the action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Swap {
    Nothing,
    /// Moved away and not replaced.
    Gone,
    /// Moved away, with a link to it in its place.
    Link,
}

fn ok<T, E: Display>(what: &str, result: Result<T, E>) -> T {
    result.unwrap_or_else(|e| panic!("{what}: {e}"))
}

/// A process of its own on the checkpoint root.
fn process(root: &Path) -> Arc<dyn StateBackend> {
    let store = ok("anchor", BeneathStore::anchor(root));
    let names: Vec<String> = root
        .components()
        .filter_map(|c| match c {
            Component::Normal(name) => name.to_str().map(str::to_owned),
            _ => None,
        })
        .collect();
    let dir = ok("path", krishiv_io::local_object_path(&names));
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let files = Arc::new(AnchoredFiles::new(&store, dir));
    let options = NativeOptions::default();
    Arc::new(ok("backend", NativeBackend::new(files, pool, options)))
}

fn group(g: u32) -> KeyGroup {
    KeyGroup::new(g).unwrap_or_else(|| unreachable!("valid key group"))
}

async fn open(
    backend: &dyn StateBackend,
    generation: u32,
    from: Option<(u64, &StateSnapshot)>,
) -> Result<Box<dyn StateHandle>, KrishivError> {
    let ns = StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(3),
    };
    let snapshots: Vec<StateSnapshot> = from.iter().map(|(_, s)| (*s).clone()).collect();
    let restore = from.map(|(epoch, _)| Restore {
        epoch: EpochId(epoch),
        snapshots: &snapshots,
    });
    let slots = StateSlots::new([SLOT], []);
    (backend.open(&ns, generation, 0..KEY_GROUPS, &slots, restore)).await
}

/// One row of its own and one that every epoch writes again.
async fn epoch(
    backend: &dyn StateBackend,
    handle: &mut Box<dyn StateHandle>,
    epoch: u64,
) -> Result<StateSnapshot, KrishivError> {
    let value = Bytes::from(epoch.to_string());
    handle.put(
        encode_key(group(1), SLOT, &epoch.to_be_bytes()),
        value.clone(),
    );
    handle.put(encode_key(group(1), SLOT, b"same"), value);
    let snapshot = handle.commit_epoch(EpochId(epoch)).await?;
    let sealed = backend.seal(EpochId(epoch), vec![snapshot]).await?;
    Ok(sealed
        .into_iter()
        .next()
        .unwrap_or_else(|| unreachable!("one")))
}

/// Every file below `at` with its bytes and its time, and every directory with its time.
fn tree(at: &Path) -> BTreeMap<PathBuf, (Option<Vec<u8>>, SystemTime)> {
    let mut found = BTreeMap::new();
    let mut open = vec![at.to_owned()];
    while let Some(dir) = open.pop() {
        for entry in ok("list", std::fs::read_dir(&dir)) {
            let path = ok("entry", entry).path();
            let meta = ok("metadata", std::fs::symlink_metadata(&path));
            let bytes = if meta.is_dir() {
                open.push(path.clone());
                None
            } else if meta.is_file() {
                Some(ok("read", std::fs::read(&path)))
            } else {
                None
            };
            found.insert(path, (bytes, ok("time", meta.modified())));
        }
    }
    found
}

/// Runs `action` after `swap` of the `n`th directory below the checkpoint root: the directory and the error if there
/// was one, or `None` if there are fewer directories.
async fn after(swap: Swap, n: usize, action: Action) -> Option<(PathBuf, Option<String>)> {
    let tmp = ok("tempdir", tempfile::tempdir());
    let base = ok("path", tmp.path().canonicalize());
    let (root, outside) = (base.join("q"), base.join("outside"));
    ok("mkdir", std::fs::create_dir(&root));
    ok("mkdir", std::fs::create_dir(&outside));
    let mut backend = process(&root);
    let mut handle = ok("open", open(&*backend, 1, None).await);
    let mut last = None;
    for e in 1..=EPOCHS {
        last = Some(ok("epoch", epoch(&*backend, &mut handle, e).await));
    }
    let mut last = last.unwrap_or_else(|| unreachable!("an epoch"));
    if action == Action::Sweep {
        handle.close().await;
        backend = process(&root);
        handle = ok("open", open(&*backend, 2, Some((EPOCHS, &last))).await);
        last = ok("epoch", epoch(&*backend, &mut handle, EPOCHS + 1).await);
    }

    let dirs: Vec<PathBuf> = (tree(&root).into_iter())
        .filter_map(|(path, (bytes, _))| bytes.is_none().then_some(path))
        .collect();
    let dir = dirs.get(n)?;
    let moved = outside.join("moved");
    if swap != Swap::Nothing {
        ok("move", std::fs::rename(dir, &moved));
    }
    if swap == Swap::Link {
        ok("link", std::os::unix::fs::symlink(&moved, dir));
    }
    let (before, inside) = (tree(&outside), tree(&root));

    let result: Result<(), String> = match action {
        Action::Write => epoch(&*backend, &mut handle, EPOCHS + 1)
            .await
            .map(drop)
            .map_err(|e| format!("{e:?}")),
        Action::Read => read(&root, &last).await.map_err(|e| format!("{e:?}")),
        Action::Verify => (process(&root).verify(&last, VerifyDepth::Structure).await)
            .map_err(|e| format!("{e:?}")),
        Action::VerifyFull => {
            (process(&root).verify(&last, VerifyDepth::Full).await).map_err(|e| format!("{e:?}"))
        }
        Action::Release => {
            handle.release(EpochId(EPOCHS - 1)).await;
            // The deletes run in the background.
            tokio::time::sleep(Duration::from_millis(300)).await;
            Ok(())
        }
        Action::Sweep => match backend.sweep(2, std::slice::from_ref(&last)).await {
            Ok(report) => report.first_failure.map_or(Ok(()), Err),
            Err(e) => Err(format!("{e:?}")),
        },
    };
    handle.close().await;
    if swap == Swap::Nothing {
        ok(&format!("{action:?} without a swap"), result.clone());
        if matches!(action, Action::Release | Action::Sweep) {
            let left = tree(&root);
            let deleted = inside.keys().filter(|f| !left.contains_key(*f)).count();
            assert!(deleted > 0, "{action:?} has nothing to delete");
        }
    }
    let what = format!("{action:?}, {} {swap:?}", dir.display());
    assert!(before == tree(&outside), "{what}: changed outside the root");
    let name = ok("prefix", dir.strip_prefix(&root)).to_owned();
    Some((name, result.err()))
}

/// Opens the checkpoint of `snapshot` in a new process and reads every row.
async fn read(root: &Path, snapshot: &StateSnapshot) -> Result<(), KrishivError> {
    let backend = process(root);
    let handle = open(&*backend, 2, Some((EPOCHS, snapshot))).await?;
    let (from, to) = (slot_start(group(1), SLOT), slot_end(group(1), SLOT));
    let rows = handle.scan_range(KeyRef(&from), KeyRef(&to), EpochId(EPOCHS));
    let rows: Vec<(Bytes, Bytes)> = rows.try_collect().await?;
    assert_eq!(rows.len() as u64, EPOCHS + 1, "rows restored");
    handle.close().await;
    Ok(())
}

/// Swaps each directory in turn before `action`. An action that ends well must do so without the directory too: else it
/// read behind the link.
async fn follows_no_link(action: Action) {
    let (mut n, mut refused) = (0, 0);
    after(Swap::Nothing, 0, action).await;
    while let Some((dir, error)) = after(Swap::Link, n, action).await {
        let what = format!("{action:?}, {}", dir.display());
        if let Some(error) = error {
            assert!(error.contains("symbolic link"), "{what}: {error}");
            refused += 1;
        } else if action != Action::Release {
            let (_, gone) = (after(Swap::Gone, n, action).await)
                .unwrap_or_else(|| unreachable!("the same directories"));
            assert_eq!(gone, None, "{what} was followed");
        }
        n += 1;
    }
    assert!(n > 1, "{action:?}: directories below the root");
    // A release has no result.
    assert!(
        refused > 0 || action == Action::Release,
        "{action:?}: no link was refused"
    );
}

/// One test for each action. The clock is paused, because a failed read is repeated for 8 seconds.
macro_rules! actions {
    ($($test:ident: $action:ident),+ $(,)?) => {
        $(#[tokio::test(start_paused = true)]
        async fn $test() {
            follows_no_link(Action::$action).await;
        })+
    };
}

actions! {
    a_write_follows_no_link: Write,
    a_start_follows_no_link: Read,
    a_check_follows_no_link: Verify,
    a_full_check_follows_no_link: VerifyFull,
    a_release_follows_no_link: Release,
    a_sweep_follows_no_link: Sweep,
}
