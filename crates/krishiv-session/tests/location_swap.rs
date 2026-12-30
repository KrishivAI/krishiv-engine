// SPDX-License-Identifier: Apache-2.0
//! A link swapped into a table's location while the policy answers is refused with the privilege the
//! statement asked (`CREATE` for `CREATE TABLE`), not the write's `MODIFY`.
#![cfg(all(test, unix))]

use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::{AccessDecision, AccessPolicy, Principal, Privilege, Securable, Session};

/// Allows everything; at the `nth` ask (the 3rd: the statement's own checks come first) about a path holding `trigger` it runs `swap`.
struct SwapOnPath {
    trigger: &'static str,
    nth: usize,
    asked: std::sync::atomic::AtomicUsize,
    swap: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl AccessPolicy for SwapOnPath {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(0)
    }
    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        _: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        if matches!(securable, Securable::Path(_))
            && securable.to_string().contains(self.trigger)
            && self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 == self.nth
            && let Some(swap) = self.swap.lock().ok().and_then(|mut g| g.take())
        {
            swap();
        }
        Box::pin(std::future::ready(Ok(AccessDecision::Allow)))
    }
}

#[test]
fn a_location_swapped_during_create_table_names_create_not_modify() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let (loc, elsewhere) = (root.join("tbl-loc"), root.join("elsewhere"));
    std::fs::create_dir(&loc).unwrap();
    std::fs::create_dir(&elsewhere).unwrap();
    let swap = {
        let (loc, elsewhere) = (loc.clone(), elsewhere);
        Box::new(move || {
            std::fs::rename(&loc, loc.with_extension("moved")).unwrap();
            std::os::unix::fs::symlink(&elsewhere, &loc).unwrap();
        }) as Box<dyn FnOnce() + Send>
    };
    let policy = Arc::new(SwapOnPath {
        trigger: "tbl-loc",
        nth: 3,
        asked: std::sync::atomic::AtomicUsize::new(0),
        swap: Mutex::new(Some(swap)),
    });
    let s = Session::builder()
        .access_policy(Arc::<SwapOnPath>::clone(&policy))
        .config("spark.sql.warehouse.dir", root.join("wh").to_str().unwrap())
        .build()
        .unwrap();
    let sql = format!(
        "CREATE TABLE t (a INT) USING parquet LOCATION '{}'",
        loc.display()
    );
    let result = block_on(async { s.sql(&sql).await?.collect().await });
    assert!(
        policy.swap.lock().unwrap().is_none(),
        "the swap did not run"
    );
    let err = result.expect_err("the statement was refused");
    let text = err.to_string();
    assert_eq!(
        err.error_class().name(),
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
        "{text}"
    );
    assert!(text.contains("CREATE"), "{text}");
    assert!(!text.contains("MODIFY"), "{text}");
}

/// A session whose only allowed root is `root`; its policy allows every path and runs `swap` at the
/// first ask about a path holding `trigger`. The policy is returned so a test can check that the
/// swap ran.
#[expect(clippy::unwrap_used, reason = "test code")]
fn confined(
    root: &std::path::Path,
    trigger: &'static str,
    swap: Box<dyn FnOnce() + Send>,
) -> (Session, Arc<SwapOnPath>) {
    let policy = Arc::new(SwapOnPath {
        trigger,
        nth: 1,
        asked: std::sync::atomic::AtomicUsize::new(0),
        swap: Mutex::new(Some(swap)),
    });
    let session = Session::builder()
        .access_policy(Arc::<SwapOnPath>::clone(&policy))
        .config("krishiv.io.local.allowedRoots", root.to_str().unwrap())
        .config("spark.sql.warehouse.dir", root.join("wh").to_str().unwrap())
        .build()
        .unwrap();
    (session, policy)
}

fn descriptor_call(path: &std::path::Path) -> String {
    format!(
        "SELECT from_protobuf(X'0801', 'krishiv.golden.Scalars', '{}')",
        path.display()
    )
}

const GOLDEN_DESC: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/spark-golden/functions/from_to_protobuf/fixtures/krishiv_golden.desc"
);

#[test]
fn a_descriptor_path_that_leads_outside_the_roots_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    let (root, out) = (base.join("root"), base.join("out"));
    std::fs::create_dir(&root).unwrap();
    std::fs::create_dir(&out).unwrap();
    let (file, outside) = (root.join("g.desc"), out.join("g.desc"));
    std::fs::copy(GOLDEN_DESC, &file).unwrap();
    std::fs::copy(GOLDEN_DESC, &outside).unwrap();
    let swap = {
        let file = file.clone();
        Box::new(move || {
            std::fs::remove_file(&file).unwrap();
            std::os::unix::fs::symlink(&outside, &file).unwrap();
        })
    };
    let (s, policy) = confined(&root, "g.desc", swap);
    let result = block_on(async { s.sql(&descriptor_call(&file)).await?.collect().await });
    assert!(
        policy.swap.lock().unwrap().is_none(),
        "the swap did not run"
    );
    let e = result.unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
        "{e}"
    );
}

#[test]
fn a_descriptor_file_inside_the_roots_is_read_with_sparks_errors() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    std::fs::copy(GOLDEN_DESC, root.join("g.desc")).unwrap();
    std::os::unix::fs::symlink(root.join("g.desc"), root.join("link.desc")).unwrap();
    std::fs::write(root.join("junk.desc"), b"not a descriptor").unwrap();
    std::fs::create_dir(root.join("dir.desc")).unwrap();
    let (s, _) = confined(&root, "never asked", Box::new(|| {}));
    let run = |name: &str| {
        let sql = descriptor_call(&root.join(name));
        block_on(async { s.sql(&sql).await?.collect().await })
    };
    for name in ["g.desc", "link.desc"] {
        let rows = run(name).unwrap();
        assert_eq!(
            rows.iter()
                .map(arrow_array::RecordBatch::num_rows)
                .sum::<usize>(),
            1
        );
        assert_eq!(rows[0].column(0).null_count(), 0, "{name}");
    }
    for (name, class) in [
        ("missing.desc", "PROTOBUF_DESCRIPTOR_FILE_NOT_FOUND"),
        ("junk.desc", "CANNOT_PARSE_PROTOBUF_DESCRIPTOR"),
        ("dir.desc", "CANNOT_PARSE_PROTOBUF_DESCRIPTOR"),
    ] {
        assert_eq!(run(name).unwrap_err().error_class().name(), class, "{name}");
    }
}

#[test]
fn a_write_goes_only_into_the_allowed_roots() {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    let (root, out) = (base.join("root"), base.join("out"));
    std::fs::create_dir_all(root.join("linked")).unwrap();
    std::fs::create_dir(&out).unwrap();
    let swap = {
        let (dir, out) = (root.join("linked"), out.clone());
        Box::new(move || {
            std::fs::remove_dir(&dir).unwrap();
            std::os::unix::fs::symlink(&out, &dir).unwrap();
        })
    };
    let (s, policy) = confined(&root, "linked", swap);
    let write = |name: &str| {
        let sql = format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet SELECT 1 AS a",
            root.join(name).display()
        );
        block_on(async { s.sql(&sql).await?.collect().await })
    };
    write("plain").unwrap();
    assert!(root.join("plain/_SUCCESS").exists());
    let result = write("linked");
    assert!(
        policy.swap.lock().unwrap().is_none(),
        "the swap did not run"
    );
    let e = result.unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
        "{e}"
    );
    assert_eq!(
        std::fs::read_dir(&out).unwrap().count(),
        0,
        "nothing was written outside"
    );
}
