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
