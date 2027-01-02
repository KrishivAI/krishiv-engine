// SPDX-License-Identifier: Apache-2.0
//! Tests of the relation cache.

use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::FutureExt as _;
use futures::executor::block_on;
use krishiv_plan::analyzer::{PinKey, PolicyVersion, ResolutionConf, TableIdent};
use krishiv_plan::{Canonical, TableVersion};

use super::{CacheKey, FillLimits, Registration, RelationCache, Snapshot};
use crate::StorageLevel;
use crate::session::Session;

fn session() -> Session {
    let s = Session::new().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    s.register_batches("t", schema, vec![batch]).unwrap();
    s
}

/// A key of the plan 7 over `default.src` at `version`.
fn pinned(version: i64) -> CacheKey {
    CacheKey {
        plan: 7,
        pins: std::collections::BTreeMap::from([(
            PinKey {
                table: TableIdent {
                    catalog: "spark_catalog".to_owned(),
                    namespace: vec!["default".to_owned()],
                    name: "src".to_owned(),
                },
                canonical: Canonical::Current,
                schema_id: None,
            },
            TableVersion(version).into(),
        )]),
        principal: "p".to_owned(),
        tokens: std::collections::BTreeMap::new(),
        policy: PolicyVersion(0),
        conf: ResolutionConf::default(),
    }
}

/// Fills `key` with one row, as an action's fill does.
fn fill(cache: &Arc<RelationCache>, key: &CacheKey) -> Option<String> {
    let claim = cache.claim_fill(key)?;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .unwrap();
    let stored = block_on(Arc::clone(cache).store(
        Snapshot {
            key: key.clone(),
            schema,
            batches: vec![batch],
            reads_files: false,
            tables: vec!["src".to_owned()],
            reads: Arc::from([]),
        },
        FillLimits {
            generation: cache.generation(),
            cap: usize::MAX,
            reservation: cache.reserve_fill(),
        },
    ));
    drop(claim);
    stored
}

/// What `EXPLAIN` plans over for an unfilled cache: rows only when every table its plan reads
/// has statistics (Spark's `statsOfPlanToCache` has no `rowCount` otherwise). `EXPLAIN COST`
/// prints the default guess either way, so the provider's statistics are what is asserted.
#[test]
fn an_unfilled_cache_has_statistics_only_over_tables_that_have_them() {
    let s = session();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.csv");
    std::fs::write(&path, "id\n1\n2\n3\n").unwrap();
    let run = |sql: &str| block_on(async { s.sql(sql).await.unwrap().collect().await }).unwrap();
    run(&format!(
        "CREATE TEMPORARY VIEW f USING csv OPTIONS (path '{}', header 'true', inferSchema 'true')",
        path.display()
    ));
    run("CACHE LAZY TABLE with_stats AS SELECT * FROM t");
    run("CACHE LAZY TABLE without_stats AS SELECT * FROM f");
    let rows_of = |name: &str| {
        let df = block_on(s.sql(&format!("SELECT * FROM {name}"))).unwrap();
        let a = block_on(df.analysis()).unwrap();
        let stats = krishiv_exec::planner::ProviderStatistics(
            Arc::clone(&a.env.catalog) as Arc<dyn krishiv_exec::planner::TableProviderResolver>
        );
        let sub = s
            .state
            .cache
            .substitute_shown(&a.analyzed, &stats)
            .expect("the lazy cache is substituted");
        assert_eq!(sub.tables.len(), 1);
        sub.tables[0].table.statistics().map(|st| st.rows)
    };
    assert_eq!(rows_of("with_stats"), Some(3));
    assert_eq!(rows_of("without_stats"), None);
}

/// Spark's `recacheByPlan` (design §3.1): a registration is not tied to the table versions
/// it was filled under. After a write to its table the level stays, the next action
/// refills it under the new versions, and no registration is left pending (review B2).
#[test]
fn a_registration_outlives_the_table_versions_it_was_filled_under() {
    let s = session();
    let cache = &s.state.cache;
    let reg = Registration {
        label: None,
        level: StorageLevel::MEMORY_ONLY,
        plan: Arc::clone(&s.table("t").plan),
        keep: Vec::new(),
        tables: vec!["src".to_owned()],
        filling: false,
        epoch: 0,
    };
    assert!(cache.register(&pinned(1), reg, 0));
    assert!(fill(cache, &pinned(1)).is_some());
    assert!(cache.lookup(&pinned(1)).is_some());
    // A write to `src`: its version moves to 2.
    cache.invalidate_table("src");
    assert_eq!(cache.level_of(&pinned(2)), Some(StorageLevel::MEMORY_ONLY));
    assert!(cache.lookup(&pinned(2)).is_none());
    let stats = cache.stats();
    assert_eq!((stats.entries, stats.entries_pending), (0, 1));
    assert!(
        fill(cache, &pinned(2)).is_some(),
        "the next action refills it"
    );
    assert!(cache.lookup(&pinned(2)).is_some());
    assert!(
        cache.lookup(&pinned(1)).is_none(),
        "an entry of other versions does not match"
    );
    let stats = cache.stats();
    assert_eq!((stats.entries, stats.entries_pending), (1, 0));
    // An entry of other versions (an external change) is no hit and is refilled.
    assert!(fill(cache, &pinned(3)).is_some());
    assert!(cache.lookup(&pinned(2)).is_none());
    assert!(cache.remove(&pinned(3)));
    let stats = cache.stats();
    assert_eq!((stats.entries, stats.entries_pending), (0, 0));
}

/// A registration serves every token of its user; its rows serve the one they were read with.
#[test]
fn an_entry_answers_the_token_it_was_filled_under() {
    let s = session();
    let cache = &s.state.cache;
    let of = |token: u8| CacheKey {
        tokens: [("lake".to_owned(), [token; 16])].into(),
        ..pinned(1)
    };
    let reg = Registration {
        label: None,
        level: StorageLevel::MEMORY_AND_DISK,
        plan: Arc::clone(&s.table("t").plan),
        keep: Vec::new(),
        tables: vec!["src".to_owned()],
        filling: false,
        epoch: 0,
    };
    assert!(cache.register(&of(1), reg, 0));
    assert!(fill(cache, &of(1)).is_some());
    for other in [of(2), pinned(1)] {
        assert_eq!(cache.level_of(&other), Some(StorageLevel::MEMORY_AND_DISK));
        assert!(cache.lookup(&other).is_none());
    }
    // On disk too.
    // (`fill` reserves no bytes, so the spill counts none as freed.)
    block_on(cache.spill_for(1));
    assert_eq!(cache.stats().spills, 1);
    assert!(cache.is_on_disk(&cache.lookup(&of(1)).unwrap().name));
    assert!(cache.lookup(&of(2)).is_none());
    assert!(cache.lookup(&of(1)).is_some());
    // The next action of another token refills it.
    assert!(fill(cache, &of(2)).is_some());
    assert!(cache.lookup(&of(1)).is_none());
    assert!(cache.lookup(&of(2)).is_some());
    assert_eq!(cache.stats().entries, 1);
}

/// A subtree's key has the tokens of the catalogs the subtree reads, subqueries included, and every
/// token when it reads a table of a catalog the analysis did not record.
#[test]
fn a_key_has_the_tokens_of_the_catalogs_its_plan_reads() {
    let s = session();
    let tokens = |sql: &str, of: &[&str], asked: bool| {
        let frame = block_on(s.sql(sql)).unwrap();
        let mut a = (*block_on(frame.analysis()).unwrap().analyzed).clone();
        assert!(a.context.catalog_epochs.contains_key("spark_catalog"));
        a.context.catalog_tokens = of.iter().map(|c| ((*c).to_owned(), [1; 16])).collect();
        if !asked {
            a.context.catalog_epochs.clear();
        }
        let key = super::key_of(a.plan.root(), &a);
        key.tokens.into_keys().collect::<Vec<_>>()
    };
    let none: [&str; 0] = [];
    let both = ["lake", "spark_catalog"];
    assert_eq!(tokens("SELECT * FROM t", &["lake"], true), none);
    assert_eq!(tokens("SELECT * FROM t", &both, true), ["spark_catalog"]);
    let nested = "SELECT (SELECT max(id) FROM t) AS m";
    assert_eq!(tokens(nested, &both, true), ["spark_catalog"]);
    assert_eq!(tokens("SELECT * FROM t", &both, false), both);
}

/// The relations a task chain fills go with the work it carries into another task.
#[test]
fn a_fill_is_known_to_the_tasks_it_starts() {
    use super::{carried, filling, is_filling};
    let other = || CacheKey {
        plan: 8,
        ..pinned(1)
    };
    let seen = async || (is_filling(&pinned(1)), is_filling(&other()));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        assert_eq!(seen().await, (false, false));
        filling(pinned(1), async {
            assert_eq!(seen().await, (true, false));
            filling(other(), async { assert_eq!(seen().await, (true, true)) }).await;
            let task = tokio::spawn(carried(async move {
                (is_filling(&pinned(1)), is_filling(&pinned(2)))
            }));
            assert_eq!(task.await.unwrap(), (true, false));
        })
        .await;
        assert_eq!(carried(seen()).await, (false, false));
    });
}

/// A `persist` taken off the queue before a `CLEAR CACHE` or a close registers nothing when
/// its analysis ends, and is not put back when its reader is dropped (review, Codex P2).
#[test]
fn a_persist_taken_before_a_clear_is_forgotten() {
    let queued = |c: &RelationCache| c.state.lock().unwrap().pending.len();
    let s = session();
    let cache = &s.state.cache;
    let reg = || Registration {
        label: None,
        level: StorageLevel::MEMORY_ONLY,
        plan: Arc::clone(&s.table("t").plan),
        keep: Vec::new(),
        tables: vec!["t".to_owned()],
        filling: false,
        epoch: 0,
    };
    cache.close();
    assert!(
        cache.register(&pinned(1), reg(), 0),
        "a stale request is dropped"
    );
    assert_eq!(queued(cache), 0);
    assert!(cache.level_of(&pinned(1)).is_none());
    // A taken item from before the clear is not requeued by its reader's drop.
    let df = s.table("t");
    cache.request(
        Arc::clone(&df.plan),
        Vec::new(),
        StorageLevel::MEMORY_ONLY,
        false,
        None,
    );
    let item = cache.state.lock().unwrap().pending.pop_front().unwrap();
    cache.close();
    drop(super::TakenReg {
        cache,
        item: Some(item),
        counted: false,
    });
    assert_eq!(queued(cache), 0);
    // The same for a taken item whose table was forgotten (`UNCACHE TABLE t`).
    cache.request(
        Arc::clone(&df.plan),
        Vec::new(),
        StorageLevel::MEMORY_ONLY,
        false,
        None,
    );
    cache.request(
        Arc::clone(&s.table("other").plan),
        Vec::new(),
        StorageLevel::MEMORY_ONLY,
        false,
        None,
    );
    let taken = cache.state.lock().unwrap().pending.pop_front().unwrap();
    cache.forget_local(&super::Forgotten::table("t"));
    drop(super::TakenReg {
        cache,
        item: Some(taken),
        counted: false,
    });
    assert_eq!(queued(cache), 1, "only the unrelated request is left");
}

/// A fill claim of a registration that was dropped and made again does not free the slot of
/// the new registration's fill (review L3): one fill per key.
#[test]
fn an_old_fill_claim_does_not_free_a_new_registrations_slot() {
    let s = session();
    let cache = &s.state.cache;
    let reg = || Registration {
        label: None,
        level: StorageLevel::MEMORY_ONLY,
        plan: Arc::clone(&s.table("t").plan),
        keep: Vec::new(),
        tables: vec!["src".to_owned()],
        filling: false,
        epoch: 0,
    };
    assert!(cache.register(&pinned(1), reg(), 0));
    let old = cache.claim_fill(&pinned(1)).unwrap();
    assert!(cache.remove(&pinned(1)));
    assert!(cache.register(&pinned(1), reg(), 0));
    let new = cache.claim_fill(&pinned(1)).unwrap();
    drop(old);
    assert!(
        cache.claim_fill(&pinned(1)).is_none(),
        "the new registration's fill still runs"
    );
    drop(new);
    assert!(cache.claim_fill(&pinned(1)).is_some());
}

/// A registry read dropped while it registers a queued `persist` (here: while the frame's
/// lazy checkpoint takes its rows) leaves that `persist` queued for the next read (review B3).
#[test]
fn a_dropped_registry_read_keeps_the_queued_persist() {
    let s = session();
    let cp = block_on(s.table("t").local_checkpoint(false, None)).unwrap();
    let cached = cp.cache();
    let reader = s.register_pending_caches();
    let mut reader = Box::pin(reader);
    assert!(
        (&mut reader).now_or_never().is_none(),
        "the read stops in the checkpoint's query"
    );
    drop(reader);
    assert!(block_on(cached.is_cached()).unwrap());
}
