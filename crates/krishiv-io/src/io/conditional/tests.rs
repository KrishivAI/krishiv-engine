// SPDX-License-Identifier: Apache-2.0
//! The exclusive-create check over an in-memory store that honours, ignores or lacks the condition.

use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;

use super::super::fault::FaultStore;
use super::super::{IoConfig, IoContext, IoScheduler, StoreId};

fn store(id: &str) -> (IoContext, Arc<FaultStore>, StoreId) {
    let fault = FaultStore::new(Arc::new(InMemory::new()));
    let sched = IoScheduler::new(IoConfig::default());
    let id = StoreId::new(id);
    sched.register_store(id.clone(), Arc::clone(&fault) as Arc<dyn ObjectStore>);
    (sched.context(), fault, id)
}

fn run(f: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(f);
}

fn dir() -> Path {
    Path::from("t/_delta_log")
}

#[test]
fn a_store_that_refuses_a_second_create_is_asked_once() {
    run(async {
        let (io, fault, id) = store("s3://t");
        io.require_exclusive_create(&id, &dir()).await.unwrap();
        assert_eq!(fault.stats().puts, 2);
        assert!(io.list(&id, &dir()).await.unwrap().is_empty());
        io.require_exclusive_create(&id, &dir()).await.unwrap();
        assert_eq!(fault.stats().puts, 2);
    });
}

#[test]
fn a_store_that_ignores_the_condition_is_refused_until_fixed() {
    run(async {
        let (io, fault, id) = store("s3://t");
        fault.ignore_create(true);
        let e = io.require_exclusive_create(&id, &dir()).await.unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivObjectStoreCreateNotExclusive
        );
        let text = e.to_string();
        assert!(text.contains("s3://t/t/_delta_log"), "{text}");
        assert!(text.contains("accepted"), "{text}");
        assert!(io.list(&id, &dir()).await.unwrap().is_empty());
        fault.ignore_create(false);
        io.require_exclusive_create(&id, &dir()).await.unwrap();
    });
}

#[test]
fn lost_answers_and_failed_deletes_do_not_refuse_a_good_store() {
    run(async {
        let (io, fault, id) = store("s3://t");
        fault.fail_next_puts(1);
        fault.fail_next_deletes(1000);
        io.require_exclusive_create(&id, &dir()).await.unwrap();
    });
}

#[test]
fn local_and_memory_stores_are_not_asked() {
    run(async {
        for id in ["file", "memory://t"] {
            let (io, fault, id) = store(id);
            fault.ignore_create(true);
            io.require_exclusive_create(&id, &dir()).await.unwrap();
            assert_eq!(fault.stats().puts, 0);
        }
    });
}
