// SPDX-License-Identifier: Apache-2.0

//! The `postgres-cdc` connector over a fake slot holder.

use std::sync::atomic::{AtomicUsize, Ordering};

use krishiv_connector_sdk::{ContextHost, Lease, LeaseGuard};

use super::super::feed::tests::{LIMITS, START, TEXT};
use super::super::source::tests::{Place, schema};
use super::*;

const PIPELINE: &str = "01jfq4m8s0c2v9k7x3b5n6d8ea";

#[derive(Debug)]
struct Host;

struct Free;

impl LeaseGuard for Free {
    fn resize(&mut self, _: usize) -> Result<(), ConnectorError> {
        Ok(())
    }
}

impl ContextHost for Host {
    fn cancelled(&self) -> BoxFuture<'static, ()> {
        Box::pin(std::future::pending())
    }

    fn run_blocking(
        &self,
        job: Box<dyn FnOnce() + Send>,
    ) -> BoxFuture<'static, Result<(), ConnectorError>> {
        job();
        Box::pin(ready(Ok(())))
    }

    fn add_metric(&self, _: &str, _: u64) {}

    fn reserve(&self, _: usize) -> Result<Lease, ConnectorError> {
        Ok(Lease::new(Box::new(Free)))
    }
}

/// Gives the table it was made with, and counts the calls.
#[derive(Debug, Default)]
struct Held {
    table: Option<AttachedTable>,
    calls: AtomicUsize,
}

impl Slots for Held {
    fn open<'a>(
        &'a self,
        _: &'a SlotOptions,
        _: &'a TableName,
        _: StreamContext,
    ) -> BoxFuture<'a, Result<AttachedTable, ConnectorError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let table = self.table.clone();
        ready(table.ok_or_else(|| ConnectorError::unsupported("no slot"))).boxed()
    }
}

fn request(entries: &[(&str, &str)]) -> OpenRequest {
    let mut options = Options::new();
    for (key, value) in entries {
        options.insert(*key, OptionValue::Plain((*value).to_owned()));
    }
    OpenRequest::analyze(options, Vec::new(), None)
}

const FULL: [(&str, &str); 6] = [
    (options::HOST, "db.example"),
    (options::USER, "reader"),
    (options::PASSWORD, "example-only-word"),
    (options::DATABASE, "shop"),
    (options::PIPELINE_ID, PIPELINE),
    (options::TABLE, "t1"),
];

fn cx() -> StreamContext {
    StreamContext::new(Arc::new(Host))
}

#[tokio::test]
async fn a_batch_read_is_refused() {
    let connector = PostgresConnector::new(Arc::new(Held::default()));
    let request = request(&FULL);
    assert!(connector.open(&request).await.is_err());
}

#[tokio::test]
async fn bad_options_fail_before_the_slot_is_opened() {
    let held = Arc::new(Held::default());
    let connector = PostgresConnector::new(Arc::clone(&held) as Arc<dyn Slots>);
    // Each required option left out in turn, then a column mapping that is not an object.
    let mut requests: Vec<_> = (0..FULL.len())
        .map(|left| {
            let mut entries = FULL.to_vec();
            entries.remove(left);
            request(&entries)
        })
        .collect();
    let mut mapped = FULL.to_vec();
    mapped.push((options::COLUMN_MAPPING, "[]"));
    requests.push(request(&mapped));
    for request in &requests {
        assert!(connector.open_stream(request, cx()).await.is_err());
    }
    assert_eq!(held.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn a_stream_is_the_attached_tables_source() {
    let mut place = Place::new();
    let (_server, reader, _feed) = place.reader(1, START, START, LIMITS).await;
    let held = Arc::new(Held {
        table: Some(AttachedTable {
            reader,
            number: 1,
            rows: schema(&[("v", TEXT)]),
        }),
        calls: AtomicUsize::new(0),
    });
    let connector = PostgresConnector::new(Arc::clone(&held) as Arc<dyn Slots>);
    let request = request(&FULL);
    let source = connector.open_stream(&request, cx()).await.unwrap();
    assert!(source.schema().field_with_name("v").is_ok());
    assert_eq!(held.calls.load(Ordering::SeqCst), 1);
}
