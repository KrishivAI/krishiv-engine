// SPDX-License-Identifier: Apache-2.0
//! Columns that are added, renamed, dropped or get a wider type on a real server, one table each. Only that table
//! stops, and the user's mapping lets it go on. The model without a server is `source_tests.rs`.

use std::collections::BTreeMap;

use arrow_array::RecordBatch;
use arrow_array::types::Int64Type;
use krishiv_common::error::ErrorClass;
use krishiv_connector_sdk::{ConnectorError, Options, ReadLimit, SplitEvent, StreamSource};
use krishiv_connectors_cdc::postgres::pgoutput::{Column, Relation, ReplicaIdentity};
use krishiv_connectors_cdc::postgres::rows::TableSchema;
use krishiv_connectors_cdc::postgres::segment::Spool;
use krishiv_connectors_cdc::postgres::source::{PostgresReader, PostgresSource};
use krishiv_exec::connector::krishiv_error;
use krishiv_stream::connector::storage::ObjectSpool;
use object_store::ObjectStore;
use tokio::time::{Instant, sleep};

use super::faults::{LIMITS, ids, offset, position, reservation, split};
use super::*;

const TABLES: [&str; 5] = ["added", "renamed", "dropped", "wider", "steady"];
/// How long the server may take for anything.
const PATIENCE: Duration = Duration::from_secs(60);

/// Every table is `(id int primary key, v int)` at the start.
fn schema(id: u32, name: &str) -> TableSchema {
    let column = |name: &str, key| Column {
        name: name.to_owned(),
        key,
        type_id: 23,
        type_modifier: -1,
    };
    TableSchema::new(&Relation {
        id,
        schema: "public".to_owned(),
        name: name.to_owned(),
        replica_identity: ReplicaIdentity::Default,
        columns: vec![column("id", true), column("v", false)],
    })
    .unwrap()
}

async fn latest(source: &PostgresSource, from: Lsn) -> Result<Lsn, ConnectorError> {
    let start = BTreeMap::from([(split(), offset(from))]);
    let end = source.latest_offset(&start, &ReadLimit::All).await?;
    Ok(position(&end[&split()]))
}

/// Waits until the reader has something for the source after `from`.
async fn next(source: &PostgresSource, from: Lsn) -> Lsn {
    let since = Instant::now();
    loop {
        let end = latest(source, from).await.unwrap();
        if end > from {
            return end;
        }
        assert!(since.elapsed() < PATIENCE, "nothing after {from}");
        sleep(Duration::from_millis(20)).await;
    }
}

/// Waits until the source is stopped at `from`, and gives the reason.
async fn stopped(source: &PostgresSource, from: Lsn) -> String {
    let since = Instant::now();
    loop {
        match latest(source, from).await {
            Ok(end) => assert_eq!(end, from, "it reads past the change"),
            Err(e) => {
                let e = krishiv_error("postgres-cdc", &Options::new(), &e);
                let class = ErrorClass::KrishivPostgresCdcSchemaChanged;
                assert_eq!(e.error_class(), class, "{e}");
                return e.to_string();
            }
        }
        assert!(since.elapsed() < PATIENCE, "not stopped at {from}");
        sleep(Duration::from_millis(20)).await;
    }
}

async fn batches(source: &PostgresSource, from: Lsn, to: Lsn) -> Vec<RecordBatch> {
    let units = source.read_units(split(), offset(from), Some(offset(to)));
    let mut batches = Vec::new();
    for unit in units.await.unwrap() {
        let mut reader = source.reader(unit).await.unwrap();
        loop {
            match reader.next().await.unwrap() {
                SplitEvent::Data(batch) => batches.push(batch.data().clone()),
                SplitEvent::End => break,
                _ => {}
            }
        }
    }
    batches
}

/// The values of an `int` column.
fn ints(batches: &[RecordBatch], column: &str) -> Vec<Option<i32>> {
    let columns = batches.iter().map(|b| b.column_by_name(column).unwrap());
    let values = columns.flat_map(|c| c.as_primitive::<Int32Type>().iter());
    values.collect()
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_changed_column_stops_only_its_table_and_a_mapping_lets_it_go_on() {
    let server = Server::start().await;
    for name in TABLES {
        server.sql(&format!("create table {name} (id int primary key, v int)"));
    }
    server.sql(&format!(
        "create publication p for table {} with (publish_via_partition_root)",
        TABLES.join(", ")
    ));
    let mut control = server.sign_in(&server.password).await.unwrap();
    let made = "SELECT lsn FROM pg_create_logical_replication_slot('s', 'pgoutput')";
    let from: Lsn = text(&control.query(made).await.unwrap()[0], 0)
        .parse()
        .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = SlotKey {
        name: "s".to_owned(),
        id: "one".to_owned(),
    };
    let root = CheckpointRoot::new(Arc::clone(&store), Path::from("slot"));
    let root = Arc::new(CheckpointState::new(root));
    let identity = identify(&mut control).await.unwrap();
    let mut slot = Slot::create(root, key, identity.server, from)
        .await
        .unwrap();
    let mut tables = BTreeMap::new();
    let mut oids = Vec::new();
    for name in TABLES {
        // The tables are empty where the slot starts, so there is nothing to copy.
        slot.join(name).await.unwrap();
        slot.copy_from(name, from).await.unwrap();
        slot.attach(name).await.unwrap();
        let sql = format!("SELECT 'public.{name}'::regclass::oid");
        let oid: u32 = text(&control.query(&sql).await.unwrap()[0], 0)
            .parse()
            .unwrap();
        tables.insert(oid, name.to_owned());
        oids.push(oid);
    }
    let (reader, driver) = PostgresReader::new(
        slot,
        stream(&server, "s", from).await,
        identity.flushed,
        tables,
        LIMITS,
        Spool::new(Arc::new(ObjectSpool::new(
            Arc::clone(&store),
            Path::from("spool"),
        ))),
        reservation(),
    );
    let driver = tokio::spawn(driver);
    let open = async |table: usize| {
        let rows = Arc::clone(schema(oids[table], TABLES[table]).rows());
        reader.source(oids[table], rows).await.unwrap()
    };
    let mapped = async |table: usize, to: Option<&str>| {
        let columns = BTreeMap::from([("v".to_owned(), to.map(str::to_owned))]);
        open(table).await.with_columns(columns).unwrap()
    };
    let [added, renamed, dropped, wider, steady] = [
        open(0).await,
        open(1).await,
        open(2).await,
        open(3).await,
        open(4).await,
    ];

    for name in TABLES {
        server.sql(&format!("insert into {name} values (1, 10)"));
    }
    server.sql("alter table added add w bigint; insert into added values (2, 20, 200)");
    server.sql("alter table renamed rename v to w; insert into renamed values (2, 20)");
    server.sql("alter table dropped drop v; insert into dropped values (2)");
    server.sql("alter table wider alter v type bigint; insert into wider values (2, 20)");
    server.sql("insert into steady values (2, 20)");

    // The table that nothing happened to goes on, past all the changes.
    let mut end = from;
    let mut read = Vec::new();
    while read.len() < 2 {
        let to = next(&steady, end).await;
        read.extend(ids(&steady, end, to).await);
        end = to;
    }
    assert_eq!(read, [1, 2]);

    // The others are read up to their change, and stop there.
    let mut stops = Vec::new();
    for (source, reason) in [
        (&added, "w Int64"),
        (&renamed, "v dropped or renamed (new columns: w Int32)"),
        (&dropped, "v dropped or renamed (new columns: none)"),
        (&wider, "v"),
    ] {
        let stop = next(source, from).await;
        assert_eq!(ids(source, from, stop).await, [1], "{reason}");
        let error = stopped(source, stop).await;
        assert!(error.contains(reason), "{error}");
        stops.push(stop);
    }

    // A new column is in the next start's schema, and can be NULL.
    let rows = added.next_schema(&offset(stops[0])).unwrap();
    assert!(rows.field_with_name("w").unwrap().is_nullable());
    let source = reader.source(oids[0], rows).await.unwrap();
    let new = batches(&source, stops[0], next(&source, stops[0]).await).await;
    let w = new.iter().map(|b| b.column_by_name("w").unwrap());
    let w: Vec<_> = w
        .flat_map(|w| w.as_primitive::<Int64Type>().iter())
        .collect();
    assert_eq!((ints(&new, "v"), w), (vec![Some(20)], vec![Some(200)]));

    // The user says what became of `v`. Its name in the query stays.
    let source = mapped(1, Some("w")).await;
    let new = batches(&source, stops[1], next(&source, stops[1]).await).await;
    assert_eq!(ints(&new, "v"), [Some(20)]);
    let source = mapped(2, None).await;
    let new = batches(&source, stops[2], next(&source, stops[2]).await).await;
    assert_eq!(
        (ints(&new, "id"), ints(&new, "v")),
        (vec![Some(2)], vec![None])
    );

    // No mapping helps with another type: only a new copy does.
    stopped(&open(3).await, stops[3]).await;
    driver.abort();
}
