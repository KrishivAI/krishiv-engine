// SPDX-License-Identifier: Apache-2.0
//! The client against a real Postgres in Docker: sign-in, a snapshot-exporting slot, the stream, and where a
//! second connection resumes. `KRISHIV_TEST_POSTGRES_MAJOR` picks the server version (default 16).
#![cfg(feature = "postgres-cdc")]
#![expect(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    clippy::panic,
    reason = "a test fails by panicking"
)]

use std::hash::{BuildHasher, Hasher, RandomState};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use krishiv_connectors_cdc::postgres::Lsn;
use krishiv_connectors_cdc::postgres::client::{
    Client, ClientError, ReplicationStream, Row, SignIn,
};
use krishiv_connectors_cdc::postgres::copy::{CopyError, TableCopy, export, publish, release};
use krishiv_connectors_cdc::postgres::create::{
    CreateError, Permission, PublicationChoice, TableName, prepare,
};
use krishiv_connectors_cdc::postgres::frame::ServerFrame;
use krishiv_connectors_cdc::postgres::leave::{
    LeaveEvent, Leaving, Membership, SourceTable, leave,
};
use krishiv_connectors_cdc::postgres::pgoutput::{Message, Value};
use krishiv_connectors_cdc::postgres::server::{
    ServerError, SlotWarning, WalStatus, identify, publication, slot_reader, slot_status,
};
use krishiv_connectors_cdc::postgres::slot::{ServerId, Slot, SlotKey, TableState};
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::connector::storage::CheckpointState;
use object_store::memory::InMemory;
use object_store::path::Path;
use tokio::net::TcpStream;

// With a path: `tests/faults.rs` would be a test target of its own.
#[path = "live/columns.rs"]
mod columns;
#[path = "live/faults.rs"]
mod faults;
#[path = "live/partitions.rs"]
mod partitions;
#[path = "live/refused.rs"]
mod refused;

/// A server that is stopped, and with `--rm` removed, when the test ends.
struct Server {
    name: String,
    address: String,
    password: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = docker(&["stop", "-t", "2", &self.name]);
    }
}

/// A new value on each call, so that no password stands in the source.
fn random() -> String {
    format!("{:016x}", RandomState::new().build_hasher().finish())
}

fn docker(args: &[&str]) -> Result<String, String> {
    let out = Command::new("docker").args(args).output().unwrap();
    if !out.status.success() {
        return Err(String::from_utf8_lossy(&out.stderr).into_owned());
    }
    Ok(String::from_utf8(out.stdout).unwrap().trim().to_owned())
}

impl Server {
    async fn start() -> Self {
        Self::start_with(&[], &[]).await
    }

    /// With more arguments for `docker run`, and for the server.
    async fn start_with(container: &[&str], settings: &[&str]) -> Self {
        let major = std::env::var("KRISHIV_TEST_POSTGRES_MAJOR").unwrap_or_else(|_| "16".into());
        let name = format!("krishiv-cdc-live-{}", std::process::id());
        let image = format!("postgres:{major}");
        // With a space, which SCRAM must keep.
        let password = [random(), random()].join(" ");
        let password_variable = format!("POSTGRES_PASSWORD={password}");
        let mut run = vec![
            "run",
            "--rm",
            "-d",
            "--name",
            &name,
            "-p",
            "127.0.0.1::5432",
            "-e",
            &password_variable,
        ];
        run.extend(container);
        run.extend([image.as_str(), "-c", "wal_level=logical"]);
        run.extend(settings);
        docker(&run).unwrap();
        let mut server = Self {
            name,
            address: String::new(),
            password,
        };
        server.address = docker(&["port", &server.name, "5432/tcp"]).unwrap();
        // Over TCP: the image's init server listens on the socket only.
        for _ in 0..240 {
            let ready = ["exec", &server.name, "pg_isready", "-h", "127.0.0.1"];
            if docker(&ready).is_ok() {
                return server;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        panic!("Postgres did not start");
    }

    async fn sign_in(&self, password: &str) -> Result<Client<TcpStream>, ClientError> {
        self.sign_in_at(&self.address, password).await
    }

    async fn sign_in_at(
        &self,
        address: &str,
        password: &str,
    ) -> Result<Client<TcpStream>, ClientError> {
        let stream = TcpStream::connect(address).await.unwrap();
        let who = SignIn {
            user: "postgres",
            password: password.as_bytes(),
            database: "postgres",
            application_name: "krishiv-live",
        };
        Client::sign_in(stream, who).await
    }

    fn sql(&self, sql: &str) {
        docker(&[
            "exec",
            &self.name,
            "psql",
            "-U",
            "postgres",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            sql,
        ])
        .unwrap();
    }
}

fn text(row: &Row, column: usize) -> &str {
    std::str::from_utf8(row[column].as_ref().unwrap()).unwrap()
}

/// Reads to the next commit: the first column of its inserts, and the commit's end.
async fn transaction(stream: &mut ReplicationStream<TcpStream>) -> (Vec<String>, Lsn) {
    let mut ids = Vec::new();
    let read = async {
        loop {
            match stream.next().await.unwrap().unwrap() {
                ServerFrame::Keepalive { .. } => {}
                ServerFrame::Data { payload, .. } => match Message::decode(payload).unwrap() {
                    Message::Insert { new, .. } => match &new[0] {
                        Value::Text(t) => ids.push(String::from_utf8(t.to_vec()).unwrap()),
                        other => panic!("{other:?}"),
                    },
                    Message::Commit { end, .. } => return (ids, end),
                    _ => {}
                },
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), read)
        .await
        .unwrap_or_else(|_| panic!("reading a transaction timed out"))
}

#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn streams_and_resumes_from_a_real_server() {
    let server = Server::start().await;
    assert!(matches!(
        server.sign_in(&random()).await,
        Err(ClientError::Server { code, .. }) if code == "28P01"
    ));

    let mut client = server.sign_in(&server.password).await.unwrap();
    server.sql("create table t (id int primary key); create publication \"it's p\" for table t");
    // The settings hold although the database's defaults say otherwise.
    server.sql("alter database postgres set datestyle = 'German'");
    let mut later = server.sign_in(&server.password).await.unwrap();
    let shown = later.query("SHOW datestyle").await.unwrap();
    assert_eq!(text(&shown[0], 0), "ISO, YMD");
    drop(later);

    assert!(matches!(
        client.query("SELECT nothing").await,
        Err(ClientError::Server { code, .. }) if code == "42703"
    ));
    let slot = client
        .query("CREATE_REPLICATION_SLOT s LOGICAL pgoutput (SNAPSHOT 'export')")
        .await
        .unwrap();
    assert_eq!(text(&slot[0], 0), "s");
    let consistent: Lsn = text(&slot[0], 1).parse().unwrap();
    assert!(!text(&slot[0], 2).is_empty(), "no snapshot was exported");

    server.sql("insert into t values (1), (2)");
    server.sql("insert into t values (3)");
    let mut stream = client
        .start_replication("s", consistent, &["it's p"])
        .await
        .unwrap();
    let (ids, first_end) = transaction(&mut stream).await;
    assert_eq!(ids, ["1", "2"]);
    let (ids, second_end) = transaction(&mut stream).await;
    assert_eq!(ids, ["3"]);

    // Both were received, only the first is durable: a new connection gets the second again.
    stream.confirm(second_end, first_end).await.unwrap();
    let mut reader = server.sign_in(&server.password).await.unwrap();
    let confirmed = "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = 's'";
    for attempt in 0.. {
        let rows = reader.query(confirmed).await.unwrap();
        if text(&rows[0], 0).parse::<Lsn>().unwrap() == first_end {
            break;
        }
        assert!(attempt < 100, "the slot did not move to {first_end}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drop(stream);
    let resume = async {
        loop {
            let client = server.sign_in(&server.password).await.unwrap();
            match client.start_replication("s", Lsn(0), &["it's p"]).await {
                Ok(stream) => break stream,
                // The server has not noticed yet that the first reader is gone.
                Err(ClientError::Server { code, .. }) if code == "55006" => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("{e}"),
            }
        }
    };
    let mut stream = tokio::time::timeout(Duration::from_secs(60), resume)
        .await
        .expect("resuming replication timed out");
    let (ids, end) = transaction(&mut stream).await;
    assert_eq!((ids, end), (vec!["3".to_owned()], second_end));
}

#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn start_checks_read_a_real_server() {
    let server = Server::start().await;
    let mut client = server.sign_in(&server.password).await.unwrap();
    server.sql(
        "create table keyed (id int primary key); \
         create table bare (id int); \
         create table late (id int primary key deferrable); \
         create table whole (id int); alter table whole replica identity full; \
         create table parts (id int primary key) partition by range (id); \
         create table parts_1 partition of parts for values from (0) to (10); \
         create table torn (id int) partition by range (id); \
         create table torn_1 partition of torn for values from (0) to (10); \
         create table half (id int) partition by range (id); \
         create table half_1 partition of half for values from (0) to (10); \
         alter table half_1 replica identity full; \
         create publication \"it's \\p\" for all tables with (publish_via_partition_root = true); \
         create publication partial for table keyed with (publish = 'insert')",
    );
    let all = publication(&mut client, "it's \\p").await.unwrap();
    let names: Vec<_> = all.tables.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(
        names,
        ["bare", "half", "keyed", "late", "parts", "torn", "whole"]
    );
    for name in ["keyed", "parts", "whole"] {
        all.table("public", name).unwrap();
    }
    for name in ["bare", "half", "late", "torn"] {
        let refused = all.table("public", name);
        assert!(matches!(refused, Err(ServerError::NoIdentity(_))), "{name}");
    }
    let partial = publication(&mut client, "partial").await.unwrap();
    assert!(matches!(
        partial.table("public", "keyed"),
        Err(ServerError::LeavesOut { .. })
    ));
    assert!(matches!(
        publication(&mut client, "none").await,
        Err(ServerError::NoPublication(_))
    ));

    assert!(matches!(
        slot_status(&mut client, "s").await,
        Err(ServerError::NoSlot(_))
    ));
    client
        .query("CREATE_REPLICATION_SLOT s LOGICAL pgoutput (SNAPSHOT 'nothing')")
        .await
        .unwrap();
    let before = identify(&mut client).await.unwrap();
    assert_eq!(before.timeout, Some(Duration::from_secs(60)));
    assert_eq!(before.server.timeline, 1);
    let status = slot_status(&mut client, "s").await.unwrap();
    status.check().unwrap();
    assert_eq!(status.wal_status, WalStatus::Reserved);

    server.sql("insert into keyed select generate_series(1, 1000)");
    let after = identify(&mut client).await.unwrap();
    assert_eq!(after.server, before.server);
    assert!(after.flushed > before.flushed);
    assert!(status.kept_bytes(after.flushed) > status.kept_bytes(before.flushed));

    let confirmed = status.confirmed;
    let stream = client
        .start_replication("s", confirmed, &["it's \\p"])
        .await
        .unwrap();
    let mut other = server.sign_in(&server.password).await.unwrap();
    let busy = slot_status(&mut other, "s").await.unwrap();
    assert!(matches!(busy.check(), Err(ServerError::InUse { .. })));
    drop(stream);
}

/// Starts the stream, and waits while the server still counts an earlier reader.
async fn stream(server: &Server, slot: &str, from: Lsn) -> ReplicationStream<TcpStream> {
    for _ in 0..100 {
        let client = server.sign_in(&server.password).await.unwrap();
        match client.start_replication(slot, from, &["p"]).await {
            Ok(stream) => return stream,
            Err(ClientError::Server { code, .. }) if code == "55006" => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("{e}"),
        }
    }
    panic!("the slot stayed in use");
}

/// The first column of all rows that are left.
async fn copied(copy: &mut TableCopy<TcpStream>) -> Vec<i32> {
    let mut ids = Vec::new();
    while let Some(batch) = copy.next(4096).await.unwrap() {
        ids.extend(batch.column(0).as_primitive::<Int32Type>().values());
    }
    ids
}

/// Copies table `b`, and is killed after step `last` of the six; the target's rows and their position when it ends.
async fn copy_b(
    server: &Server,
    slot: &mut Slot,
    name: &str,
    last: u32,
) -> Option<(Vec<i32>, Lsn)> {
    slot.join("b").await.unwrap();
    if last == 1 {
        return None;
    }
    let mut client = server.sign_in(&server.password).await.unwrap();
    let table = publish(&mut client, "p", "public", "b").await.unwrap();
    if last == 2 {
        return None;
    }
    let exported = export(&mut client, name).await.unwrap();
    if last == 3 {
        return None;
    }
    slot.copy_from("b", exported.point).await.unwrap();
    if last == 4 {
        return None;
    }
    let other = server.sign_in(&server.password).await.unwrap();
    let mut copy = TableCopy::begin(other, &exported, "p", &table)
        .await
        .unwrap();
    release(&mut client, &exported).await.unwrap();
    if last == 5 {
        copy.next(1).await.unwrap();
        return None;
    }
    let ids = copied(&mut copy).await;
    if last == 6 {
        return None;
    }
    slot.attach("b").await.unwrap();
    Some((ids, exported.point))
}

/// The ids of `b` that the stream has after `point`, up to the row 0.
async fn streamed(server: &Server, oid: u32, from: Lsn, point: Lsn) -> Vec<i32> {
    let mut stream = stream(server, "s", from).await;
    let (mut ids, mut open) = (Vec::new(), Vec::<i32>::new());
    loop {
        let next = tokio::time::timeout(Duration::from_secs(60), stream.next());
        let ServerFrame::Data { payload, .. } = next.await.unwrap().unwrap().unwrap() else {
            continue;
        };
        match Message::decode(payload).unwrap() {
            Message::Insert { relation, new } if relation == oid => match &new[0] {
                Value::Text(id) => open.push(std::str::from_utf8(id).unwrap().parse().unwrap()),
                other => panic!("{other:?}"),
            },
            Message::Commit { end, .. } => {
                let new = std::mem::take(&mut open);
                if end > point {
                    ids.extend(new);
                }
                if ids.last() == Some(&0) {
                    ids.pop();
                    return ids;
                }
            }
            _ => {}
        }
    }
}

#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn a_copy_and_the_stream_have_every_row_once() {
    let server = Server::start().await;
    server.sql(
        "create table a (id int primary key); create table b (id int primary key, v text); create table stop (x int); \
         insert into b select -i, repeat('x', 100) from generate_series(1, 2000) i; create publication p for table a \
         with (publish_via_partition_root)",
    );
    let mut client = server.sign_in(&server.password).await.unwrap();
    let made = "SELECT lsn FROM pg_create_logical_replication_slot('s', 'pgoutput')";
    let from: Lsn = text(&client.query(made).await.unwrap()[0], 0)
        .parse()
        .unwrap();
    let mut writer = server.sign_in(&server.password).await.unwrap();
    let writes = tokio::spawn(async move {
        let sql = "DO $$ DECLARE i int := 0; BEGIN WHILE NOT EXISTS (SELECT FROM stop) LOOP i := i + 1; \
                   INSERT INTO a VALUES (i); COMMIT; INSERT INTO b VALUES (i, NULL); COMMIT; \
                   PERFORM pg_sleep(0.001); COMMIT; END LOOP; END $$";
        writer.query(sql).await.map(|_| ())
    });

    let root = CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("slot"));
    let root = Arc::new(CheckpointState::new(root));
    let key = SlotKey {
        name: "s".to_owned(),
        id: "one".to_owned(),
    };
    let id = ServerId {
        system: "1".to_owned(),
        timeline: 1,
    };
    let mut slot = Slot::create(
        Arc::<CheckpointState>::clone(&root),
        key.clone(),
        id.clone(),
        from,
    )
    .await
    .unwrap();
    let mut copies = Vec::new();
    // The first copy, then a new one of the attached table.
    for round in 0..2 {
        if round == 1 {
            slot.stop("b").await.unwrap();
        }
        for last in 1..=7 {
            slot = Slot::open(Arc::<CheckpointState>::clone(&root), &key, &id, from)
                .await
                .unwrap();
            let name = format!("copy_{round}_{last}");
            let result = copy_b(&server, &mut slot, &name, last).await;
            assert_eq!(result.is_some(), last == 7);
            copies.extend(result);
        }
    }
    server.sql("insert into stop values (1)");
    writes.await.unwrap().unwrap();
    // The writer may have committed nothing after the last copy: this row is after every copy. The row 0 ends the
    // stream.
    server.sql("insert into b values (-2001)");
    server.sql("insert into b values (0)");

    let oid = publish(&mut client, "p", "public", "b").await.unwrap().oid;
    let rows = client
        .query("SELECT id FROM b WHERE id <> 0 ORDER BY id")
        .await
        .unwrap();
    let all: Vec<i32> = rows
        .iter()
        .map(|row| text(row, 0).parse().unwrap())
        .collect();
    assert!(all.len() > 2000);
    assert!(copies[0].1 < copies[1].1);
    for (mut ids, point) in copies {
        assert!(ids.len() >= 2000);
        let later = streamed(&server, oid, from, point).await;
        assert!(
            !later.is_empty(),
            "nothing was written after the copy at {point}"
        );
        ids.extend(later);
        ids.sort_unstable();
        assert!(
            ids == all,
            "at {point}: {} rows, not {}",
            ids.len(),
            all.len()
        );
    }
}

#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn a_table_that_cannot_be_copied_is_refused() {
    let server = Server::start().await;
    server.sql(
        "create publication p with (publish_via_partition_root); create table nokey (id int); create table nothing (id int primary key); \
         alter table nothing replica identity nothing; insert into nokey values (1); insert into nothing values (1)",
    );
    let mut client = server.sign_in(&server.password).await.unwrap();
    for table in ["nokey", "nothing"] {
        let refused = publish(&mut client, "p", "public", table).await;
        let shown = format!("public.{table}");
        assert!(
            matches!(&refused, Err(CopyError::Server(ServerError::NoIdentity(t))) if *t == shown),
            "{refused:?}"
        );
        // Published, this would fail.
        server.sql(&format!("update {table} set id = 2"));
    }
    let missing = publish(&mut client, "p", "public", "missing").await;
    assert!(matches!(missing, Err(CopyError::NoTable(_))), "{missing:?}");

    let changes = [
        "truncate t",
        "alter table t drop column v",
        "alter table t rename column v to w",
        "alter table t alter column v type varchar(9)",
        "drop table t",
        "drop table t; create table t (id int primary key, v text)",
    ];
    for (number, change) in changes.iter().enumerate() {
        server.sql(
            "drop table if exists t; create table t (id int primary key, v text); \
             insert into t values (1, 'a')",
        );
        let table = publish(&mut client, "p", "public", "t").await.unwrap();
        let exported = export(&mut client, &format!("c{number}")).await.unwrap();
        server.sql(change);
        let other = server.sign_in(&server.password).await.unwrap();
        let result = TableCopy::begin(other, &exported, "p", &table)
            .await
            .map(|_| ());
        assert!(
            matches!(&result, Err(CopyError::Changed { table }) if table == "public.t"),
            "{change}: {result:?}"
        );
        release(&mut client, &exported).await.unwrap();
    }
}

#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn a_copy_has_what_the_publication_has() {
    // Column lists and row filters are new in PostgreSQL 15.
    let major = std::env::var("KRISHIV_TEST_POSTGRES_MAJOR").unwrap_or_else(|_| "16".into());
    if major.parse::<u32>().unwrap() < 15 {
        return;
    }
    let server = Server::start().await;
    server.sql(
        "create table \"F f\" (id int primary key, hidden text, v text); \
         insert into \"F f\" values (1, 'h', 'a'), (2, 'h', null), (3, 'h', ''); \
         create table parted (id int primary key, v text) partition by range (id); \
         create table low partition of parted for values from (0) to (10); \
         create table high partition of parted for values from (10) to (20); \
         insert into parted values (1, 'a'), (11, 'b'); \
         create publication p for table \"F f\" (id, v) where (id > 1), parted with (publish_via_partition_root)",
    );
    let mut client = server.sign_in(&server.password).await.unwrap();
    for (number, (name, expected)) in [("F f", [2, 3]), ("parted", [1, 11])]
        .into_iter()
        .enumerate()
    {
        let table = publish(&mut client, "p", "public", name).await.unwrap();
        let exported = export(&mut client, &format!("c{number}")).await.unwrap();
        // After the snapshot: not in the copy.
        server.sql(&format!(
            "insert into \"{name}\" (id, v) values (4, 'late')"
        ));
        let other = server.sign_in(&server.password).await.unwrap();
        let mut copy = TableCopy::begin(other, &exported, "p", &table)
            .await
            .unwrap();
        release(&mut client, &exported).await.unwrap();
        assert_eq!(copy.schema().rows().field(1).name(), "v", "the column list");
        let mut ids = copied(&mut copy).await;
        ids.sort_unstable();
        assert_eq!(ids, expected, "{name}");
    }
}

const PIPELINE: &str = "01hzy3v7k9m2n4p6q8r0s1t3w5";
const NAME: &str = "krishiv_01hzy3v7k9m2n4p6q8r0s1t3w5";

#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn a_start_makes_only_what_it_may() {
    let server = Server::start().await;
    server.sql("create table t (id int primary key); create table stray (id int primary key)");
    let mut client = server.sign_in(&server.password).await.unwrap();
    let managed = PublicationChoice::Managed;
    let tables = [TableName {
        schema: "public".to_owned(),
        name: "t".to_owned(),
    }];

    let absent = prepare(
        &mut client,
        Permission::Existing,
        PIPELINE,
        &managed,
        &tables,
    )
    .await;
    assert!(
        matches!(
            absent,
            Err(CreateError::Server(ServerError::NoPublication(_)))
        ),
        "{absent:?}"
    );

    let first = Permission::CreateConfirmed;
    let made = prepare(&mut client, first, PIPELINE, &managed, &tables)
        .await
        .unwrap();
    assert!(made.made_publication && made.made_slot);
    assert_eq!(made.publication.name, NAME);
    assert!(made.publication.tables.is_empty());
    assert!(made.publication.leaves_out.is_empty());
    made.slot.check().unwrap();

    let again = prepare(&mut client, first, PIPELINE, &managed, &tables).await;
    assert!(
        matches!(&again, Err(CreateError::PublicationExists(name)) if name == NAME),
        "{again:?}"
    );
    server.sql(&format!("drop publication {NAME}"));
    let again = prepare(&mut client, first, PIPELINE, &managed, &tables).await;
    assert!(
        matches!(&again, Err(CreateError::SlotExists { slot, left: None }) if slot == NAME),
        "{again:?}"
    );
    assert!(matches!(
        publication(&mut client, NAME).await,
        Err(ServerError::NoPublication(_))
    ));

    let resume = Permission::ResumeCreation;
    let resumed = prepare(&mut client, resume, PIPELINE, &managed, &tables)
        .await
        .unwrap();
    assert!(resumed.made_publication && !resumed.made_slot);
    assert_eq!(resumed.slot.confirmed, made.slot.confirmed);

    server.sql(&format!("alter publication {NAME} add table t, stray"));
    let resumed = prepare(&mut client, resume, PIPELINE, &managed, &tables)
        .await
        .unwrap();
    assert!(!resumed.made_publication && !resumed.made_slot);
    let names: Vec<_> = resumed.publication.tables.iter().map(|t| &t.name).collect();
    assert_eq!(names, ["stray", "t"]);

    let root = CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("slot"));
    let key = SlotKey {
        name: NAME.to_owned(),
        id: "one".to_owned(),
    };
    let id = ServerId {
        system: "1".to_owned(),
        timeline: 1,
    };
    let root = Arc::new(CheckpointState::new(root));
    let mut slot = Slot::create(root, key, id, resumed.slot.confirmed)
        .await
        .unwrap();
    slot.join("stray").await.unwrap();
    let reads = tables.clone().map(|name| SourceTable {
        key: name.name.clone(),
        name,
    });
    let membership = Membership {
        pipeline: PIPELINE,
        permission: resume,
        choice: &managed,
        reads: &reads,
        leaving: &[],
    };
    leave(&mut client, &mut slot, membership, |event| {
        panic!("{event:?}")
    })
    .await
    .unwrap();
    assert_eq!(slot.record().tables["stray"], TableState::Detached);
    let left = publication(&mut client, NAME).await.unwrap();
    let names: Vec<_> = left.tables.iter().map(|t| &t.name).collect();
    assert_eq!(names, ["t"]);

    // A stream that was dropped: its table leaves, and a second start reports the same.
    let leaving = [Leaving {
        stream: "one".to_owned(),
        table: reads[0].clone(),
    }];
    let membership = Membership {
        permission: Permission::Existing,
        reads: &[],
        leaving: &leaving,
        ..membership
    };
    slot.join("t").await.unwrap();
    for _ in 0..2 {
        let mut events = Vec::new();
        leave(&mut client, &mut slot, membership, |e| events.push(e))
            .await
            .unwrap();
        assert!(
            matches!(
                &events[..],
                [LeaveEvent::Detached { .. }, LeaveEvent::Unpublished { .. }]
            ),
            "{events:?}"
        );
        let left = publication(&mut client, NAME).await.unwrap();
        assert_eq!(left.tables, []);
    }
    prepare(
        &mut client,
        Permission::Existing,
        PIPELINE,
        &managed,
        &tables,
    )
    .await
    .unwrap();

    // Objects with the engine's name that the engine did not make.
    server.sql(&format!("select pg_drop_replication_slot('{NAME}')"));
    server.sql(&format!(
        "select pg_create_logical_replication_slot('{NAME}', 'test_decoding')"
    ));
    let other = prepare(&mut client, resume, PIPELINE, &managed, &tables).await;
    assert!(
        matches!(&other, Err(CreateError::OtherSlot { field, .. }) if field == "plugin"),
        "{other:?}"
    );
    server.sql(&format!(
        "create role somebody superuser; alter publication {NAME} owner to somebody"
    ));
    let other = prepare(&mut client, resume, PIPELINE, &managed, &tables).await;
    assert!(
        matches!(&other, Err(CreateError::OtherPublication { field, .. }) if field == "owner"),
        "{other:?}"
    );
}

#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn a_provided_publication_is_checked_and_a_reader_is_seen() {
    let server = Server::start().await;
    server.sql(
        "create table t (id int primary key); create table \"it's \"\"T\" (id int primary key); \
         create publication theirs for table t with (publish_via_partition_root = true)",
    );
    let mut client = server.sign_in(&server.password).await.unwrap();
    let theirs = PublicationChoice::Provided("theirs".to_owned());
    let tables = ["t", "it's \"T"].map(|name| TableName {
        schema: "public".to_owned(),
        name: name.to_owned(),
    });
    let first = Permission::CreateConfirmed;
    let refused = prepare(&mut client, first, PIPELINE, &theirs, &tables).await;
    let Err(CreateError::Unpublished { statement, .. }) = refused else {
        panic!("{refused:?}")
    };
    assert!(matches!(
        slot_status(&mut client, NAME).await,
        Err(ServerError::NoSlot(_))
    ));
    server.sql(&statement);
    let made = prepare(&mut client, first, PIPELINE, &theirs, &tables)
        .await
        .unwrap();
    assert!(!made.made_publication && made.made_slot);
    assert_eq!(made.publication.name, "theirs");
    assert_eq!(made.publication.tables.len(), 2);

    server.sql("insert into t select generate_series(1, 1000)");
    let flushed = identify(&mut client).await.unwrap().flushed;
    let status = slot_status(&mut client, NAME).await.unwrap();
    assert_eq!(status.warnings(flushed, None), []);
    let warnings = status.warnings(flushed, Some(1));
    assert!(
        matches!(&warnings[..], [SlotWarning::KeepsLog { limit: 1, .. }]),
        "{warnings:?}"
    );

    assert_eq!(slot_reader(&mut client, NAME).await.unwrap(), None);
    let reading = server.sign_in(&server.password).await.unwrap();
    let stream = reading
        .start_replication(NAME, made.slot.confirmed, &["theirs"])
        .await
        .unwrap();
    let reader = slot_reader(&mut client, NAME).await.unwrap().unwrap();
    assert_eq!(reader.user.as_deref(), Some("postgres"));
    assert_eq!(reader.application_name.as_deref(), Some("krishiv-live"));
    assert!(reader.address.is_some() && reader.started.is_some());
    let resume = Permission::ResumeCreation;
    let busy = prepare(&mut client, resume, PIPELINE, &theirs, &tables).await;
    assert!(
        matches!(&busy, Err(CreateError::Server(ServerError::InUse { pid, .. })) if *pid == reader.pid),
        "{busy:?}"
    );
    drop(stream);
}
