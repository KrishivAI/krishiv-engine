// SPDX-License-Identifier: Apache-2.0
//! Servers that no longer have what a table needs: a slot lost to a small disk, a backup, a promoted standby.

use krishiv_connectors_cdc::postgres::server::Identity;
use krishiv_connectors_cdc::postgres::slot::SlotError;

use super::*;

fn key(id: &str) -> SlotKey {
    SlotKey {
        name: "s".to_owned(),
        id: id.to_owned(),
    }
}

/// A slot `s` with the table `b` attached where the slot starts; the slot's files.
async fn attached(client: &mut Client<TcpStream>, id: &str) -> (Arc<CheckpointState>, Slot) {
    let made = "SELECT lsn FROM pg_create_logical_replication_slot('s', 'pgoutput')";
    let from: Lsn = text(&client.query(made).await.unwrap()[0], 0)
        .parse()
        .unwrap();
    let root = CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("slot"));
    let root = Arc::new(CheckpointState::new(root));
    let server = identify(client).await.unwrap().server;
    let mut slot = Slot::create(Arc::<CheckpointState>::clone(&root), key(id), server, from)
        .await
        .unwrap();
    slot.join("b").await.unwrap();
    slot.copy_from("b", from).await.unwrap();
    slot.attach("b").await.unwrap();
    (root, slot)
}

/// The slot keeps at most 100 MB of log, and the disk has 400 MB: the server goes on and the slot is lost.
#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn a_small_disk_loses_the_slot_and_the_table_is_copied_again() {
    let disk = ["--tmpfs", "/small:size=400m", "-e", "PGDATA=/small/data"];
    let settings = [
        "-c",
        "max_slot_wal_keep_size=100MB",
        "-c",
        "max_wal_size=64MB",
    ];
    let server = Server::start_with(&disk, &settings).await;
    server.sql(
        "create table b (id int primary key, v text); create publication p for table b with (publish_via_partition_root); \
         insert into b select i, 'before' from generate_series(1, 1000) i",
    );
    let mut client = server.sign_in(&server.password).await.unwrap();
    let (root, _) = attached(&mut client, "one").await;
    server.sql("insert into b select i, 'unread' from generate_series(1001, 2000) i");

    // Log without rows: 600 MB in all, more than the disk has.
    for _ in 0..30 {
        server.sql(
            "select count(pg_logical_emit_message(false, 'fill', repeat('x', 1000000))) from generate_series(1, 20)",
        );
        server.sql("checkpoint");
    }
    let status = slot_status(&mut client, "s").await.unwrap();
    assert_eq!(status.wal_status, WalStatus::Lost);
    let error = status.check().unwrap_err();
    assert!(matches!(error, ServerError::Lost { .. }), "{error}");
    // Also for a reader that did not look: the server does not start somewhere later.
    let reader = server.sign_in(&server.password).await.unwrap();
    let error = reader
        .start_replication("s", status.confirmed, &["p"])
        .await;
    assert!(matches!(error, Err(ClientError::Server { .. })));

    // The way back: a new slot, which is not the one in the record, and a new copy.
    client
        .query("SELECT pg_drop_replication_slot('s')")
        .await
        .unwrap();
    let (_, mut slot) = attached(&mut client, "two").await;
    let identity = identify(&mut client).await.unwrap();
    let old = Slot::open(root, &key("two"), &identity.server, status.confirmed).await;
    assert!(matches!(old, Err(SlotError::OtherSlot { .. })));
    slot.stop("b").await.unwrap();
    let from = slot.record().confirmed;
    let (mut ids, point) = copy_b(&server, &mut slot, "again", 7).await.unwrap();
    server.sql("insert into b values (2001); insert into b values (0)");
    let rows = client.query("SELECT 'b'::regclass::oid").await.unwrap();
    let oid = text(&rows[0], 0).parse().unwrap();
    ids.extend(streamed(&server, oid, from, point).await);
    ids.sort_unstable();
    assert_eq!(ids, (1..=2001).collect::<Vec<_>>());
}

/// Starts a second server in the container, from a backup of the first one.
async fn second(server: &Server, backup: &str) -> Client<TcpStream> {
    let start = format!(
        "chmod 700 {backup} && pg_ctl -D {backup} -l {backup}.log -w \
         -o \"-c port=5433 -c listen_addresses='*' -c wal_level=logical\" start"
    );
    as_postgres(server, &start);
    let address = docker(&["port", &server.name, "5433/tcp"]).unwrap();
    server.sign_in_at(&address, &server.password).await.unwrap()
}

fn as_postgres(server: &Server, command: &str) {
    docker(&["exec", "-u", "postgres", &server.name, "sh", "-c", command]).unwrap();
}

/// A table that is durable at the end of the first server's log, and what `client`'s server says of itself.
async fn resume(
    root: Arc<CheckpointState>,
    position: Lsn,
    client: &mut Client<TcpStream>,
) -> (Identity, Result<(), SlotError>) {
    let identity = identify(client).await.unwrap();
    // A slot that the customer made again on that server is confirmed at its present position.
    let slot = Slot::open(root, &key("one"), &identity.server, identity.flushed).await;
    let result = slot.and_then(|slot| slot.check_resume("b", position, identity.flushed));
    (identity, result)
}

#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn a_restored_server_and_a_promoted_standby_are_refused() {
    let server = Server::start_with(&["-p", "127.0.0.1::5433"], &[]).await;
    server.sql(
        "create table b (id int primary key, v text); \
         create publication p for table b with (publish_via_partition_root)",
    );
    let mut client = server.sign_in(&server.password).await.unwrap();
    let (root, slot) = attached(&mut client, "one").await;
    drop(slot);
    as_postgres(&server, "pg_basebackup -D /tmp/restored -X stream -c fast");
    as_postgres(
        &server,
        "pg_basebackup -D /tmp/standby -R -X stream -c fast",
    );
    // More than one file of the log, so that the backup's server does not get as far by itself.
    server.sql(
        "select count(pg_logical_emit_message(false, 'fill', repeat('x', 1000000))) from generate_series(1, 40)",
    );
    server.sql("insert into b values (1)");
    let first = identify(&mut client).await.unwrap();
    let position = first.flushed;
    let (_, result) = resume(Arc::<CheckpointState>::clone(&root), position, &mut client).await;
    // The control: the same position on the server itself. Its slot is confirmed no further than the table is.
    result.unwrap();

    // The backup without recovery to a later point: the same server and timeline, and an earlier end.
    let mut restored = second(&server, "/tmp/restored").await;
    let status = slot_status(&mut restored, "s").await;
    assert!(
        matches!(status, Err(ServerError::NoSlot(_))),
        "a backup has no slots: {status:?}"
    );
    let (identity, result) = resume(
        Arc::<CheckpointState>::clone(&root),
        position,
        &mut restored,
    )
    .await;
    assert_eq!(identity.server, first.server);
    assert!(identity.flushed < position);
    let error = result.unwrap_err();
    assert!(matches!(error, SlotError::AheadOfServer { .. }), "{error}");
    as_postgres(&server, "pg_ctl -D /tmp/restored -w -m fast stop");

    // The standby has all of the log, and a timeline of its own from the promotion on.
    let mut standby = second(&server, "/tmp/standby").await;
    for _ in 0..600 {
        let sql = format!("SELECT pg_last_wal_replay_lsn() >= '{position}'");
        if text(&standby.query(&sql).await.unwrap()[0], 0) == "t" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let promoted = standby.query("SELECT pg_promote()").await.unwrap();
    assert_eq!(text(&promoted[0], 0), "t");
    let (identity, result) = resume(root, position, &mut standby).await;
    assert_eq!(identity.server.system, first.server.system);
    assert!(identity.server.timeline > first.server.timeline);
    assert!(identity.flushed >= position);
    let error = result.unwrap_err();
    assert!(matches!(error, SlotError::OtherServer { .. }), "{error}");
}
