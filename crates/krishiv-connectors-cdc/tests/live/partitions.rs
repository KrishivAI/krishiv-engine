// SPDX-License-Identifier: Apache-2.0
//! Which changes of a table's partitions the stream did not tell, on a real server: the catalog queries.

use krishiv_connectors_cdc::postgres::partitions::{Compared, Missed, Partitions, compare};

use super::*;

/// Compares, and gives what was missed as `+name` for attached and `-name` for gone, sorted.
async fn check(
    client: &mut Client<TcpStream>,
    root: u32,
    known: &Partitions,
) -> (Compared, Vec<String>) {
    let compared = compare(client, root, known).await.unwrap();
    let mut names: Vec<_> = compared
        .missed
        .iter()
        .map(|missed| match missed {
            Missed::Attached { name } => format!("+{name}"),
            Missed::Gone { name } => format!("-{name}"),
        })
        .collect();
    names.sort_unstable();
    (compared, names)
}

/// The steps are run one by one on one table, each compared with what the step before settled.
#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn only_partitions_the_stream_did_not_tell_are_missed() {
    let server = Server::start().await;
    server.sql(
        "create table parted (id int primary key, v text) partition by range (id); \
         create table p0 partition of parted for values from (0) to (10); \
         create table tree partition of parted for values from (1000) to (2000) partition by range (id); \
         create table t0 partition of tree for values from (1000) to (1100); \
         insert into parted values (1, 'a'), (1001, 'b'); \
         create table plain (id int primary key); \
         create publication p for table parted, plain with (publish_via_partition_root)",
    );
    let mut client = server.sign_in(&server.password).await.unwrap();
    let mut other = server.sign_in(&server.password).await.unwrap();

    // The baseline is that of the copy's snapshot, not of the moment it is read.
    let table = publish(&mut client, "p", "public", "parted").await.unwrap();
    let exported = export(&mut client, "c").await.unwrap();
    server.sql("create table p1 partition of parted for values from (10) to (20)");
    let copier = server.sign_in(&server.password).await.unwrap();
    let copy = TableCopy::begin(copier, &exported, "p", &table)
        .await
        .unwrap();
    release(&mut client, &exported).await.unwrap();
    let mut known = copy.partitions().unwrap().clone();
    drop(copy);
    let root = table.oid;
    let (now, missed) = check(&mut other, root, &known).await;
    assert_eq!(missed, [""; 0]);
    assert_ne!(now.settled, known, "p1 came after the snapshot");
    known = now.settled;

    // Each of these is told by the stream, or changes no rows.
    for sql in [
        // Made in place and filled, at once and later.
        "create table p2 partition of parted for values from (20) to (30); \
         insert into parted values (21, 'x')",
        "create table p3 partition of parted for values from (30) to (40)",
        "insert into parted values (31, 'x')",
        // Attached empty, as pg_partman does, and filled at once or before the next check.
        "create table p4 (like parted including all); \
         alter table parted attach partition p4 for values from (40) to (50); \
         insert into parted values (41, 'x')",
        "create table p5 (like parted including all)",
        "alter table parted attach partition p5 for values from (50) to (60); \
         insert into parted values (51, 'x')",
        // The same rows under another name, and rewritten.
        "alter table p5 rename to renamed",
        "vacuum (full, freeze) p2",
        // A partition of a partition.
        "create table t1 partition of tree for values from (1100) to (1200); \
         insert into parted values (1101, 'x')",
    ] {
        server.sql(sql);
        let (now, missed) = check(&mut other, root, &known).await;
        assert_eq!(missed, [""; 0], "{sql}");
        assert_eq!(now.settled, now.current, "{sql}");
        known = now.settled;
    }

    // Each of these is not told. The user accepts it, so that the next step stands alone.
    for (sql, expected) in [
        (
            "create table a0 (like parted including all); insert into a0 values (101, 'x')",
            None,
        ),
        (
            "alter table parted attach partition a0 for values from (100) to (110)",
            Some("+public.a0"),
        ),
        (
            "create table a1 (like parted including all); insert into a1 values (111, 'x'); \
             alter table parted attach partition a1 for values from (110) to (120)",
            Some("+public.a1"),
        ),
        ("alter table parted detach partition a0", Some("-public.a0")),
        (
            "alter table parted attach partition a0 for values from (100) to (110)",
            Some("+public.a0"),
        ),
        ("drop table a1", Some("-public.a1")),
        // Nobody looked between the two.
        (
            "alter table parted detach partition a0; \
             alter table parted attach partition a0 for values from (100) to (110)",
            Some("+public.a0"),
        ),
        ("drop table t1", Some("-public.t1")),
        // The rows are older than the link above their partition, not than their own.
        (
            "create table branch (like parted including all) partition by range (id); \
             create table b0 partition of branch for values from (3000) to (3100); \
             insert into branch values (3001, 'x')",
            None,
        ),
        (
            "alter table parted attach partition branch for values from (3000) to (4000)",
            Some("+public.b0"),
        ),
    ] {
        server.sql(sql);
        let (now, missed) = check(&mut other, root, &known).await;
        assert_eq!(missed, Vec::from_iter(expected), "{sql}");
        if expected.is_some() {
            let (again, repeated) = check(&mut other, root, &now.settled).await;
            assert_eq!(repeated, missed, "found again: {sql}");
            known = again.current;
        }
        let (_, accepted) = check(&mut other, root, &known).await;
        assert_eq!(accepted, [""; 0], "accepted: {sql}");
    }

    // An ordinary table has none.
    let table = publish(&mut client, "p", "public", "plain").await.unwrap();
    let exported = export(&mut client, "d").await.unwrap();
    let copier = server.sign_in(&server.password).await.unwrap();
    let copy = TableCopy::begin(copier, &exported, "p", &table)
        .await
        .unwrap();
    assert!(copy.partitions().is_none());
}
