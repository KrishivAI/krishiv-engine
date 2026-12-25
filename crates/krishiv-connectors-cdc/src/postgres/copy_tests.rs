// SPDX-License-Identifier: Apache-2.0
//! The copy against answers written here: what is refused, what broke off, and where batches end. That the SQL
//! means what it should is for `tests/live.rs`.

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use krishiv_connector_sdk::ConnectorError;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

use super::super::client::tests::{answer, data, described, done, error, refusal, signed_in};
use super::super::rows::{CHANGE_TYPE, SEQUENCE};
use super::*;
use crate::testing::engine_error;

const POINT: Lsn = Lsn(0x2A);
/// The columns of the test table as the server describes the rows: `id` is its first column, `v` its third.
const FIELDS: [(&str, u32, u16, u32, i32); 2] = [("id", 7, 1, 23, -1), ("v", 7, 3, 25, -1)];

fn table() -> PublishedTable {
    PublishedTable {
        oid: 7,
        schema: "public".to_owned(),
        name: "t".to_owned(),
        has_identity: true,
    }
}

fn exported() -> Exported {
    Exported {
        point: POINT,
        snapshot: "0-1-1".to_owned(),
        slot: "tmp".to_owned(),
    }
}

/// The answers up to the lock: four settings, the snapshot, the lock.
fn opened() -> Vec<u8> {
    done().repeat(6)
}

/// Whether the table is the same, whether it is published, and the row filter.
fn header(same: &str, published: &str, filter: Option<&str>) -> Vec<u8> {
    let time = Some("1000000");
    answer(&[&[
        Some("f"),
        Some("d"),
        Some(same),
        Some(published),
        filter,
        time,
    ]])
}

fn columns() -> Vec<u8> {
    columns_with("f")
}

/// The columns of the snapshot; `gone` says whether the second was dropped since.
fn columns_with(gone: &str) -> Vec<u8> {
    answer(&[
        &["id", "1", "23", "-1", "t", "f"].map(Some),
        &["v", "3", "25", "-1", "f", gone].map(Some),
    ])
}

/// A copy that began, and then gets `rows`.
fn began(rows: &[u8]) -> Vec<u8> {
    let start = [
        opened(),
        header("t", "t", None),
        columns(),
        described(&FIELDS),
    ]
    .concat();
    [&start, rows].concat()
}

/// A client whose server gives `answers`, whatever it is asked, and then closes.
async fn client(answers: &[u8]) -> (Client<DuplexStream>, DuplexStream) {
    let (client, mut server) = signed_in();
    server.write_all(answers).await.unwrap();
    server.shutdown().await.unwrap();
    (client, server)
}

async fn begin(answers: &[u8]) -> Result<TableCopy<DuplexStream>, CopyError> {
    let (client, _server) = client(answers).await;
    TableCopy::begin(client, &exported(), "p", &table()).await
}

/// What the client said until it was dropped.
async fn said(mut server: DuplexStream) -> String {
    let mut all = Vec::new();
    server.read_to_end(&mut all).await.unwrap();
    String::from_utf8_lossy(&all).into_owned()
}

fn publication_of(tables: &[&[Option<&str>]]) -> Vec<u8> {
    [answer(&[&[Some("t"); 5]]), answer(tables)].concat()
}

const T: [Option<&str>; 4] = [Some("7"), Some("public"), Some("t"), Some("t")];

#[tokio::test]
async fn a_table_is_published_once() {
    let (mut c, server) = client(&publication_of(&[&T])).await;
    assert_eq!(publish(&mut c, "p", "public", "t").await.unwrap(), table());
    drop(c);
    assert!(!said(server).await.contains("ALTER"));

    // The second time another client was faster.
    for added in [done(), refusal("42710")] {
        let answers = [
            publication_of(&[]),
            answer(&[&[Some("t")]]),
            added,
            publication_of(&[&T]),
        ];
        let (mut c, server) = client(&answers.concat()).await;
        assert_eq!(publish(&mut c, "p", "public", "t").await.unwrap(), table());
        drop(c);
        let said = said(server).await;
        assert!(said.contains(r#"ALTER PUBLICATION "p" ADD TABLE ONLY "public"."t""#));
    }
}

#[tokio::test]
async fn a_table_without_identity_is_refused_before_it_is_published() {
    let (mut c, server) = client(&[publication_of(&[]), answer(&[&[Some("f")]])].concat()).await;
    let refused = publish(&mut c, "p", "public", "t").await;
    assert!(
        matches!(&refused, Err(CopyError::Server(ServerError::NoIdentity(t))) if t == "public.t"),
        "{refused:?}"
    );
    drop(c);
    assert!(!said(server).await.contains("ALTER"));

    let (mut c, _server) = client(&[publication_of(&[]), answer(&[])].concat()).await;
    let missing = publish(&mut c, "p", "public", "t").await;
    assert!(matches!(missing, Err(CopyError::NoTable(t)) if t == "public.t"));

    let answers = [
        publication_of(&[]),
        answer(&[&[Some("t")]]),
        refusal("42501"),
    ];
    let (mut c, _server) = client(&answers.concat()).await;
    let denied = publish(&mut c, "p", "public", "t").await;
    assert!(matches!(
        denied,
        Err(CopyError::Client(ClientError::Server { .. }))
    ));
}

#[tokio::test]
async fn a_snapshot_is_exported_with_its_position() {
    let row = [Some("tmp"), Some("0/2A"), Some("0-1-1"), Some("pgoutput")];
    let (mut c, server) = client(&[answer(&[&row]), done()].concat()).await;
    let made = export(&mut c, "tmp").await.unwrap();
    assert_eq!(made, exported());
    release(&mut c, &made).await.unwrap();
    drop(c);
    let said = said(server).await;
    assert!(
        said.contains(
            r#"CREATE_REPLICATION_SLOT "tmp" TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT"#
        )
    );
    assert!(said.contains(r#"DROP_REPLICATION_SLOT "tmp""#));

    let none = [Some("tmp"), Some("0/2A"), None, Some("pgoutput")];
    let (mut c, _server) = client(&answer(&[&none])).await;
    assert!(export(&mut c, "tmp").await.is_err(), "no snapshot");
}

#[tokio::test]
async fn rows_are_inserts_at_the_snapshot() {
    let rows = [
        data(&[Some("1"), Some("a")]),
        data(&[Some("2"), None]),
        data(&[Some("3"), Some("")]),
        done(),
        done(),
    ];
    let mut copy = begin(&began(&rows.concat())).await.unwrap();
    assert_eq!(copy.point(), POINT);
    let batch = copy.next(1 << 20).await.unwrap().unwrap();
    let ids = batch.column(0).as_primitive::<Int32Type>();
    assert_eq!(ids.values(), &[1, 2, 3]);
    let v: Vec<_> = batch.column(1).as_string_view().iter().collect();
    assert_eq!(v, [Some("a"), None, Some("")]);
    let kinds = batch.column_by_name(CHANGE_TYPE).unwrap();
    assert!(kinds.as_string_view().iter().all(|k| k == Some("insert")));
    let sequence = batch.column_by_name(SEQUENCE).unwrap().as_struct();
    for part in 0..2 {
        let positions = sequence.column(part).as_primitive::<Int64Type>();
        assert_eq!(positions.values(), &[0x2A; 3]);
    }
    assert!(copy.next(1 << 20).await.unwrap().is_none());
    assert!(
        copy.next(1 << 20).await.unwrap().is_none(),
        "it stays at its end"
    );
}

#[tokio::test]
async fn a_batch_ends_at_its_size() {
    let row = |id: &str| data(&[Some(id), Some("a")]);
    let rows = [row("1"), row("2"), done(), done()].concat();
    let mut copy = begin(&began(&rows)).await.unwrap();
    for _ in 0..2 {
        assert_eq!(copy.next(1).await.unwrap().unwrap().num_rows(), 1);
    }
    assert!(copy.next(1).await.unwrap().is_none());

    let mut empty = begin(&began(&[done(), done()].concat())).await.unwrap();
    assert!(empty.next(1).await.unwrap().is_none());
}

#[tokio::test]
async fn a_copy_that_broke_off_has_no_end() {
    let row = data(&[Some("1"), Some("a")]);
    let ends = [
        error("57014", "canceled"),
        Vec::new(),
        [data(&[Some("x"), Some("a")]), done()].concat(),
    ];
    for end in ends {
        let mut copy = begin(&began(&[row.clone(), end].concat())).await.unwrap();
        assert!(copy.next(1 << 20).await.is_err());
        let after = copy.next(1 << 20).await;
        assert!(matches!(after, Err(CopyError::Broken { table }) if table == "public.t"));
    }
}

#[tokio::test]
async fn a_table_changed_after_the_snapshot_is_not_copied() {
    let settings = done().repeat(5);
    let selected = |fields: &[_]| {
        [
            opened(),
            header("t", "t", None),
            columns(),
            described(fields),
        ]
        .concat()
    };
    let [id, v] = FIELDS;
    let cases = [
        (
            "dropped before the lock",
            [settings, refusal("42P01")].concat(),
        ),
        ("not in the snapshot", [opened(), answer(&[])].concat()),
        ("emptied", [opened(), header("f", "t", None)].concat()),
        (
            "a column dropped",
            [
                opened(),
                header("t", "t", None),
                columns(),
                refusal("42703"),
            ]
            .concat(),
        ),
        (
            "a column dropped, still in the snapshot",
            [opened(), header("t", "t", None), columns_with("t")].concat(),
        ),
        ("a column made again", selected(&[id, ("v", 7, 4, 25, -1)])),
        ("another type", selected(&[id, ("v", 7, 3, 1043, 9)])),
        ("another table", selected(&[id, ("v", 8, 3, 25, -1)])),
        ("another name", selected(&[id, ("w", 7, 3, 25, -1)])),
        ("one column less", selected(&[id])),
        ("another order", selected(&[v, id])),
    ];
    for (case, answers) in cases {
        let result = begin(&answers).await.map(|_| ());
        assert!(
            matches!(&result, Err(CopyError::Changed { table }) if table == "public.t"),
            "{case}: {result:?}"
        );
    }
}

#[tokio::test]
async fn a_copy_needs_the_snapshot_and_the_publication() {
    let gone = [done().repeat(4), refusal("22023")].concat();
    let result = begin(&gone).await.map(|_| ());
    assert!(
        matches!(result, Err(CopyError::Client(ClientError::Server { code, .. })) if code == "22023")
    );

    let left_out = [opened(), header("t", "f", None)].concat();
    let result = begin(&left_out).await.map(|_| ());
    assert!(matches!(
        result,
        Err(CopyError::Server(ServerError::NotPublished { .. }))
    ));
}

#[tokio::test]
async fn the_row_filter_is_part_of_the_copy() {
    let filter = Some("(id > 1)");
    let answers = [
        opened(),
        header("t", "t", filter),
        columns(),
        described(&FIELDS),
    ]
    .concat();
    let (c, server) = client(&answers).await;
    drop(
        TableCopy::begin(c, &exported(), "p", &table())
            .await
            .unwrap(),
    );
    let said = said(server).await;
    assert!(said.contains(r#"SELECT "id", "v" FROM ONLY "public"."t" WHERE ((id > 1))"#));
    let order: Vec<_> = [
        "BEGIN ISOLATION",
        "SET TRANSACTION SNAPSHOT E'0-1-1'",
        "LOCK TABLE",
    ]
    .iter()
    .map(|part| said.find(part).unwrap())
    .collect();
    assert!(order.is_sorted(), "{order:?}");
}

#[test]
fn names_are_quoted() {
    let relation = Relation {
        id: 1,
        schema: "s".to_owned(),
        name: "a\"; DROP TABLE x; --".to_owned(),
        replica_identity: ReplicaIdentity::Default,
        columns: vec![Column {
            name: "Id".to_owned(),
            key: true,
            type_id: 23,
            type_modifier: -1,
        }],
    };
    assert_eq!(
        select_sql(&relation, true, None),
        r#"SELECT "Id" FROM "s"."a""; DROP TABLE x; --""#
    );
}

#[test]
fn a_failed_copy_is_a_named_error() {
    let error = engine_error(&ConnectorError::from(CopyError::NoTable(
        "public.t".to_owned(),
    )));
    assert!(
        error
            .to_string()
            .contains("the server has no table `public.t`")
    );
}
