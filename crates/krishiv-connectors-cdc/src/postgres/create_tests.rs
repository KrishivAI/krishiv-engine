// SPDX-License-Identifier: Apache-2.0
//! The start against answers written here: what is made, in which order, and what is refused. That the SQL means
//! what it should is for `tests/live.rs`.

use krishiv_connector_sdk::ConnectorError;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

use super::super::client::tests::{answer, done, refusal, signed_in};
use super::super::lsn::Lsn;
use super::*;
use crate::testing::engine_error;

const PIPELINE: &str = "01hzy3k9q8w7e6r5t4y3u2i1o0";
const NAME: &str = "krishiv_01hzy3k9q8w7e6r5t4y3u2i1o0";
/// `public.t` as the publication shows it.
const T: [Option<&str>; 4] = [Some("7"), Some("public"), Some("t"), Some("t")];

/// Runs a start against `answers`; gives its result and what it sent.
async fn start(
    permission: Permission,
    choice: &PublicationChoice,
    tables: &[TableName],
    answers: &[Vec<u8>],
) -> (Result<Prepared, CreateError>, String) {
    let (mut client, mut server): (_, DuplexStream) = signed_in();
    server.write_all(&answers.concat()).await.unwrap();
    server.shutdown().await.unwrap();
    let result = prepare(&mut client, permission, PIPELINE, choice, tables).await;
    drop(client);
    let mut sent = Vec::new();
    server.read_to_end(&mut sent).await.unwrap();
    (result, String::from_utf8_lossy(&sent).into_owned())
}

fn t() -> [TableName; 1] {
    [TableName {
        schema: "public".to_owned(),
        name: "t".to_owned(),
    }]
}

fn provided() -> PublicationChoice {
    PublicationChoice::Provided("shop".to_owned())
}

/// A publication with every kind of change and these tables.
fn publication_of(tables: &[&[Option<&str>]]) -> Vec<u8> {
    [answer(&[&[Some("t"); 5]]), answer(tables)].concat()
}

fn version(number: &str) -> Vec<u8> {
    answer(&[&[Some(number)]])
}

/// The slot's state, read by the process `reader`.
fn state(reader: Option<&str>) -> Vec<u8> {
    let (confirmed, restart) = (Some("0/200"), Some("0/100"));
    answer(&[&[
        confirmed,
        restart,
        Some("reserved"),
        None,
        reader,
        None,
        None,
    ]])
}

/// The object exists and is as the engine makes it.
fn same() -> Vec<u8> {
    answer(&[&[None]])
}

fn differs_in(field: &str) -> Vec<u8> {
    answer(&[&[Some(field)]])
}

fn absent() -> Vec<u8> {
    answer(&[])
}

/// Where each of `parts` begins in `sent`; they must come in this order.
fn in_order(sent: &str, parts: &[&str]) {
    let mut from = 0;
    for part in parts {
        let at = sent[from..].find(part);
        from +=
            at.unwrap_or_else(|| panic!("no `{part}` after byte {from} of {sent}")) + part.len();
    }
}

/// Nothing was made, changed or dropped.
fn only_read(sent: &str) {
    for word in ["CREATE", "ALTER", "DROP"] {
        assert!(!sent.contains(word), "{sent}");
    }
}

#[test]
fn the_name_carries_the_pipeline() {
    assert_eq!(object_name(PIPELINE).unwrap(), NAME);
    // The longest name the server keeps has 63 bytes; a longer one is cut, and two could meet.
    let longest = copy_slot_name(PIPELINE, u32::MAX).unwrap();
    assert_eq!(longest, format!("{NAME}_c4294967295"));
    assert!(longest.len() <= 63);
}

#[test]
fn an_id_that_does_not_fit_a_name_is_refused() {
    let upper = PIPELINE.to_uppercase();
    let quoted = format!("{}\"", &PIPELINE[..25]);
    let long = format!("{PIPELINE}0");
    for id in ["", "short", &upper, &quoted, &long] {
        assert!(
            matches!(object_name(id), Err(CreateError::PipelineId)),
            "{id}"
        );
    }
}

#[tokio::test]
async fn a_first_start_makes_the_publication_and_then_the_slot() {
    let answers = [
        done(),
        version("160004"),
        done(),
        publication_of(&[]),
        state(None),
    ];
    let managed = PublicationChoice::Managed;
    let (made, sent) = start(Permission::CreateConfirmed, &managed, &t(), &answers).await;
    let made = made.unwrap();
    assert!(made.made_publication && made.made_slot);
    assert_eq!(made.slot.confirmed, Lsn(0x200));
    assert_eq!(made.publication.name, NAME);
    in_order(
        &sent,
        &[
            &format!(
                "CREATE PUBLICATION \"{NAME}\" WITH (publish = 'insert, update, delete, truncate', publish_via_partition_root = true)"
            ),
            &format!("CREATE_REPLICATION_SLOT \"{NAME}\" LOGICAL pgoutput NOEXPORT_SNAPSHOT"),
        ],
    );
    assert!(!sent.contains("FAILOVER"));
}

#[tokio::test]
async fn a_slot_fails_over_where_the_server_can() {
    let managed = PublicationChoice::Managed;
    let failover = "LOGICAL pgoutput (SNAPSHOT 'nothing', FAILOVER true)";
    let end = [publication_of(&[]), state(None)].concat();

    let answers = [done(), version("170000"), done(), end.clone()];
    let (made, sent) = start(Permission::CreateConfirmed, &managed, &t(), &answers).await;
    made.unwrap();
    in_order(&sent, &[failover]);
    assert!(!sent.contains("NOEXPORT_SNAPSHOT"));

    // A standby makes slots, but not such a one.
    let answers = [done(), version("170000"), refusal("0A000"), done(), end];
    let (made, sent) = start(Permission::CreateConfirmed, &managed, &t(), &answers).await;
    made.unwrap();
    in_order(&sent, &[failover, "NOEXPORT_SNAPSHOT"]);
}

#[tokio::test]
async fn a_first_start_leaves_a_publication_it_finds() {
    let managed = PublicationChoice::Managed;
    let answers = [refusal("42710")];
    let (made, sent) = start(Permission::CreateConfirmed, &managed, &t(), &answers).await;
    assert!(matches!(made, Err(CreateError::PublicationExists(name)) if name == NAME));
    assert!(!sent.contains("SLOT") && !sent.contains("DROP"));
}

#[tokio::test]
async fn a_first_start_that_finds_a_slot_takes_its_publication_back() {
    let managed = PublicationChoice::Managed;
    let found = [done(), version("160004"), refusal("42710")].concat();

    let answers = [found.clone(), done()];
    let (made, sent) = start(Permission::CreateConfirmed, &managed, &t(), &answers).await;
    let error = made.unwrap_err();
    assert!(
        matches!(&error, CreateError::SlotExists { slot, left: None } if slot == NAME),
        "{error}"
    );
    in_order(&sent, &["CREATE_REPLICATION_SLOT", "DROP PUBLICATION"]);
    assert!(!sent.contains("DROP_REPLICATION_SLOT"));

    let answers = [found, refusal("42501")];
    let (made, _) = start(Permission::CreateConfirmed, &managed, &t(), &answers).await;
    let error = made.unwrap_err().to_string();
    assert!(error.contains("could not be dropped again"), "{error}");
}

#[tokio::test]
async fn another_failure_leaves_the_publication_for_the_next_start() {
    let managed = PublicationChoice::Managed;
    // All replication slots are in use.
    let answers = [done(), version("160004"), refusal("53400")];
    let (made, sent) = start(Permission::CreateConfirmed, &managed, &t(), &answers).await;
    assert!(matches!(made, Err(CreateError::Client(_))));
    assert!(!sent.contains("DROP"));
}

#[tokio::test]
async fn a_customers_publication_is_never_changed() {
    let answers = [
        publication_of(&[&T]),
        version("160004"),
        done(),
        publication_of(&[&T]),
        state(None),
    ];
    let (made, sent) = start(Permission::CreateConfirmed, &provided(), &t(), &answers).await;
    let made = made.unwrap();
    assert!(made.made_slot && !made.made_publication);
    assert_eq!(made.publication.name, "shop");
    assert!(!sent.contains("PUBLICATION \""), "{sent}");

    // Nor is it dropped when the slot is there already.
    let answers = [publication_of(&[&T]), version("160004"), refusal("42710")];
    let (made, sent) = start(Permission::CreateConfirmed, &provided(), &t(), &answers).await;
    assert!(matches!(
        made,
        Err(CreateError::SlotExists { left: None, .. })
    ));
    assert!(!sent.contains("DROP"));
}

#[tokio::test]
async fn a_table_missing_from_a_customers_publication_comes_with_the_statement() {
    let answers = [publication_of(&[]), answer(&[&[Some("t")]])];
    let (made, sent) = start(Permission::CreateConfirmed, &provided(), &t(), &answers).await;
    let error = made.unwrap_err().to_string();
    assert!(
        error.ends_with("ALTER PUBLICATION \"shop\" ADD TABLE ONLY \"public\".\"t\""),
        "{error}"
    );
    only_read(&sent);

    // With that statement the server would refuse the customer's updates.
    let answers = [publication_of(&[]), answer(&[&[Some("f")]])];
    let (made, _) = start(Permission::CreateConfirmed, &provided(), &t(), &answers).await;
    assert!(matches!(
        made,
        Err(CreateError::Table(CopyError::Server(ServerError::NoIdentity(table)))) if table == "public.t"
    ));
}

#[tokio::test]
async fn without_permission_nothing_is_made() {
    let managed = PublicationChoice::Managed;

    let answers = [absent(), same(), state(None)];
    let (made, sent) = start(Permission::Existing, &managed, &t(), &answers).await;
    assert!(matches!(
        made,
        Err(CreateError::Server(ServerError::NoPublication(name))) if name == NAME
    ));
    only_read(&sent);

    let answers = [same(), absent()];
    let (made, sent) = start(Permission::Existing, &managed, &t(), &answers).await;
    assert!(matches!(
        made,
        Err(CreateError::Server(ServerError::NoSlot(name))) if name == NAME
    ));
    only_read(&sent);

    let answers = [
        same(),
        same(),
        state(None),
        publication_of(&[&T]),
        state(None),
    ];
    let (made, sent) = start(Permission::Existing, &managed, &t(), &answers).await;
    let made = made.unwrap();
    assert!(!made.made_publication && !made.made_slot);
    only_read(&sent);
}

#[tokio::test]
async fn a_resumed_start_makes_what_is_absent() {
    let managed = PublicationChoice::Managed;
    let answers = [
        absent(),
        absent(),
        done(),
        version("160004"),
        done(),
        publication_of(&[]),
        state(None),
    ];
    let (made, sent) = start(Permission::ResumeCreation, &managed, &t(), &answers).await;
    let made = made.unwrap();
    assert!(made.made_publication && made.made_slot);
    in_order(&sent, &["CREATE PUBLICATION", "CREATE_REPLICATION_SLOT"]);

    // The publication is there. Its tables are not touched before the slot's record is read (`leave`).
    let answers = [
        same(),
        absent(),
        version("160004"),
        done(),
        publication_of(&[&T]),
        state(None),
    ];
    let (made, sent) = start(Permission::ResumeCreation, &managed, &t(), &answers).await;
    let made = made.unwrap();
    assert!(!made.made_publication && made.made_slot);
    in_order(&sent, &["CREATE_REPLICATION_SLOT"]);
    assert!(!sent.contains("PUBLICATION \""), "{sent}");
}

#[tokio::test]
async fn a_publication_is_not_made_again_beside_its_slot() {
    let managed = PublicationChoice::Managed;
    let answers = [absent(), same(), state(None)];
    let (made, sent) = start(Permission::ResumeCreation, &managed, &t(), &answers).await;
    assert!(
        matches!(made, Err(CreateError::Server(ServerError::NoPublication(ref name))) if name == NAME),
        "{made:?}"
    );
    only_read(&sent);
}

#[tokio::test]
async fn somebody_elses_object_is_refused_by_the_field_that_differs() {
    let managed = PublicationChoice::Managed;
    let answers = [differs_in("owner")];
    let (made, sent) = start(Permission::ResumeCreation, &managed, &t(), &answers).await;
    let error = made.unwrap_err().to_string();
    assert!(error.contains("its owner differs"), "{error}");
    assert!(error.ends_with("drop or rename it"), "{error}");
    only_read(&sent);

    let answers = [absent(), differs_in("plugin")];
    let (made, sent) = start(Permission::ResumeCreation, &managed, &t(), &answers).await;
    assert!(matches!(
        made,
        Err(CreateError::OtherSlot { slot, field }) if slot == NAME && field == "plugin"
    ));
    only_read(&sent);
}

#[tokio::test]
async fn a_slot_that_another_client_reads_ends_the_start_before_any_change() {
    let managed = PublicationChoice::Managed;
    for permission in [Permission::Existing, Permission::ResumeCreation] {
        let answers = [absent(), same(), state(Some("4711"))];
        let (made, sent) = start(permission, &managed, &t(), &answers).await;
        assert!(matches!(
            made,
            Err(CreateError::Server(ServerError::InUse { slot, pid: 4711 })) if slot == NAME
        ));
        only_read(&sent);
    }
}

#[test]
fn an_error_of_the_start_has_its_class() {
    let error = engine_error(&ConnectorError::from(CreateError::PublicationExists(
        "p".to_owned(),
    )));
    let shown = error.to_string();
    assert!(shown.contains("KRISHIV_POSTGRES_CDC_FAILED"), "{shown}");
    assert!(shown.contains("publication `p` exists already"), "{shown}");
}
