// SPDX-License-Identifier: Apache-2.0
//! Tests of the start checks, over scripted answers.

use super::super::fake::{
    CAPTURED, DATABASE, DROPS, FORK, Fake, INSTANCES, LAST, at, captured as column, commit,
    instance, int, long, server, string,
};
use super::*;

fn table() -> TableName {
    TableName {
        schema: "dbo".to_owned(),
        name: "t".to_owned(),
    }
}

#[tokio::test]
async fn a_database_without_capture_is_told_how_to_start_it() {
    let mut fake = server(9);
    fake.answer(DATABASE, vec![vec![int(0), int(0)]]);
    let error = last_commit(&mut fake).await.unwrap_err();
    assert_eq!(error, ServerError::CaptureOff);
    assert!(error.to_string().contains("sp_cdc_enable_db"));
    assert_eq!(fake.asked(LAST).len(), 0);
    assert_eq!(
        check_snapshot(&mut fake).await,
        Err(ServerError::NoSnapshot)
    );
}

#[tokio::test]
async fn a_table_without_an_instance_is_told_how_to_start_one() {
    let mut fake = server(9);
    fake.answer(INSTANCES, Vec::new());
    let odd = TableName {
        schema: "dbo".to_owned(),
        name: "it's]".to_owned(),
    };
    let error = instances(&mut fake, &odd).await.unwrap_err().to_string();
    assert!(error.contains("@source_name = N'it''s]'"), "{error}");
    let asked = fake.asked(INSTANCES);
    assert!(matches!(&asked[0][..], [Param::Text(name)] if name == "[dbo].[it's]]]"));
}

#[tokio::test]
async fn an_instance_without_the_order_of_commands_is_refused() {
    let mut fake = server(9);
    let mut old = instance("dbo_t", 1, 1);
    old[5] = int(0);
    fake.answer(INSTANCES, vec![old]);
    assert_eq!(
        instances(&mut fake, &table()).await,
        Err(ServerError::NoCommand("dbo_t".to_owned()))
    );
}

#[tokio::test]
async fn an_unread_type_is_an_error_only_when_it_is_asked_for() {
    let mut fake = server(9);
    fake.answer(
        CAPTURED,
        vec![
            column("id", 1, "int", false, Some("id"), true),
            column("place", 2, "geography", true, None, false),
        ],
    );
    let columns = captured(&mut fake, "dbo_t").await.unwrap();
    assert!(columns[0].readable(&table()).unwrap().key);
    assert_eq!(columns[1].today, None);
    let error = columns[1].readable(&table()).unwrap_err().to_string();
    assert!(error.contains("geography"), "{error}");
}

#[tokio::test]
async fn a_drop_is_counted_once_for_both_instances() {
    let mut fake = server(9);
    let ddl = || vec![string("ALTER TABLE dbo.t DROP COLUMN name"), commit(5)];
    let add = vec![string("ALTER TABLE dbo.t ADD more int"), commit(6)];
    fake.answer(DROPS, vec![ddl(), ddl(), add]);
    assert_eq!(
        drops(&mut fake, &table()).await.unwrap(),
        [("name".to_owned(), at(5))]
    );
}

#[tokio::test]
async fn a_server_that_hides_its_fork_is_read_with_a_warning() {
    let mut fake = quiet();
    fake.refuse(FORK, QueryError::Server(297));
    assert_eq!(super::fork(&mut fake).await.unwrap(), Fork::UNKNOWN);
    assert_eq!(
        warnings(&mut fake, &table(), None).await.unwrap(),
        [ServerWarning::NoFork]
    );
    fake.refuse(FORK, QueryError::Timeout);
    assert_eq!(super::fork(&mut fake).await, Err(QueryError::Timeout));
}

fn quiet() -> Fake {
    let fake = server(9);
    fake.answer("s.column_id >", Vec::new())
        .answer("DATEDIFF_BIG", vec![vec![long(10)]])
        .answer("msdb.dbo.cdc_jobs", vec![vec![long(4320)]]);
    fake
}

#[tokio::test]
async fn it_warns_of_what_will_be_lost() {
    let mut fake = quiet();
    let warn = async |fake: &mut Fake| warnings(fake, &table(), Some(at(3))).await.unwrap();
    assert_eq!(warn(&mut fake).await, []);

    fake.answer("s.column_id >", vec![vec![string("more")]]);
    let warned = warn(&mut fake).await;
    let [warning] = &warned[..] else {
        panic!("{warned:?}")
    };
    let text = warning.to_string();
    assert!(text.contains("(more)"), "{text}");
    assert!(text.contains("@capture_instance = N'dbo_t_v2'"), "{text}");

    // A day and a half is half of the three days that the server keeps.
    fake.answer("s.column_id >", Vec::new());
    fake.answer("DATEDIFF_BIG", vec![vec![long(36 * 60 * 60)]]);
    let age = Duration::from_secs(36 * 60 * 60);
    let retention = ServerWarning::Retention {
        table: table(),
        age,
        kept: DEFAULT_RETENTION,
    };
    let expected = [ServerWarning::Idle(age), retention];
    assert_eq!(warn(&mut fake).await, expected);

    // Without the right to read the setting, the default counts.
    fake.refuse("msdb.dbo.cdc_jobs", QueryError::Server(229));
    fake.refuse("cdc.cdc_jobs", QueryError::Server(208));
    assert_eq!(warn(&mut fake).await, expected);
}

#[tokio::test]
async fn a_new_instance_is_given_a_name_that_is_free() {
    let mut fake = quiet();
    fake.answer(INSTANCES, vec![instance("dbo_t_v2", 1, 1)])
        .answer("s.column_id >", vec![vec![string("more")]]);
    let warned = warnings(&mut fake, &table(), Some(at(3))).await.unwrap();
    let text = warned[0].to_string();
    assert!(text.contains("@capture_instance = N'dbo_t_v3'"), "{text}");
}
