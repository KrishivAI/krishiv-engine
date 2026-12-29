// SPDX-License-Identifier: Apache-2.0
//! `krishiv.auth.principals.<name>.impersonationDataOnly` over Flight SQL: a session a service
//! opens for a user reads data, but `Manage` and `Monitor` are refused in it whatever the user's
//! role gives, in a session of one call and in a cookie session, by `GetFlightInfo` and by `DoPut`.

use arrow_flight::sql::CommandStatementUpdate;
use krishiv_connect_server::auth::{ACT_AS_GROUPS, ACT_AS_USER};

use super::updates::put_of;
use super::*;

const DATA_ONLY: &str = "KRISHIV_IMPERSONATION_DATA_ONLY";
const PRINCIPALS: &str = "SELECT DISTINCT principal FROM system.queries ORDER BY principal";
/// A setting only an administrator may change: `Manage` on the cluster.
const ADMIN_SET: &str = "SET krishiv.exec.targetPartitionBytes = 64m";

fn class_of(e: &Status) -> &str {
    e.metadata()
        .get("x-krishiv-error-class")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
}

/// [`authed`] as `portal`, for `alice` of the group `analysts` when `for_alice`.
fn asked<T>(message: T, cookie: Option<&str>, for_alice: bool) -> Request<T> {
    let mut r = authed(message, PORTAL, cookie);
    if for_alice {
        r.metadata_mut()
            .insert(ACT_AS_USER, "alice".parse().expect("header"));
        r.metadata_mut()
            .insert(ACT_AS_GROUPS, "analysts".parse().expect("header"));
    }
    r
}

/// `GetFlightInfo(CommandStatementQuery{sql})`: the info and the session id set.
async fn statement(
    h: &mut Harness,
    cookie: Option<&str>,
    for_alice: bool,
    sql: &str,
) -> Result<(FlightInfo, Option<String>), Status> {
    let cmd = CommandStatementQuery {
        query: sql.to_owned(),
        transaction_id: None,
    };
    let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
    let response = h
        .client
        .get_flight_info(asked(descriptor, cookie, for_alice))
        .await?;
    let id = set_cookie(response.metadata());
    Ok((response.into_inner(), id))
}

/// `DoPut(CommandStatementUpdate{sql})` for `alice`.
async fn update(h: &mut Harness, cookie: Option<&str>, sql: &str) -> Result<(), Status> {
    let cmd = CommandStatementUpdate {
        query: sql.to_owned(),
        transaction_id: None,
    };
    let request = asked(futures::stream::iter([put_of(&cmd)]), cookie, true);
    let response = h.client.do_put(request).await?;
    response.into_inner().try_collect::<Vec<_>>().await?;
    Ok(())
}

/// The principals whose queries the session sees, and the session's id.
async fn principals(
    h: &mut Harness,
    cookie: Option<&str>,
    for_alice: bool,
) -> (Vec<String>, String) {
    let (info, id) = statement(h, cookie, for_alice, PRINCIPALS)
        .await
        .expect("system.queries");
    let id = id
        .or_else(|| cookie.map(str::to_owned))
        .expect("a session cookie");
    let stream = h
        .client
        .do_get(asked(ticket(&info), Some(&id), for_alice))
        .await
        .expect("fetch")
        .into_inner()
        .map_err(|s| FlightError::Tonic(Box::new(s)));
    let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(stream)
        .try_collect()
        .await
        .expect("batches");
    let mut names = Vec::new();
    for b in &batches {
        let column = b
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string column");
        names.extend(column.iter().flatten().map(str::to_owned));
    }
    (names, id)
}

/// A query of `ops`, run to its end, so `system.queries` has a row of someone else.
async fn someone_elses_query(h: &mut Harness) {
    let (q, cookie) = info(h, OPS, None, "SELECT 1").await.expect("ops");
    fetch(h, OPS, cookie.as_deref(), ticket(&q))
        .await
        .expect("ops fetch");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_data_only_session_reads_data_but_neither_manages_nor_watches_others() {
    let mut h = start_with(
        FlightSqlConfig::default(),
        Setup {
            auth: &[(
                "krishiv.auth.principals.portal.impersonationDataOnly",
                "true",
            )],
            ..Setup::default()
        },
    )
    .await;
    someone_elses_query(&mut h).await;
    // Her groups make her an operator, but without `Monitor` she sees no row of `ops`.
    let (seen, cookie) = principals(&mut h, None, true).await;
    assert!(!seen.contains(&"ops".to_owned()), "{seen:?}");
    for at in [None, Some(cookie.as_str())] {
        let e = statement(&mut h, at, true, ADMIN_SET)
            .await
            .expect_err("GetFlightInfo");
        assert_eq!(class_of(&e), DATA_ONLY, "{at:?}: {e:?}");
        let e = update(&mut h, at, ADMIN_SET).await.expect_err("DoPut");
        assert_eq!(class_of(&e), DATA_ONLY, "{at:?}: {e:?}");
    }
    // The cookie session is still served, and still data-only.
    let (seen, _) = principals(&mut h, Some(&cookie), true).await;
    assert_eq!(seen, ["alice"]);
    // The service's own session keeps its role.
    let (seen, own) = principals(&mut h, None, false).await;
    assert!(seen.contains(&"ops".to_owned()), "{seen:?}");
    statement(&mut h, Some(&own), false, ADMIN_SET)
        .await
        .expect("portal is an admin");
}

/// The other side of the test above: without the setting she has what her role gives.
#[tokio::test(flavor = "multi_thread")]
async fn without_the_setting_the_users_role_decides() {
    let mut h = start(FlightSqlConfig::default()).await;
    someone_elses_query(&mut h).await;
    let (seen, cookie) = principals(&mut h, None, true).await;
    assert!(seen.contains(&"ops".to_owned()), "{seen:?}");
    let e = statement(&mut h, Some(&cookie), true, ADMIN_SET)
        .await
        .expect_err("an operator does not manage");
    assert_eq!(class_of(&e), "KRISHIV_INSUFFICIENT_PERMISSIONS", "{e:?}");
}
