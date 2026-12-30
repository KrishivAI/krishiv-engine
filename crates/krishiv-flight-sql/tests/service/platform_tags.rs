// SPDX-License-Identifier: Apache-2.0
//! Platform tags on Flight SQL (ADR 0075 part C): a ticket keeps the tag of its `GetFlightInfo`.

use super::*;
use arrow_flight::Action;
use arrow_flight::sql::{
    ActionCreatePreparedStatementRequest, ActionCreatePreparedStatementResult, Any,
    CommandPreparedStatementQuery,
};

const TAG_A: Option<&str> = Some("space_id=sp-1");
const TAG_B: Option<&str> = Some("space_id=sp-2");

/// A call of `portal` for `alice`, under `tag`.
fn tagged<T>(message: T, cookie: Option<&str>, tag: Option<&str>) -> Request<T> {
    let mut r = authed(message, PORTAL, cookie);
    let m = r.metadata_mut();
    m.insert("x-krishiv-act-as-user", "alice".parse().expect("header"));
    if let Some(tag) = tag {
        m.insert("x-krishiv-platform-tag", tag.parse().expect("header"));
    }
    r
}

/// `GetFlightInfo` under `tag`: the ticket and the session.
async fn planned(
    h: &mut Harness,
    cookie: Option<&str>,
    sql: &str,
    tag: Option<&str>,
) -> Result<(Ticket, Option<String>), Status> {
    let cmd = CommandStatementQuery {
        query: sql.to_owned(),
        transaction_id: None,
    };
    let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
    let response = h
        .client
        .get_flight_info(tagged(descriptor, cookie, tag))
        .await?;
    let id = set_cookie(response.metadata());
    Ok((ticket(&response.into_inner()), id))
}

/// `DoGet` under `tag`, decoded.
async fn read(
    h: &mut Harness,
    cookie: Option<&str>,
    ticket: Ticket,
    tag: Option<&str>,
) -> Result<Vec<RecordBatch>, Status> {
    let stream = h.client.do_get(tagged(ticket, cookie, tag)).await?;
    let data = stream
        .into_inner()
        .map_err(|s| FlightError::Tonic(Box::new(s)));
    FlightRecordBatchStream::new_from_flight_data(data)
        .try_collect()
        .await
        .map_err(|e| Status::internal(e.to_string()))
}

/// Refused when the caller is authenticated, before Flight SQL has the call: as for the act-as
/// headers, the class is in the message (and `ErrorInfo`), not in Flight SQL's own metadata.
fn assert_denied_at_sign_in(e: &Status) {
    assert_eq!(e.code(), Code::PermissionDenied, "{e:?}");
    assert!(
        e.message()
            .starts_with("[KRISHIV_AUTH_IMPERSONATION_DENIED]"),
        "{e:?}"
    );
}

/// Refused by Flight SQL.
fn assert_denied(e: &Status) {
    assert_eq!(e.code(), Code::PermissionDenied, "{e:?}");
    assert_eq!(
        e.metadata()
            .get("x-krishiv-error-class")
            .and_then(|v| v.to_str().ok()),
        Some("KRISHIV_AUTH_IMPERSONATION_DENIED"),
        "{e:?}"
    );
}

async fn start_tagging(tagging: bool) -> Harness {
    let setup = Setup {
        no_act_as: !tagging,
        ..Setup::default()
    };
    start_with(FlightSqlConfig::default(), setup).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fetch_is_booked_under_the_tag_of_its_flight_info() {
    let mut h = start_tagging(true).await;
    let (t, id) = planned(&mut h, None, "SELECT 'a' AS booked_probe", TAG_A)
        .await
        .expect("info");
    let id = id.expect("a session");
    let cookie = Some(id.as_str());
    // Another tag is refused, and leaves the ticket as it was.
    let refused = read(&mut h, cookie, t.clone(), TAG_B)
        .await
        .expect_err("another tag");
    assert_denied(&refused);
    // The ticket is bound to its owner, so a fetch that names no tag reads it.
    let batches = read(&mut h, cookie, t, None).await.expect("no tag");
    assert_eq!(rows(&batches), 1);
    for (sql, tag) in [
        ("SELECT 'b' AS booked_probe", TAG_B),
        ("SELECT 'c' AS booked_probe", None),
    ] {
        let (t, _) = planned(&mut h, cookie, sql, tag).await.expect("info");
        read(&mut h, cookie, t, tag).await.expect("its own tag");
    }
    // A ticket without a tag is not given one by its fetch.
    let (t, _) = planned(&mut h, cookie, "SELECT 'd'", None)
        .await
        .expect("info");
    let refused = read(&mut h, cookie, t, TAG_A)
        .await
        .expect_err("a tag the ticket has not");
    assert_denied(&refused);

    let (t, _) = planned(
        &mut h,
        cookie,
        "SELECT DISTINCT substr(query_text, 9, 1) AS q, coalesce(platform_tags['space_id'], '-') AS s \
         FROM system.queries WHERE query_text LIKE concat('%booked', '_probe') ORDER BY q",
        None,
    )
    .await
    .expect("info");
    let batches = read(&mut h, cookie, t, None).await.expect("own queries");
    let mut booked = Vec::new();
    for b in &batches {
        for row in 0..b.num_rows() {
            let cell = |c: usize| {
                let column = b.column(c).as_any().downcast_ref::<StringArray>();
                column.expect("a string column").value(row).to_owned()
            };
            booked.push((cell(0), cell(1)));
        }
    }
    let want = [("a", "sp-1"), ("b", "sp-2"), ("c", "-")];
    assert_eq!(
        booked,
        want.map(|(q, s)| (q.to_owned(), s.to_owned())).to_vec()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prepared_run_is_booked_under_its_own_calls_tag() {
    let mut h = start_tagging(true).await;
    let request = ActionCreatePreparedStatementRequest {
        query: "SELECT 'p' AS prepared_probe".to_owned(),
        transaction_id: None,
    };
    let action = Action::new("CreatePreparedStatement", request.as_any().encode_to_vec());
    let response = h
        .client
        .do_action(tagged(action, None, TAG_A))
        .await
        .expect("prepare");
    let id = set_cookie(response.metadata()).expect("a session");
    let cookie = Some(id.as_str());
    let results: Vec<_> = response.into_inner().try_collect().await.expect("result");
    let any = Any::decode(results[0].body.as_ref()).expect("Any");
    let created = any
        .unpack::<ActionCreatePreparedStatementResult>()
        .expect("unpack")
        .expect("a create result");

    let cmd = CommandPreparedStatementQuery {
        prepared_statement_handle: created.prepared_statement_handle,
    };
    let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
    let info = h
        .client
        .get_flight_info(tagged(descriptor, cookie, TAG_B))
        .await
        .expect("execute under another tag")
        .into_inner();
    read(&mut h, cookie, ticket(&info), TAG_B)
        .await
        .expect("rows");

    let (t, _) = planned(
        &mut h,
        cookie,
        "SELECT coalesce(platform_tags['space_id'], '-') AS s FROM system.queries \
         WHERE query_text LIKE concat('%prepared', '_probe') AND state = 'finished'",
        None,
    )
    .await
    .expect("info");
    let batches = read(&mut h, cookie, t, None).await.expect("own queries");
    let booked: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let column = b.column(0).as_any().downcast_ref::<StringArray>();
            let column = column.expect("a string column");
            (0..b.num_rows()).map(|row| column.value(row).to_owned())
        })
        .collect();
    assert_eq!(booked, ["sp-2"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tag_needs_a_user_to_act_for() {
    // A server that takes no act-as headers refuses the tag too.
    let mut h = start_tagging(false).await;
    let refused = planned(&mut h, None, "SELECT 1", TAG_A)
        .await
        .expect_err("no impersonation");
    assert_denied_at_sign_in(&refused);

    let mut h = start_tagging(true).await;
    let cmd = CommandStatementQuery {
        query: "SELECT 1".to_owned(),
        transaction_id: None,
    };
    for token in [PORTAL, OPS] {
        let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
        let mut request = authed(descriptor, token, None);
        request.metadata_mut().insert(
            "x-krishiv-platform-tag",
            "space_id=sp-1".parse().expect("header"),
        );
        let refused = h
            .client
            .get_flight_info(request)
            .await
            .expect_err("no user to act for");
        assert_denied_at_sign_in(&refused);
    }
    let refused = planned(&mut h, None, "SELECT 1", Some("team=red"))
        .await
        .expect_err("not a platform key");
    assert_denied_at_sign_in(&refused);
}
