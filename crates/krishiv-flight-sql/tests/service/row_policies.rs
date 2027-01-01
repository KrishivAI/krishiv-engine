// SPDX-License-Identifier: Apache-2.0
//! E14 (design `0.3.3-E14-row-filters-masks.md`): a row filter and a column mask hold for
//! statements sent over Flight SQL, and only for the principal they were answered for.

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::RowColumnPolicy;
use krishiv_session::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, Privilege, Securable,
};

use super::*;

/// `ops` may do anything; `other` reads every table through `a > 1` with `b` masked as 0.
struct OtherFiltered;

fn parsed(text: &str) -> Arc<krishiv_plan::Expr> {
    krishiv_sql::parse_and_lower_named_expression(
        text,
        &krishiv_sql::ParserOptions::default(),
        krishiv_plan::SourceId(0),
    )
    .expect("an expression")
}

impl AccessPolicy for OtherFiltered {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let filtered = principal.name != "ops"
            && privilege == Privilege::Select
            && matches!(securable, Securable::Table(_));
        Box::pin(std::future::ready(Ok(if filtered {
            AccessDecision::AllowWith(RowColumnPolicy {
                row_filter: Some(parsed("a > 1")),
                column_masks: [("b".to_owned(), parsed("b * 0"))].into(),
            })
        } else {
            AccessDecision::Allow
        })))
    }
}

/// Runs `sql` in a session of its own and fetches its rows.
async fn run(h: &mut Harness, token: &str, sql: &str) -> Result<Vec<RecordBatch>, Status> {
    let (i, cookie) = info(h, token, None, sql).await?;
    fetch(h, token, cookie.as_deref(), ticket(&i)).await
}

fn ints(batches: &[RecordBatch], column: usize) -> Vec<i32> {
    batches
        .iter()
        .flat_map(|b| {
            b.column(column)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("an INT column")
                .values()
                .to_vec()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_filtered_principal_reads_through_the_policy_over_flight_sql() {
    let wh = tempfile::tempdir().expect("tempdir");
    let rt = krishiv_session::EngineRuntime::builder()
        .config(
            "spark.sql.warehouse.dir",
            wh.path().join("wh").to_str().expect("utf-8 path"),
        )
        .build()
        .expect("runtime");
    let mut h = start_with(
        FlightSqlConfig::default(),
        Setup {
            factory: Some(Box::new(move |caller, _transport, _| {
                Session::builder()
                    .runtime(Arc::clone(&rt))
                    .principal(caller.principal.clone())
                    .access_policy(Arc::new(OtherFiltered) as Arc<dyn AccessPolicy>)
                    .build()
            })),
            ..Setup::default()
        },
    )
    .await;
    for sql in [
        "CREATE TABLE default.t (a INT, b INT) USING parquet",
        "INSERT INTO default.t VALUES (1, 10), (2, 20), (3, 30)",
    ] {
        run(&mut h, OPS, sql).await.expect(sql);
    }
    #[cfg(feature = "delta")]
    {
        // A subscription cannot apply a row filter or a column mask, so it is refused.
        let feed = "CREATE TABLE default.feed (a INT, b INT) USING delta \
                    TBLPROPERTIES (delta.enableChangeDataFeed = true)";
        run(&mut h, OPS, feed).await.expect(feed);
        let request = authed(
            futures::stream::iter([super::subscribe::subscribe_to("default.feed".to_owned())]),
            OTHER,
            None,
        );
        let e = h.client.do_exchange(request).await.expect_err("filtered");
        assert!(e.message().contains("UNSUPPORTED_FEATURE"), "{e:?}");
    }
    let read = "SELECT a, b FROM default.t ORDER BY a";
    // In either order: neither principal is served the other's rows.
    for _ in 0..2 {
        let all = run(&mut h, OPS, read).await.expect("ops reads");
        assert_eq!(
            (ints(&all, 0), ints(&all, 1)),
            (vec![1, 2, 3], vec![10, 20, 30])
        );
        let seen = run(&mut h, OTHER, read).await.expect("other reads");
        assert_eq!((ints(&seen, 0), ints(&seen, 1)), (vec![2, 3], vec![0, 0]));
    }
    // A filtered reader writes nothing.
    let e = run(&mut h, OTHER, "INSERT INTO default.t VALUES (9, 90)")
        .await
        .expect_err("a filtered reader writes");
    assert_eq!(e.code(), Code::PermissionDenied, "{e:?}");
    let all = run(&mut h, OPS, read).await.expect("ops reads");
    assert_eq!(ints(&all, 0), [1, 2, 3]);
}
