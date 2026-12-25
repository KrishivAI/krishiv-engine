// SPDX-License-Identifier: Apache-2.0
//! The platform tags of a request (ADR 0075 part C): every record of the queries it runs carries them,
//! apart from the session's own tags, and nothing that outlives the request keeps them.
#![cfg(test)]

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use futures::executor::block_on;
use krishiv_session::auth::PlatformTags;
use krishiv_session::events::{EngineEvent, EventSink, QueryEvent, QueryEventKind};
use krishiv_session::{EngineRuntime, QueryOptions, Session, SqlQuery};

#[derive(Default)]
struct Collect(Mutex<Vec<QueryEvent>>);

impl EventSink for Collect {
    fn name(&self) -> &str {
        "collect"
    }

    fn deliver(&self, batch: &[Arc<EngineEvent>]) {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        all.extend(batch.iter().filter_map(|e| match &**e {
            EngineEvent::Query(q) => Some(q.clone()),
            _ => None,
        }));
    }
}

impl Collect {
    /// The events so far, once `n` queries ended.
    fn after(&self, n: usize) -> Vec<QueryEvent> {
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            let all = self.0.lock().unwrap().clone();
            let ended = all
                .iter()
                .filter(|e| matches!(e.kind, QueryEventKind::Finished(_)))
                .count();
            if ended >= n {
                return all;
            }
            assert!(Instant::now() < until, "{ended} of {n} ended: {all:?}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

fn start() -> (Session, Arc<Collect>) {
    let sink = Arc::new(Collect::default());
    let rt = EngineRuntime::builder()
        .event_sink(Arc::clone(&sink) as Arc<dyn EventSink>)
        .build()
        .unwrap();
    (Session::builder().runtime(rt).build().unwrap(), sink)
}

fn space(id: &str) -> QueryOptions {
    QueryOptions::new().platform_tags(PlatformTags::space(id).unwrap())
}

fn run(s: &Session, sql: &str, options: QueryOptions) {
    let SqlQuery::Query(df) = block_on(s.sql_query_with(sql, options)).unwrap() else {
        panic!("not a query: {sql}");
    };
    block_on(df.collect()).unwrap();
}

/// The space of each query whose text holds `marker`, oldest first; `-` for one that has none.
fn spaces(s: &Session, marker: &str) -> Vec<String> {
    // The probe spells the marker in two halves, so that it does not find itself.
    let (a, b) = marker.split_at(3);
    let sql = format!(
        "SELECT coalesce(platform_tags['space_id'], '-') AS space FROM system.queries \
         WHERE query_text LIKE concat('%{a}', '{b}%') ORDER BY submitted_at"
    );
    let batches = block_on(block_on(s.sql(&sql)).unwrap().collect()).unwrap();
    batches
        .iter()
        .flat_map(|b| {
            let c = b.column(0);
            let c = arrow_cast::cast(c, &arrow_schema::DataType::Utf8).unwrap();
            let c = c
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap()
                .clone();
            c.iter()
                .map(|v| v.unwrap_or("null").to_owned())
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn a_tagged_query_is_booked_in_the_table_the_events_and_the_usage_record() {
    let (s, sink) = start();
    s.set_tag("team", "red").unwrap();
    run(&s, "SELECT 1 AS booked_one", space("sp-1"));
    let events = sink.after(1);
    for e in &events {
        assert_eq!(
            e.query.platform_tags.get("space_id").map(String::as_str),
            Some("sp-1"),
            "{e:?}"
        );
        // Never among the tags that the session sets itself.
        assert!(
            e.query
                .tags
                .iter()
                .all(|t| !format!("{t:?}").contains("sp-1")),
            "{e:?}"
        );
    }
    let QueryEventKind::Finished(f) = &events.last().unwrap().kind else {
        panic!("{events:?}");
    };
    assert_eq!(
        f.usage.platform_tags.get("space_id").map(String::as_str),
        Some("sp-1")
    );
    assert_eq!(spaces(&s, "booked_one"), ["sp-1"]);
}

/// The tag is the request's: the next one of the same session is not booked under it.
#[test]
fn a_tag_does_not_outlive_its_request() {
    let (s, sink) = start();
    run(&s, "SELECT 1 AS short_lived", space("sp-1"));
    run(&s, "SELECT 2 AS short_lived", QueryOptions::new());
    run(&s, "SELECT 3 AS short_lived", space("sp-2"));
    assert_eq!(spaces(&s, "short_lived"), ["sp-1", "-", "sp-2"]);
    let untagged = sink
        .after(3)
        .into_iter()
        .filter(|e| e.query.platform_tags.is_empty())
        .count();
    assert!(untagged >= 2, "{untagged}");
}

#[test]
fn a_refused_statement_is_booked_too() {
    let (s, sink) = start();
    assert!(block_on(s.sql_query_with("SELECT * FROM no_such_refused_t", space("sp-1"))).is_err());
    let events = sink.after(1);
    assert!(
        events.iter().all(|e| e.query.platform_tags.len() == 1),
        "{events:?}"
    );
    assert_eq!(spaces(&s, "refused_t"), ["sp-1"]);
}

/// An answer from the result cache is booked under the tag of the request that got it.
#[test]
fn a_cached_answer_is_booked_under_its_own_tag() {
    let (s, sink) = start();
    s.conf().set("krishiv.resultCache.enabled", "true").unwrap();
    let sql = "SELECT 40 + 2 AS cached_answer";
    run(&s, sql, space("sp-1"));
    run(&s, sql, space("sp-2"));
    let hits: Vec<_> = sink
        .after(2)
        .into_iter()
        .filter_map(|e| match e.kind {
            QueryEventKind::Finished(f) => Some((
                f.result_cache_hit,
                f.usage.platform_tags.get("space_id").cloned(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        hits,
        [
            (false, Some("sp-1".to_owned())),
            (true, Some("sp-2".to_owned()))
        ]
    );
}

/// The statement that `EXECUTE IMMEDIATE` runs is the request's work.
#[test]
fn a_nested_statement_inherits_the_tag() {
    let (s, _sink) = start();
    run(
        &s,
        "EXECUTE IMMEDIATE 'SELECT 7 AS nested_probe'",
        space("sp-1"),
    );
    let booked = spaces(&s, "nested_probe");
    assert!(!booked.is_empty());
    assert!(booked.iter().all(|t| t == "sp-1"), "{booked:?}");
}

/// The run of an eager checkpoint is the request's; queries over the rows it kept are not.
#[test]
fn a_checkpoint_does_not_keep_the_tag() {
    let (s, _sink) = start();
    for eager in [true, false] {
        let SqlQuery::Query(df) =
            block_on(s.sql_query_with("SELECT id FROM range(0, 5)", space("sp-1"))).unwrap()
        else {
            panic!("not a query");
        };
        let kept = block_on(df.local_checkpoint(eager, None)).unwrap();
        block_on(kept.create_or_replace_temp_view("kept")).unwrap();
        run(
            &s,
            &format!("SELECT count(*) AS after_checkpoint_{eager} FROM kept"),
            QueryOptions::new(),
        );
        assert_eq!(spaces(&s, &format!("after_checkpoint_{eager}")), ["-"]);
    }
}

#[test]
fn a_session_cannot_set_a_reserved_tag_itself() {
    let (s, _sink) = start();
    for name in [
        "krishiv.platform.space_id",
        "KRISHIV.Platform.space_id",
        "krishiv.platform.x",
    ] {
        assert!(s.set_tag(name, "sp-1").is_err(), "{name}");
        let e = s.conf().set(name, "sp-1").unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "CANNOT_MODIFY_STATIC_CONFIG",
            "{name}"
        );
    }
    let e = s
        .conf()
        .set("krishiv.platform.accessCheck.url", "https://example.com")
        .unwrap_err();
    assert_eq!(e.error_class().name(), "CANNOT_MODIFY_STATIC_CONFIG");
}

#[test]
fn distinct_spaces_of_tagged_and_untagged_queries() {
    let (s, _sink) = start();
    run(&s, "SELECT 'a' AS booked_probe", space("sp-1"));
    run(&s, "SELECT 'b' AS booked_probe", space("sp-2"));
    run(&s, "SELECT 'c' AS booked_probe", QueryOptions::new());
    let sql = "SELECT DISTINCT substr(query_text, 9, 1) AS q, \
               coalesce(platform_tags['space_id'], '-') AS s FROM system.queries \
               WHERE query_text LIKE concat('%booked', '_probe') ORDER BY q";
    let batches = block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    let mut rows = Vec::new();
    for b in &batches {
        let cells =
            [0, 1].map(|c| arrow_cast::cast(b.column(c), &arrow_schema::DataType::Utf8).unwrap());
        let [q, s] = cells.each_ref().map(|c| {
            c.as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap()
        });
        rows.extend((0..b.num_rows()).map(|i| format!("{} {}", q.value(i), s.value(i))));
    }
    assert_eq!(rows, ["a sp-1", "b sp-2", "c -"]);
}
