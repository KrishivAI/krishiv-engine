// SPDX-License-Identifier: Apache-2.0
//! Tests of the OpenLineage mapping and settings. Every mapped event is checked against the vendored
//! OpenLineage schemas (`tests/fixtures/openlineage/`).

use super::super::tests::usage;
use super::super::{COMMITTED, DEDUPLICATED, FinishedEvent, SCHEMA_VERSION};
use super::*;

const SCHEMAS: [&str; 6] = [
    include_str!("../../../tests/fixtures/openlineage/OpenLineage.json"),
    include_str!("../../../tests/fixtures/openlineage/DatasetVersionDatasetFacet.json"),
    include_str!("../../../tests/fixtures/openlineage/ErrorMessageRunFacet.json"),
    include_str!("../../../tests/fixtures/openlineage/JobTypeJobFacet.json"),
    include_str!("../../../tests/fixtures/openlineage/ProcessingEngineRunFacet.json"),
    include_str!("../../../tests/fixtures/openlineage/SymlinksDatasetFacet.json"),
];

/// The part of JSON Schema the OpenLineage documents use.
struct Schemas(Vec<Value>);

impl Schemas {
    fn new() -> Self {
        Self(
            SCHEMAS
                .iter()
                .map(|s| serde_json::from_str(s).unwrap())
                .collect(),
        )
    }

    /// The document and the schema `reference` names, seen from the document `base`.
    fn find<'a>(&'a self, base: &'a Value, reference: &str) -> (&'a Value, &'a Value) {
        let (id, pointer) = reference.split_once('#').unwrap_or((reference, ""));
        let doc = if id.is_empty() {
            base
        } else {
            self.0
                .iter()
                .find(|d| d["$id"] == id)
                .unwrap_or_else(|| panic!("no schema {id}"))
        };
        let schema = doc
            .pointer(pointer)
            .unwrap_or_else(|| panic!("no {reference}"));
        (doc, schema)
    }

    fn check(&self, base: &Value, schema: &Value, v: &Value, at: &str) {
        if let Some(r) = schema["$ref"].as_str() {
            let (base, schema) = self.find(base, r);
            self.check(base, schema, v, at);
        }
        for s in schema["allOf"].as_array().into_iter().flatten() {
            self.check(base, s, v, at);
        }
        if let Some(t) = schema["type"].as_str() {
            let ok = match t {
                "object" => v.is_object(),
                "array" => v.is_array(),
                "string" => v.is_string(),
                "integer" => v.is_i64(),
                "number" => v.is_number(),
                "boolean" => v.is_boolean(),
                other => panic!("type {other}"),
            };
            assert!(ok, "{at} is not a {t}: {v}");
        }
        if let Some(allowed) = schema["enum"].as_array() {
            assert!(allowed.contains(v), "{at}: {v}");
        }
        match schema["format"].as_str() {
            Some("uuid") => assert_eq!(v.as_str().unwrap().len(), 36, "{at}"),
            Some("date-time") => assert!(v.as_str().unwrap().ends_with('Z'), "{at}"),
            Some("uri") => assert!(v.as_str().unwrap().contains("://"), "{at}"),
            _ => {}
        }
        for name in schema["required"].as_array().into_iter().flatten() {
            assert!(!v[name.as_str().unwrap()].is_null(), "{at} has no {name}");
        }
        for (i, item) in v.as_array().into_iter().flatten().enumerate() {
            self.check(base, &schema["items"], item, &format!("{at}[{i}]"));
        }
        for (name, member) in v.as_object().into_iter().flatten() {
            let of = match &schema["properties"][name] {
                Value::Null => &schema["additionalProperties"],
                s => s,
            };
            self.check(base, of, member, &format!("{at}.{name}"));
        }
    }

    /// Checks the event, then each facet against the schema it names.
    fn check_event(&self, event: &Value) {
        let mut parts = vec![(event, event["schemaURL"].as_str().unwrap())];
        let sets = ["inputs", "outputs"]
            .iter()
            .flat_map(|k| event[*k].as_array().unwrap())
            .chain([&event["run"], &event["job"]]);
        for facet in sets.flat_map(|s| s["facets"].as_object().unwrap().values()) {
            parts.push((facet, facet["_schemaURL"].as_str().unwrap()));
        }
        for (part, url) in parts {
            let (doc, schema) = self.find(&Value::Null, url);
            self.check(doc, schema, part, url);
        }
    }
}

fn table(name: &str, location: &str) -> SecurableRef {
    SecurableRef {
        kind: "table".into(),
        name: format!("`lake`.`db`.`{name}`"),
        privilege: "SELECT".into(),
        columns: vec!["secret_column".into()],
        catalog: Some("Lake".into()),
        schema: Some("db".into()),
        table: Some(name.into()),
        format: Some("iceberg".into()),
        table_uuid: Some(format!("uuid-{name}")),
        snapshot_id: Some("42".into()),
        reference: None,
        outcome: None,
        location: Some(location.into()),
    }
}

fn written(name: &str, outcome: Option<&str>) -> SecurableRef {
    SecurableRef {
        privilege: "MODIFY".into(),
        outcome: outcome.map(Into::into),
        ..table(name, &format!("s3://lake/db/{name}"))
    }
}

fn path(p: &str) -> SecurableRef {
    SecurableRef {
        kind: "path".into(),
        name: format!("'{p}'"),
        catalog: None,
        schema: None,
        table: None,
        format: None,
        table_uuid: None,
        snapshot_id: None,
        location: None,
        ..table("x", "")
    }
}

fn view(name: &str) -> SecurableRef {
    SecurableRef {
        kind: "view".into(),
        ..SecurableRef {
            location: None,
            table_uuid: None,
            snapshot_id: None,
            ..table(name, "")
        }
    }
}

fn query(kind: QueryEventKind) -> QueryEvent {
    QueryEvent {
        version: SCHEMA_VERSION,
        seq: 1,
        emitted_at_ms: 0,
        query: QueryRef {
            query_id: "0193f5a0-0000-7000-8000-000000000002".into(),
            session_id: "0193f5a0-0000-7000-8000-000000000001".into(),
            principal: "someone@example.com".into(),
            delegated_by: Some("platform-sp".into()),
            actor: Some("agent-7".into()),
            acting_app: None,
            compute_id: "c".into(),
            trace_id: None,
            client_trace_id: None,
            client_span_id: None,
            tags: Vec::new(),
            platform_tags: Default::default(),
            stage_id: None,
            task_id: None,
            attempt: None,
            worker_id: None,
            owner: "someone@example.com".into(),
        },
        kind,
    }
}

fn finished(state: &str, reads: Vec<SecurableRef>, writes: Vec<SecurableRef>) -> QueryEvent {
    let mut usage = usage(1);
    usage.window_start_ms = 1_798_167_600_123;
    usage.window_end_ms = 1_798_167_601_000;
    query(QueryEventKind::Finished(Box::new(FinishedEvent {
        state: state.into(),
        usage,
        error_class: (state != "finished").then(|| "DIVIDE_BY_ZERO".into()),
        statement_class: None,
        reads,
        writes,
        result_cache_hit: false,
        plan_shape: None,
        refused: false,
    })))
}

fn cancelled(started: bool) -> QueryEvent {
    query(QueryEventKind::Cancelled {
        reason: Some("timeout".into()),
        usage: usage(1),
        reads: vec![table("a", "s3://lake/db/a")],
        writes: vec![written("b", None)],
        started,
    })
}

fn mapper() -> Mapper {
    let lake = CatalogName::new("https://u:pw@cat.example/api?token=x", Some("/wh/")).unwrap();
    Mapper {
        namespace: "prod".into(),
        catalogs: BTreeMap::from([("lake".into(), lake)]),
    }
}

/// The two events of `event`'s run, both valid.
fn run(event: &QueryEvent) -> Option<[Value; 2]> {
    let run = mapper().run(event)?;
    let schemas = Schemas::new();
    for e in &run {
        schemas.check_event(e);
        let text = e.to_string();
        for private in [
            "someone",
            "platform-sp",
            "agent-7",
            "secret_column",
            "pw",
            "token",
        ] {
            assert!(!text.contains(private), "{private} in {text}");
        }
    }
    Some(run)
}

fn names(event: &Value, key: &str) -> Vec<String> {
    event[key]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| {
            let part = |k: &str| d[k].as_str().unwrap().to_owned();
            format!("{} {}", part("namespace"), part("name"))
        })
        .collect()
}

#[test]
fn a_finished_query_is_a_start_and_a_complete() {
    let event = finished(
        "finished",
        vec![table("a", "s3a://lake/db/a/")],
        vec![written("b", Some(COMMITTED))],
    );
    let [start, end] = run(&event).unwrap();
    let facet = |name: &str, body: Value| super::facet(name, body);
    let dataset = |name: &str| {
        json!({
            "namespace": "s3://lake",
            "name": format!("db/{name}"),
            "facets": {
                "symlinks": facet("1-0-1/SymlinksDatasetFacet", json!({"identifiers": [{
                    "namespace": "https://cat.example/api", "name": format!("db.{name}"), "type": "TABLE",
                }]})),
                "version": facet("1-0-1/DatasetVersionDatasetFacet", json!({"datasetVersion": "42"})),
            },
        })
    };
    let expected = |kind: &str, time: &str, outputs: Value| {
        json!({
            "eventType": kind,
            "eventTime": time,
            "producer": PRODUCER,
            "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
            "run": {
                "runId": "74996136-5c7c-56cc-8025-f81559163384",
                "facets": {"processing_engine": facet(
                    "1-1-1/ProcessingEngineRunFacet",
                    json!({"name": "krishiv", "version": env!("CARGO_PKG_VERSION")}),
                )},
            },
            "job": {
                "namespace": "prod",
                "name": "adhoc",
                "facets": {"jobType": facet(
                    "2-0-4/JobTypeJobFacet",
                    json!({"processingType": "BATCH", "integration": "KRISHIV", "jobType": "QUERY"}),
                )},
            },
            "inputs": [dataset("a")],
            "outputs": outputs,
        })
    };
    assert_eq!(
        start,
        expected("START", "2026-12-25T03:00:00.123Z", json!([]))
    );
    assert_eq!(
        end,
        expected(
            "COMPLETE",
            "2026-12-25T03:00:01.000Z",
            json!([dataset("b")])
        )
    );
}

#[test]
fn a_failed_or_cancelled_query_has_no_output() {
    let event = finished(
        "failed",
        vec![table("a", "s3://lake/db/a")],
        vec![written("b", Some(PENDING))],
    );
    let [start, end] = run(&event).unwrap();
    assert_eq!(start["eventType"], "START");
    assert!(start["run"]["facets"]["errorMessage"].is_null());
    assert_eq!(end["eventType"], "FAIL");
    assert_eq!(
        end["run"]["facets"]["errorMessage"]["message"],
        "DIVIDE_BY_ZERO"
    );
    assert_eq!(names(&end, "inputs"), ["s3://lake db/a"]);
    assert!(names(&end, "outputs").is_empty());

    let [_, end] = run(&cancelled(true)).unwrap();
    assert_eq!(end["eventType"], "ABORT");
    assert_eq!(names(&end, "inputs"), ["s3://lake db/a"]);
    assert!(names(&end, "outputs").is_empty());
}

#[test]
fn what_says_nothing_of_lineage_is_not_sent() {
    let a = || vec![table("a", "s3://lake/db/a")];
    assert_eq!(run(&cancelled(false)), None);
    assert_eq!(run(&finished("denied", a(), Vec::new())), None);
    assert_eq!(run(&finished("finished", Vec::new(), Vec::new())), None);
    let mut refused = finished("failed", a(), Vec::new());
    if let QueryEventKind::Finished(f) = &mut refused.kind {
        f.refused = true;
    }
    assert_eq!(run(&refused), None);
    let function = SecurableRef {
        kind: "function".into(),
        ..table("f", "s3://lake/f")
    };
    assert_eq!(run(&finished("finished", vec![function], Vec::new())), None);
    let submitted = QueryEventKind::Submitted {
        statement_class: None,
        text: None,
    };
    // The files are not committed yet: a second event says how that ended.
    let pending = vec![written("b", Some(PENDING))];
    assert_eq!(run(&finished("finished", a(), pending)), None);
    assert_eq!(run(&query(submitted)), None);
}

#[test]
fn an_output_is_a_table_the_query_wrote() {
    let outputs = |writes| {
        let [_, end] = run(&finished("finished", Vec::new(), writes)).unwrap();
        names(&end, "outputs")
    };
    for outcome in [None, Some(COMMITTED), Some(DEDUPLICATED)] {
        assert_eq!(outputs(vec![written("b", outcome)]), ["s3://lake db/b"]);
    }
    assert!(outputs(vec![written("b", Some(SKIPPED))]).is_empty());
    let dropped = || SecurableRef {
        privilege: "DROP".into(),
        ..written("b", None)
    };
    assert!(outputs(vec![dropped()]).is_empty());
    // CREATE OR REPLACE drops and creates.
    let replaced = vec![dropped(), written("b", None)];
    assert_eq!(outputs(replaced), ["s3://lake db/b"]);
    // Two privileges, or one table under two names, is one output.
    let renamed = SecurableRef {
        table_uuid: Some("uuid-b".into()),
        ..written("c", None)
    };
    assert_eq!(
        outputs(vec![written("b", None), written("b", None), renamed]),
        ["s3://lake db/b"]
    );
}

#[test]
fn a_table_read_at_two_versions_has_none() {
    let other = SecurableRef {
        snapshot_id: Some("41".into()),
        ..table("a", "s3://lake/db/a")
    };
    let reads = vec![table("a", "s3://lake/db/a"), other];
    let [_, end] = run(&finished("finished", reads, Vec::new())).unwrap();
    assert_eq!(names(&end, "inputs"), ["s3://lake db/a"]);
    assert!(end["inputs"][0]["facets"]["version"].is_null());
}

#[test]
fn a_dataset_is_named_by_its_location_or_left_out() {
    let inputs = |r| {
        let [_, end] = run(&finished("finished", vec![r], Vec::new())).unwrap();
        names(&end, "inputs")
    };
    assert_eq!(inputs(view("v")), ["https://cat.example/api wh/db.v"]);
    assert_eq!(inputs(path("s3a://in/day=*/x")), ["s3://in /"]);
    assert_eq!(inputs(path("/data/in.csv")), ["file /data/in.csv"]);
    let elsewhere = |r| SecurableRef {
        catalog: Some("spark_catalog".into()),
        ..r
    };
    // No declared catalog: a table keeps its location's name, a view has none.
    let table_of = elsewhere(table("a", "/wh/a"));
    assert_eq!(inputs(table_of), ["file /wh/a"]);
    let nameless = SecurableRef {
        location: None,
        ..table("a", "")
    };
    for r in [elsewhere(view("v")), nameless, path("relative/x")] {
        assert!(inputs(r).is_empty());
    }
}

#[test]
fn a_job_is_named_by_its_tags() {
    let name = |tags: &[(&str, &str)]| {
        let mut e = finished("finished", Vec::new(), Vec::new());
        e.query.tags = tags
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        job_name(&e.query)
    };
    assert_eq!(name(&[]), "adhoc");
    assert_eq!(name(&[(JOB_TAG, "nightly")]), "nightly");
    assert_eq!(name(&[("krishiv.lineage.job=load", "")]), "load");
    // A request's tag is nearer than its session's.
    let both = [(JOB_TAG, "nightly"), ("krishiv.lineage.job=load", "")];
    assert_eq!(name(&both), "load");
    assert_eq!(
        name(&[("pipeline_id", "p1"), ("flow", "orders")]),
        "p1.orders"
    );
    assert_eq!(name(&[("pipeline_id", "p1")]), "adhoc");
    assert_eq!(name(&[(JOB_TAG, " ")]), "adhoc");
}

#[test]
fn a_time_is_written_in_utc() {
    for (ms, text) in [
        (0, "1970-01-01T00:00:00.000Z"),
        (-1, "1969-12-31T23:59:59.999Z"),
        (951_782_400_000, "2000-02-29T00:00:00.000Z"),
        (1_709_251_199_999, "2024-02-29T23:59:59.999Z"),
        (4_107_542_400_000, "2100-03-01T00:00:00.000Z"),
    ] {
        assert_eq!(rfc3339(ms), text);
    }
}

fn sinks_of(settings: &[(&'static ConfigEntry, &str)]) -> Result<usize, String> {
    let rt = {
        let mut b = crate::EngineRuntime::builder();
        for (entry, value) in settings {
            b = b.config(entry.key, *value);
        }
        b.build()
    };
    rt.map(|rt| sinks(&rt.config, rt.catalogs()).unwrap().len())
        .map_err(|e| e.to_string())
}

#[test]
fn a_setting_that_cannot_work_stops_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("ol").display().to_string();
    assert_eq!(sinks_of(&[]), Ok(0));
    assert_eq!(sinks_of(&[(&c::OPENLINEAGE_FILE_PATH, &file)]), Ok(1));
    let same = [
        (&c::OPENLINEAGE_FILE_PATH, file.as_str()),
        (&c::EVENTS_FILE_PATH, file.as_str()),
    ];
    assert!(
        sinks_of(&same)
            .unwrap_err()
            .contains("writes there already")
    );
    // The same place spelled another way is the same place.
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    let mut spellings = vec![dir.path().join("./ol"), dir.path().join("sub/../ol")];
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(dir.path(), dir.path().join("link")).unwrap();
        spellings.push(dir.path().join("link/ol"));
    }
    for events in spellings {
        let events = events.display().to_string();
        let both = [
            (&c::OPENLINEAGE_FILE_PATH, file.as_str()),
            (&c::EVENTS_FILE_PATH, events.as_str()),
        ];
        assert!(
            sinks_of(&both)
                .unwrap_err()
                .contains("writes there already"),
            "{events}"
        );
    }
    let relative = [
        (&c::OPENLINEAGE_FILE_PATH, "ol"),
        (&c::EVENTS_FILE_PATH, "./ol"),
    ];
    assert!(
        sinks_of(&relative)
            .unwrap_err()
            .contains("writes there already")
    );
    let auth = [(&c::OPENLINEAGE_AUTH_HEADER_FILE, file.as_str())];
    assert!(sinks_of(&auth).unwrap_err().contains("openlineage.url"));
    for url in [
        "lineage.example",
        "http://hunter2.example/api",
        "https://u:hunter2@lineage.example/",
        "https:///hunter2",
        "https://lineage.example/hunter2 x",
    ] {
        let error = sinks_of(&[(&c::OPENLINEAGE_URL, url)]).unwrap_err();
        assert!(error.contains("krishiv.openlineage.url"), "{error}");
        assert!(!error.contains("hunter2"), "{error}");
    }
}

#[cfg(not(feature = "openlineage"))]
#[test]
fn a_build_without_the_transport_refuses_a_url() {
    let url = [(
        &c::OPENLINEAGE_URL,
        "https://lineage.example/api/v1/lineage",
    )];
    assert!(
        sinks_of(&url)
            .unwrap_err()
            .contains("feature `openlineage`")
    );
}

#[cfg(feature = "openlineage")]
#[test]
fn a_url_is_https_or_this_machine() {
    let dir = tempfile::tempdir().unwrap();
    let token = dir.path().join("token");
    let token_path = token.display().to_string();
    for url in [
        "https://lineage.example/api/v1/lineage",
        "http://localhost:5000/api/v1/lineage",
        "http://127.0.0.1:5000/",
    ] {
        assert_eq!(sinks_of(&[(&c::OPENLINEAGE_URL, url)]), Ok(1), "{url}");
        let with_auth = [
            (&c::OPENLINEAGE_URL, url),
            (&c::OPENLINEAGE_AUTH_HEADER_FILE, token_path.as_str()),
        ];
        for bad in [None, Some(" \n"), Some("a\nb")] {
            let _ = std::fs::remove_file(&token);
            if let Some(text) = bad {
                std::fs::write(&token, text).unwrap();
            }
            let error = sinks_of(&with_auth).unwrap_err();
            assert!(
                error.contains("krishiv.openlineage.authHeaderFile"),
                "{error}"
            );
        }
        std::fs::write(&token, "Bearer t\n").unwrap();
        assert_eq!(sinks_of(&with_auth), Ok(1));
    }
}

#[test]
fn the_job_namespace_is_the_configured_one_or_krishiv() {
    for (setting, expected) in [(None, "krishiv"), (Some("prod"), "prod")] {
        let dir = tempfile::tempdir().unwrap();
        let mut builder = crate::EngineRuntime::builder().config(
            "krishiv.openlineage.file.path",
            dir.path().join("ol").display().to_string(),
        );
        if let Some(namespace) = setting {
            builder = builder.config("krishiv.openlineage.namespace", namespace);
        }
        let rt = builder.build().unwrap();
        let sinks = sinks(&rt.config, rt.catalogs()).unwrap();
        let [sink] = sinks.as_slice() else {
            panic!("one sink, not {}", sinks.len());
        };
        sink.deliver(&[Arc::new(EngineEvent::Query(finished(
            "finished",
            vec![table("a", "s3://lake/db/a")],
            Vec::new(),
        )))]);
        sink.flush();
        let text: String = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|f| std::fs::read_to_string(f.unwrap().path()).unwrap())
            .collect();
        let namespaces: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap()["job"]["namespace"].clone())
            .collect();
        assert_eq!(namespaces, [expected, expected]);
    }
}

#[test]
fn the_file_sink_writes_two_lines_a_run_and_counts_what_it_lost() {
    let dir = tempfile::tempdir().unwrap();
    let sink = |prefix: PathBuf| OpenLineageSink {
        mapper: Arc::new(mapper()),
        transport: Transport::File(JsonLinesSink::new(prefix, 1 << 20, 2)),
        lost: AtomicU64::new(0),
    };
    let event = || {
        Arc::new(EngineEvent::Query(finished(
            "finished",
            vec![table("a", "s3://lake/db/a")],
            Vec::new(),
        )))
    };
    let good = sink(dir.path().join("ol"));
    good.deliver(&[event(), event()]);
    good.flush();
    let text: String = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|f| std::fs::read_to_string(f.unwrap().path()).unwrap())
        .collect();
    let kinds: Vec<Value> = text
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap()["eventType"].clone())
        .collect();
    assert_eq!(kinds, ["START", "COMPLETE", "START", "COMPLETE"]);
    assert_eq!(good.lost(), 0);

    let blocked = dir.path().join("blocked");
    std::fs::write(&blocked, "").unwrap();
    let bad = sink(blocked.join("ol"));
    bad.deliver(&[event(), event()]);
    assert_eq!(bad.lost(), 2);
}
