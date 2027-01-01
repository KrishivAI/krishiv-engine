// SPDX-License-Identifier: Apache-2.0
//! Python data sources over Spark Connect: `register_data_source` and the reads that name one, against
//! the goldens of a real Spark 4.2.0 run (`tests/fixtures/spark-4.2.0/python-datasource-registration`).

use super::*;
use krishiv_connect::proto::v4_3::common_inline_user_defined_data_source::DataSource;
use krishiv_connect::proto::v4_3::read::ReadType;
use serde_json::Value;

/// A golden step, the options of the read and its paths.
type OptionCase = (
    &'static str,
    &'static [(&'static str, &'static str)],
    &'static [&'static str],
);

/// What the Connect client of the Spark run saw at `case`/`step`.
fn golden(case: &str, step: &str) -> Value {
    let text = include_str!(
        "../../../../tests/fixtures/spark-4.2.0/python-datasource-registration/connect.json"
    );
    let all: Value = serde_json::from_str(text).expect("golden json");
    let found = &all["cases"][case][step];
    assert!(found.is_object(), "no golden {case}/{step}");
    found.clone()
}

/// The oracle's source: one row of `tag` and its options as sorted JSON, cut to the schema's width.
/// `schema` and `reader` are the bodies of those methods.
fn source(tag: &str, schema: &str, reader: &str) -> String {
    format!(
        "import json\n\
         from pyspark.sql.datasource import DataSource, DataSourceReader\n\
         class R(DataSourceReader):\n\
         \x20   def __init__(self, schema, options):\n\
         \x20       self.schema, self.options = schema, options\n\
         \x20   def read(self, partition):\n\
         \x20       row = ('{tag}', json.dumps(dict(sorted(self.options.items()))), None)\n\
         \x20       yield row[:len(self.schema.fields)]\n\
         class F(DataSource):\n\
         \x20   def schema(self):\n\
         \x20       {schema}\n\
         \x20   def reader(self, schema):\n\
         \x20       {reader}"
    )
}

const DECLARED: &str = "return 'tag string, opts string'";
const READER: &str = "return R(schema, self.options)";

/// The oracle's plain source with tag `tag`.
fn plain(tag: &str) -> String {
    source(tag, DECLARED, READER)
}

fn register_source(python: Option<&Path>, name: &str, body: &str) -> pb::Plan {
    // The worker checks the class's own name against the registered one, as Spark's does.
    let body = format!("{body}\nF.name = classmethod(lambda cls: '{name}')");
    let (command, python_ver) = pickle_udtf(python, &body);
    pb::Plan {
        op_type: Some(OpType::Command(Box::new(pb::Command {
            command_type: Some(CommandType::RegisterDataSource(Box::new(
                pb::CommonInlineUserDefinedDataSource {
                    name: name.to_owned(),
                    data_source: Some(DataSource::PythonDataSource(pb::PythonDataSource {
                        command,
                        python_ver,
                    })),
                },
            ))),
        }))),
    }
}

/// `spark.read.format(format).schema(schema).options(options).load(paths)`.
fn read(format: &str, schema: Option<&str>, options: &[(&str, &str)], paths: &[&str]) -> pb::Plan {
    root(relation(RelType::Read(pb::Read {
        read_type: Some(ReadType::DataSource(pb::read::DataSource {
            format: Some(format.to_owned()),
            schema: schema.map(str::to_owned),
            options: options
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            paths: paths.iter().map(|p| (*p).to_owned()).collect(),
            ..Default::default()
        })),
        ..Default::default()
    })))
}

fn load(format: &str) -> pb::Plan {
    read(format, None, &[], &[])
}

/// Runs `plan` as the admin and compares its rows or its error with the golden's.
async fn check(run: &Running, plan: pb::Plan, case: &str, step: &str) {
    let want = golden(case, step);
    let got = execute(&run.channel, plan, ADMIN).await;
    assert_golden(
        &want,
        got.map(|r| json_rows(&r).1),
        &format!("{case}/{step}"),
    );
}

fn assert_golden(want: &Value, got: Result<Vec<String>, tonic::Status>, at: &str) {
    match got {
        Ok(rows) => {
            assert_eq!(want["ok"], true, "{at} succeeded, Spark: {want}");
            let rows: Vec<Value> = rows
                .iter()
                .map(|r| serde_json::from_str(r).expect("row"))
                .collect();
            // A command answers no rows, which the golden writes as null.
            let expected = want["value"].as_array().cloned().unwrap_or_default();
            assert_eq!(rows, expected, "{at}");
        }
        Err(status) => {
            assert_eq!(want["ok"], false, "{at}: {status:?}");
            assert_eq!(error_class(&status), want["condition"], "{at}: {status:?}");
            if let Some(state) = want["sqlstate"].as_str() {
                let info = info(&status);
                assert_eq!(
                    info.metadata.get("sqlState").map(String::as_str),
                    Some(state),
                    "{at}"
                );
            }
            // The user's own exception reaches the client.
            for line in want["message_python_errors"]
                .as_array()
                .into_iter()
                .flatten()
            {
                let line = line.as_str().expect("text");
                let text = line.rsplit_once(": ").map_or(line, |(_, text)| text);
                assert!(
                    status.message().contains(text),
                    "{at}: {text:?} not in {}",
                    status.message()
                );
            }
        }
    }
}

/// The analyzed schema of `plan` as `struct<name:string,..>` (the sources here have string columns only).
async fn string_schema(run: &Running, plan: pb::Plan) -> Result<String, tonic::Status> {
    let response = analyze_schema(&run.channel, plan, ADMIN).await?;
    let Some(pb::analyze_plan_response::Result::Schema(schema)) = response.result else {
        panic!("not a schema");
    };
    let Some(Kind::Struct(row)) = schema.schema.and_then(|t| t.kind) else {
        panic!("not a struct");
    };
    let fields: Vec<String> = row
        .fields
        .iter()
        .map(|f| {
            let kind = f.data_type.as_ref().and_then(|t| t.kind.as_ref());
            assert!(matches!(kind, Some(Kind::String(_))), "{f:?}");
            format!("{}:string", f.name)
        })
        .collect();
    Ok(format!("struct<{}>", fields.join(",")))
}

/// Compares the analyzed schema of `plan` (`load()` in the oracle), or its error, with the golden's.
async fn check_schema(run: &Running, plan: pb::Plan, case: &str, step: &str) {
    let want = golden(case, step);
    match string_schema(run, plan).await {
        Ok(schema) => assert_eq!(Value::from(schema), want["value"], "{case}/{step}: {want}"),
        Err(status) => assert_golden(&want, Err(status), &format!("{case}/{step}")),
    }
}

async fn register_ok(run: &Running, py: &Path, name: &str, body: &str) {
    execute(&run.channel, register_source(Some(py), name, body), ADMIN)
        .await
        .unwrap_or_else(|e| panic!("register {name:?}: {e:?}"));
}

/// Registering is client code: without `Usage` on `System("udf")` it is refused, nothing is registered and
/// no worker starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registering_a_data_source_is_client_code() {
    let py = python();
    for token in [VIEWER, OPERATOR] {
        // A server per caller: a session id belongs to the first principal that uses it.
        let run = start(py.as_deref()).await;
        let plan = register_source(py.as_deref(), "reg_priv", &plain("v1"));
        let refused = execute(&run.channel, plan, token)
            .await
            .expect_err("refused");
        assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
        assert_eq!(error_class(&refused), "KRISHIV_INSUFFICIENT_PERMISSIONS");
        let unseen = execute(&run.channel, load("reg_priv"), token)
            .await
            .expect_err("not registered");
        assert_eq!(error_class(&unseen), "DATA_SOURCE_NOT_FOUND", "{unseen:?}");
        assert_eq!(run.pool.live_workers(), 0);
    }
}

/// A name of a built-in source is refused before any client code runs; an unknown format is not found.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn built_in_names_are_refused_and_an_unknown_format_is_not_found() {
    let run = start(None).await;
    for name in ["parquet", "csv", "json", "jdbc", "rate", "noop"] {
        let plan = register_source(None, name, &plain("v1"));
        let case = format!("builtin_{name}");
        let want = golden(&case, "register");
        assert_eq!(want["condition"], "DATA_SOURCE_ALREADY_EXISTS", "{case}");
        check(&run, plan, &case, "register").await;
    }
    check(&run, load("reg_never_registered"), "unknown", "load").await;
    assert_eq!(run.pool.live_workers(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_is_read_in_any_case_and_replaced_by_a_second_registration() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    register_ok(&run, &py, "Reg_Case", &plain("v1")).await;
    for (step, name) in [
        ("same", "Reg_Case"),
        ("lower", "reg_case"),
        ("upper", "REG_CASE"),
    ] {
        check(&run, load(name), "name_case", step).await;
    }
    register_ok(&run, &py, "reg_twice", &plain("v1")).await;
    check(&run, load("reg_twice"), "register_twice", "read_first").await;
    register_ok(&run, &py, "reg_twice", &plain("v2")).await;
    check(&run, load("reg_twice"), "register_twice", "read_second").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn options_and_paths_reach_the_source_as_sparks() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    register_ok(&run, &py, "reg_opts", &plain("v1")).await;
    let cases: [OptionCase; 7] = [
        ("none", &[], &[]),
        ("mixed_case", &[("MyKey", "b")], &[]),
        ("types", &[("n", "1"), ("t", "true"), ("f", "1.5")], &[]),
        ("path", &[], &["/tmp/x"]),
        ("paths", &[], &["/tmp/x", "/tmp/y"]),
        ("path_option", &[("path", "/tmp/z")], &[]),
        ("path_and_option", &[("path", "/tmp/z")], &["/tmp/x"]),
    ];
    for (step, options, paths) in cases {
        let plan = read("reg_opts", None, options, paths);
        check(&run, plan, "options", step).await;
    }
}

/// The class is the client's own code, so it gets the credentials the client wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn credentials_written_in_options_reach_the_source() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    register_ok(&run, &py, "reg_opts", &plain("v1")).await;
    let options = [
        ("password", "pw-1"),
        ("url", "https://user:pw-2@db/x?token=abc"),
    ];
    let rows = execute(&run.channel, read("reg_opts", None, &options, &[]), ADMIN)
        .await
        .expect("read");
    let shown = json_rows(&rows).1.concat();
    for (_, text) in options {
        assert!(shown.contains(text), "{text} is not in {shown}");
    }
}

/// A source whose code quotes a credential in what it raises: the client sees it masked, and the query
/// history, which other principals read, does not keep the message. At every step that runs the class's code.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_credential_in_what_a_source_raises_is_masked() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    let options = [
        ("token", "qz'7\"x-abc"),
        ("url", "https://user:hx%40yy@db/x"),
    ];
    let raise = "raise ValueError('boom', self.options['token'], self.options['url'].split(':')[2][:7], 'hx@yy')";
    let in_read = format!(
        "def fails(self, partition):\n            {raise}\n            yield\n        R.read = fails\n        {READER}"
    );
    let bodies = [
        ("leak_schema", source("v1", raise, READER)),
        ("leak_reader", source("v1", DECLARED, raise)),
        ("leak_read", source("v1", DECLARED, &in_read)),
    ];
    let clean = |text: &str, at: &str| {
        for secret in ["qz", "x-abc", "hx%40yy", "hx@yy"] {
            assert!(!text.contains(secret), "{at} shows {secret}: {text}");
        }
    };
    for (name, body) in &bodies {
        register_ok(&run, &py, name, body).await;
        let status = execute(&run.channel, read(name, None, &options, &[]), ADMIN)
            .await
            .expect_err(name);
        let message = status.message();
        assert!(message.contains("boom"), "{name}: {message}");
        assert!(message.contains("(redacted)"), "{name}: {message}");
        clean(&format!("{status:?}"), name);
    }
    let errors = "select error_message from system.queries where error_message is not null";
    let rows = execute(&run.channel, sql(errors), ADMIN)
        .await
        .expect("history");
    let shown = json_rows(&rows).1.concat();
    // `leak_schema` fails at the load, before there is a query.
    for name in ["leak_reader", "leak_read"] {
        let note = format!("data source `{name}`: the message is shown to the client only");
        assert!(shown.contains(&note), "{name}: {shown}");
    }
    assert_eq!(shown.matches("client only").count(), 2, "{shown}");
    assert!(!shown.contains("boom"), "{shown}");
    clean(&shown, "the history");
}

/// Credentials in the forms Python code meets them: a character `repr` escapes, each of several paths, and a
/// URL that is itself the value of a secret option.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_credential_is_masked_in_the_forms_python_gives_it() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    let options = [
        ("password", "qz\u{b}\u{a0}yx"),
        ("credentials", "https://user:hx%40yy@db/x"),
    ];
    let paths = ["https://u:kk%40one@h/a", "https://u:kktwo@h/b"];
    let raise = "raise ValueError('boom', self.options['password'], \
                 self.options['credentials'].split(':')[2][:7], 'hx@yy', \
                 [p.split(':')[2].split('@')[0] for p in json.loads(self.options['paths'])], 'kk@one')";
    register_ok(&run, &py, "leak_forms", &source("v1", DECLARED, raise)).await;
    let status = execute(
        &run.channel,
        read("leak_forms", None, &options, &paths),
        ADMIN,
    )
    .await
    .expect_err("raises");
    assert!(status.message().contains("boom"), "{}", status.message());
    let shown = format!("{status:?}");
    for secret in ["qz", "yx", "hx%40yy", "hx@yy", "kk"] {
        assert!(!shown.contains(secret), "{secret}: {shown}");
    }
}

/// A number under a sensitive name in an option's JSON is masked; options with more secrets than are kept leave
/// neither the client nor the query history a message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn numbers_and_too_many_secrets_in_json_options_are_not_shown() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    let raise = "raise ValueError('boom', json.loads(self.options['conf']))";
    register_ok(&run, &py, "leak_json", &source("v1", DECLARED, raise)).await;
    let many = format!(r#"{{"tokens":[{}12345678]}}"#, "7,".repeat(1_000));
    for (conf, shows) in [(r#"{"a":[{"token":12345678}]}"#, true), (&many, false)] {
        let plan = read("leak_json", None, &[("conf", conf)], &[]);
        let status = execute(&run.channel, plan, ADMIN)
            .await
            .expect_err("raises");
        assert_eq!(status.message().contains("boom"), shows, "{status:?}");
        assert!(!format!("{status:?}").contains("12345678"), "{status:?}");
    }
    // An option's name is sensitive as the client wrote it: the class gets it in lower case.
    let item = "raise ValueError('boom', json.loads(self.options['dbpwd'])[0])";
    register_ok(&run, &py, "leak_item", &source("v1", DECLARED, item)).await;
    let plan = read("leak_item", None, &[("dbPwd", "[12345678]")], &[]);
    let status = execute(&run.channel, plan, ADMIN)
        .await
        .expect_err("raises");
    assert!(status.message().contains("boom"), "{status:?}");
    assert!(!format!("{status:?}").contains("12345678"), "{status:?}");
    let errors = "select error_message from system.queries where error_message is not null";
    let rows = execute(&run.channel, sql(errors), ADMIN)
        .await
        .expect("history");
    let shown = json_rows(&rows).1.concat();
    assert_eq!(shown.matches("client only").count(), 3, "{shown}");
    assert!(
        !shown.contains("boom") && !shown.contains("12345678"),
        "{shown}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_schema_is_the_sources_or_the_users() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    register_ok(&run, &py, "reg_schema", &plain("v1")).await;
    let user = || read("reg_schema", Some("x string"), &[], &[]);
    check_schema(&run, load("reg_schema"), "schema", "declared").await;
    check_schema(&run, user(), "schema", "user_ddl").await;
    check(&run, user(), "schema", "user_ddl_rows").await;
}

/// What the source's own code raises is an error where Spark raises it: `schema()` when the source is
/// loaded (and never with a user's schema), `reader()` when it runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_source_fails_at_the_step_sparks_does() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    let user = |name: &str| read(name, Some("a string"), &[], &[]);

    let raises = source("v1", "raise ValueError('boom in schema')", READER);
    register_ok(&run, &py, "reg_raises", &raises).await;
    check_schema(&run, load("reg_raises"), "schema_raises", "load").await;
    let with_schema = "load_with_user_schema";
    check_schema(&run, user("reg_raises"), "schema_raises", with_schema).await;
    check(&run, user("reg_raises"), "schema_raises", "collect").await;

    let bad_ddl = source("v1", "return 'a notatype'", READER);
    register_ok(&run, &py, "reg_bad_ddl", &bad_ddl).await;
    check_schema(&run, load("reg_bad_ddl"), "schema_bad_ddl", "load").await;

    let no_reader = source("v1", DECLARED, "return super().reader(schema)");
    register_ok(&run, &py, "reg_no_reader", &no_reader).await;
    let case = "reader_not_implemented";
    check_schema(&run, load("reg_no_reader"), case, "load").await;
    check(&run, load("reg_no_reader"), case, "collect").await;
}

/// A registration belongs to its session: another one does not see it and may use the name itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_session_has_its_own_sources() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    register_ok(&run, &py, "reg_opts", &plain("v1")).await;
    const OTHER: &str = "3f6b0c52-91de-4a77-8c1e-5a2d7e90b4f8";
    let other = |plan| execute_in(&run.channel, OTHER, plan, ADMIN);
    let rows = |r: Result<Vec<pb::ExecutePlanResponse>, tonic::Status>| r.map(|r| json_rows(&r).1);
    let case = "other_session";

    let unseen = other(load("reg_opts")).await;
    assert_golden(&golden(case, "unseen"), rows(unseen), "unseen");
    other(register_source(Some(&py), "reg_opts", &plain("other")))
        .await
        .expect("register in the other session");
    let theirs = other(load("reg_opts")).await;
    assert_golden(&golden(case, "read_other"), rows(theirs), "read_other");
    check(&run, load("reg_opts"), case, "read_own").await;
}

/// `spark.cloneSession()` of the admin's session into `new`.
async fn clone_to(channel: &Channel, new: &str) {
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready().await.expect("ready");
    grpc.unary(
        with_token(
            pb::CloneSessionRequest {
                session_id: SESSION.to_owned(),
                new_session_id: Some(new.to_owned()),
                ..Default::default()
            },
            ADMIN,
        ),
        path("CloneSession"),
        tonic_prost::ProstCodec::<pb::CloneSessionRequest, pb::CloneSessionResponse>::default(),
    )
    .await
    .expect("clone");
}

/// A clone starts with its source session's registrations, on workers of its own, and what it registers
/// afterwards stays its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clone_reads_the_sources_of_its_session() {
    const CLONE: &str = "b7a41d08-2c5e-4f36-9d80-6e13f2c97a5b";
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    register_ok(&run, &py, "reg_clone", &plain("v1")).await;
    clone_to(&run.channel, CLONE).await;
    let in_clone = |plan| execute_in(&run.channel, CLONE, plan, ADMIN);
    let read_it = || load("reg_clone");
    let rows = json_rows(&in_clone(read_it()).await.expect("read in the clone")).1;
    assert_eq!(rows, [r#"["v1","{}"]"#]);
    in_clone(register_source(Some(&py), "reg_clone", &plain("v2")))
        .await
        .expect("replace in the clone");
    let rows = json_rows(&in_clone(read_it()).await.expect("read the clone's")).1;
    assert_eq!(rows, [r#"["v2","{}"]"#]);
    let own = execute(&run.channel, read_it(), ADMIN).await.expect("own");
    assert_eq!(json_rows(&own).1, [r#"["v1","{}"]"#]);
}

/// A clone's copy of a view over a source runs on the clone's workers with the clone's files: it reads on
/// after the first session, whose files the source imports, is released. Also when that session had
/// already listed the source's partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cloned_view_outlives_the_session_it_was_made_in() {
    const CLONE: &str = "c2f95b17-6a0d-4b83-8e41-07d9b3e6f25a";
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    let helper = b"TAG = 'from the file'\n";
    add_artifact(&run.channel, ADMIN, "pyfiles/helper_mod.py", helper).await;
    let imports = format!(
        "{}\n\
         def rows(self, partition):\n\
         \x20   import helper_mod\n\
         \x20   yield (helper_mod.TAG, '')\n\
         R.read = rows",
        plain("x")
    );
    register_ok(&run, &py, "reg_files", &imports).await;
    for view in ["fresh", "listed"] {
        execute(&run.channel, view_over("reg_files", view), ADMIN)
            .await
            .expect("the view");
    }
    let want = [r#"["from the file"]"#];
    let first = execute(&run.channel, sql("SELECT tag FROM listed"), ADMIN)
        .await
        .expect("read in the first session");
    assert_eq!(json_rows(&first).1, want);

    clone_to(&run.channel, CLONE).await;
    release(&run.channel, ADMIN).await;
    for view in ["fresh", "listed"] {
        let query = sql(&format!("SELECT tag FROM {view}"));
        let rows = execute_in(&run.channel, CLONE, query, ADMIN)
            .await
            .unwrap_or_else(|e| panic!("{view} in the clone: {e:?}"));
        assert_eq!(json_rows(&rows).1, want, "{view}");
    }
}

/// A source read twice in one plan (a self union), and under `spark.sql(.., t=df)`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_is_read_inside_larger_plans() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    register_ok(&run, &py, "reg_nested", &plain("v1")).await;
    let input = || match load("reg_nested").op_type {
        Some(OpType::Root(r)) => r,
        _ => panic!("a root"),
    };
    let union = root(relation(RelType::SetOp(Box::new(pb::SetOperation {
        left_input: Some(input()),
        right_input: Some(input()),
        set_op_type: pb::set_operation::SetOpType::Union as i32,
        is_all: Some(true),
        ..Default::default()
    }))));
    let rows = execute(&run.channel, union, ADMIN).await.expect("union");
    assert_eq!(json_rows(&rows).1, [r#"["v1","{}"]"#; 2]);
}

/// `spark.sql("SELECT .. FROM frame_0", frame_0=df)` over a data source's frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_reads_a_data_source_frame_it_is_given() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    register_ok(&run, &py, "reg_ref", &plain("v1")).await;
    let Some(OpType::Root(frame)) = load("reg_ref").op_type else {
        panic!("a root");
    };
    let Some(OpType::Root(query)) = sql("SELECT tag FROM frame_0").op_type else {
        panic!("a root");
    };
    let reference = relation(RelType::SubqueryAlias(Box::new(pb::SubqueryAlias {
        input: Some(frame),
        alias: "frame_0".to_owned(),
        qualifier: Vec::new(),
    })));
    let plan = root(relation(RelType::WithRelations(Box::new(
        pb::WithRelations {
            root: Some(query),
            references: vec![reference],
        },
    ))));
    let rows = execute(&run.channel, plan, ADMIN).await.expect("runs");
    assert_eq!(json_rows(&rows).1, [r#"["v1"]"#]);
}

/// SQL cannot name a registered source: a documented gap, Spark creates the table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_cannot_use_a_registered_source() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    register_ok(&run, &py, "reg_sql", &plain("v1")).await;
    let create = pb::SqlCommand {
        input: Some(sql_relation("CREATE TABLE reg_sql_t USING reg_sql")),
        ..Default::default()
    };
    let plan = pb::Plan {
        op_type: Some(OpType::Command(Box::new(pb::Command {
            command_type: Some(CommandType::SqlCommand(Box::new(create))),
        }))),
    };
    let refused = execute(&run.channel, plan, ADMIN)
        .await
        .expect_err("not supported");
    assert_eq!(
        error_class(&refused),
        "DATA_SOURCE_NOT_FOUND",
        "{refused:?}"
    );
}

/// `spark.read.format(format).load().createOrReplaceTempView(view)`.
fn view_over(format: &str, view: &str) -> pb::Plan {
    let Some(OpType::Root(input)) = load(format).op_type else {
        panic!("a root");
    };
    pb::Plan {
        op_type: Some(OpType::Command(Box::new(pb::Command {
            command_type: Some(CommandType::CreateDataframeView(Box::new(
                pb::CreateDataFrameViewCommand {
                    input: Some(*input),
                    name: view.to_owned(),
                    is_global: false,
                    replace: true,
                },
            ))),
        }))),
    }
}

/// `df.createOrReplaceTempView(..)`: the view reads its source after the frame that made it is gone, and
/// after another registration took the source's name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_temp_view_over_a_source_outlives_its_frame() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    register_ok(&run, &py, "reg_view", &plain("v1")).await;
    let view = view_over("reg_view", "source_view");
    execute(&run.channel, view, ADMIN).await.expect("the view");
    register_ok(&run, &py, "reg_view", &plain("v2")).await;
    for _ in 0..2 {
        let rows = execute(&run.channel, sql("SELECT tag FROM source_view"), ADMIN)
            .await
            .expect("the view reads its source");
        assert_eq!(json_rows(&rows).1, [r#"["v1"]"#]);
    }
}

/// A view made while the caller might run client code is asked again at each read: once the right is
/// revoked, no read through it reaches a worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_over_a_source_is_refused_once_the_privilege_is_revoked() {
    let Some(py) = python() else { return };
    let policy = Arc::new(Revocable::default());
    let run = start_policy(Some(&py), None, None, Some(Arc::clone(&policy))).await;
    // Each read gives its worker's own mark and how many reads that worker ran so far: the sandbox lets a worker
    // write no file the test sees.
    let marking = format!(
        "{}\ndef counted(self, partition):\n\
         \x20   import os, sys\n\
         \x20   sys.mark = getattr(sys, 'mark', None) or os.urandom(8).hex()\n\
         \x20   sys.reads = getattr(sys, 'reads', 0) + 1\n\
         \x20   yield (f'{{sys.mark}} {{sys.reads}}', '', None)[:len(self.schema.fields)]\nR.read = counted",
        plain("v1")
    );
    register_ok(&run, &py, "revoked", &marking).await;
    let view = view_over("revoked", "revoked_view");
    execute(&run.channel, view, ADMIN).await.expect("the view");
    let query = || sql("SELECT tag FROM revoked_view");
    let rows = execute(&run.channel, query(), ADMIN).await.expect("rows");
    let first = json_rows(&rows).1;
    assert_eq!(first.len(), 1);
    assert!(first[0].ends_with(r#" 1"]"#), "{first:?}");

    policy.0.store(true, std::sync::atomic::Ordering::SeqCst);
    for plan in [
        query(),
        sql("SELECT 1 WHERE EXISTS (SELECT * FROM revoked_view)"),
    ] {
        let refused = execute(&run.channel, plan, ADMIN)
            .await
            .expect_err("client code");
        assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
        assert_eq!(error_class(&refused), "KRISHIV_INSUFFICIENT_PERMISSIONS");
    }
    policy.0.store(false, std::sync::atomic::Ordering::SeqCst);
    let rows = execute(&run.channel, query(), ADMIN).await.expect("rows");
    // The mark shows that the worker of the first read is still the one that reads, so its count holds every
    // read that ran: a refused read on it gives 3, and one that replaced it gives another mark.
    assert_eq!(
        json_rows(&rows).1,
        [first[0].replace(r#" 1"]"#, r#" 2"]"#)],
        "a refused read ran the source"
    );
    assert_eq!(run.pool.live_workers(), 1);
}

/// Interrupts a read whose reader is `read`, a Python function `endless`, once its first batch arrived: the call ends
/// as cancelled, the worker is given back and the session reads on.
async fn interrupt_a_read(read: &str) {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    let endless = format!("{}\n{read}\nR.read = endless", plain("x"));
    register_ok(&run, &py, "endless", &endless).await;
    interrupt(&run, &py, load("endless"), true).await;
}

/// Runs `plan` and interrupts it: after its first batch when it `gives_rows`, else once it has kept a worker
/// busy for two seconds (no step but the one under test takes that long).
async fn interrupt(run: &Running, py: &Path, plan: pb::Plan, gives_rows: bool) {
    register_ok(run, py, "mine", &plain("a")).await;
    let request = pb::ExecutePlanRequest {
        session_id: session_of(ADMIN),
        user_context: Some(pb::UserContext::default()),
        plan: Some(plan),
        ..Default::default()
    };
    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    let mut answers = grpc
        .server_streaming(
            with_token(request, ADMIN),
            path("ExecutePlan"),
            tonic_prost::ProstCodec::<pb::ExecutePlanRequest, pb::ExecutePlanResponse>::default(),
        )
        .await
        .expect("execute")
        .into_inner();
    let limit = Duration::from_secs(60);
    if gives_rows {
        let rows = async {
            while let Some(answer) = answers.message().await.expect("the read runs") {
                if matches!(answer.response_type, Some(ResponseType::ArrowBatch(_))) {
                    return;
                }
            }
            panic!("the endless read ended");
        };
        tokio::time::timeout(limit, rows).await.expect("a batch");
    } else {
        let deadline = Instant::now() + limit;
        let mut since = Instant::now();
        while since.elapsed() < Duration::from_secs(2) {
            let now = run.pool.snapshot();
            if now.live == now.idle {
                since = Instant::now();
            }
            assert!(Instant::now() < deadline, "no worker stays busy: {now:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    let busy = run.pool.snapshot();
    assert!(busy.live > busy.idle, "the read holds a worker: {busy:?}");

    let mut grpc = tonic::client::Grpc::new(run.channel.clone());
    grpc.ready().await.expect("ready");
    grpc.unary(
        with_token(
            pb::InterruptRequest {
                session_id: session_of(ADMIN),
                interrupt_type: pb::interrupt_request::InterruptType::All as i32,
                ..Default::default()
            },
            ADMIN,
        ),
        path("Interrupt"),
        tonic_prost::ProstCodec::<pb::InterruptRequest, pb::InterruptResponse>::default(),
    )
    .await
    .expect("interrupt");
    let ended = async {
        loop {
            match answers.message().await {
                Ok(Some(_)) => {}
                Ok(None) => panic!("the interrupted read ended without an error"),
                Err(status) => return status,
            }
        }
    };
    let status = tokio::time::timeout(limit, ended).await.expect("the end");
    assert_eq!(error_class(&status), "OPERATION_CANCELED", "{status:?}");

    let deadline = Instant::now() + limit;
    loop {
        let now = run.pool.snapshot();
        if now.live == now.idle {
            break;
        }
        assert!(Instant::now() < deadline, "a worker is still held: {now:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let rows = execute(&run.channel, load("mine"), ADMIN)
        .await
        .expect("the session reads on");
    assert_eq!(json_rows(&rows).1.len(), 1);
}

/// An interrupted query lets go of its source: the read, which would never end, stops and its worker
/// serves the session again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interrupted_read_frees_its_worker() {
    interrupt_a_read(
        "def endless(self, partition):\n\
         \x20   while True:\n\
         \x20       yield ('x', '{}')",
    )
    .await;
}

/// The reader sends one batch and then nothing, so no later batch notices the interrupt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interrupt_ends_a_read_that_waits_for_its_reader() {
    interrupt_a_read(
        "def endless(self, partition):\n\
         \x20   import time\n\
         \x20   for _ in range(10001):\n\
         \x20       yield ('x', '{}')\n\
         \x20   time.sleep(600)",
    )
    .await;
}

/// Listing the partitions is user code too: an interrupt ends it, in a read that offers no filter.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interrupt_ends_the_listing_of_partitions() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    register_ok(&run, &py, "slow", &slow_partitions("")).await;
    interrupt(&run, &py, load("slow"), false).await;
}

/// The same while the reader is planned with the query's filters, before there is a physical plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interrupt_ends_the_planning_of_a_filtered_read() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    let takes_filters = "def push(self, filters):\n\
                         \x20   return filters\n\
                         R.pushFilters = push\n";
    register_ok(&run, &py, "slow", &slow_partitions(takes_filters)).await;
    let set = sql("SET spark.sql.python.filterPushdown.enabled = true");
    execute(&run.channel, set, ADMIN)
        .await
        .expect("the setting");
    let view = view_over("slow", "slow_view");
    execute(&run.channel, view, ADMIN).await.expect("the view");
    let filtered = sql("SELECT tag FROM slow_view WHERE tag = 'x'");
    interrupt(&run, &py, filtered, false).await;
}

/// A source whose `partitions()` takes ten minutes, with `more` after its classes.
fn slow_partitions(more: &str) -> String {
    format!(
        "{}\n{more}\
         def slow(self):\n\
         \x20   import time\n\
         \x20   time.sleep(600)\n\
         R.partitions = slow",
        plain("x")
    )
}

/// `load(format)` as the relation `plan_id` of the client.
fn load_as(format: &str, plan_id: i64) -> pb::Plan {
    let mut plan = load(format);
    if let Some(OpType::Root(relation)) = &mut plan.op_type {
        relation.common = Some(pb::RelationCommon {
            plan_id: Some(plan_id),
            ..Default::default()
        });
    }
    plan
}

/// Spark runs `partitions()` once per DataFrame (`tests/fixtures/spark-4.2.0/python-datasource-partitions`, case
/// `state`); a client sends the same plan id for the same DataFrame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_data_frame_is_planned_once_and_another_one_again() {
    let Some(py) = python() else { return };
    let run = start(Some(&py)).await;
    let body = format!(
        "{}\n\
         from pyspark.sql.datasource import InputPartition\n\
         def partitions(self):\n\
         \x20   import uuid\n\
         \x20   return [InputPartition(str(uuid.uuid4()))]\n\
         def read(self, partition):\n\
         \x20   yield (partition.value, '')\n\
         R.partitions, R.read = partitions, read",
        plain("x")
    );
    register_ok(&run, &py, "planned", &body).await;
    let rows = async |plan| {
        let rows = execute(&run.channel, plan, ADMIN).await.expect("read");
        let rows = json_rows(&rows).1;
        assert_eq!(rows.len(), 1, "{rows:?}");
        rows
    };
    let first = rows(load_as("planned", 1)).await;
    assert_eq!(rows(load_as("planned", 1)).await, first, "the same frame");
    assert_ne!(rows(load_as("planned", 2)).await, first, "another frame");
    assert_eq!(rows(load_as("planned", 1)).await, first, "still kept");
    // Without a plan id nothing says that two reads are one frame.
    assert_ne!(rows(load("planned")).await, rows(load("planned")).await);
    // Only the last few loads are kept.
    for id in 3..9 {
        rows(load_as("planned", id)).await;
    }
    assert_ne!(rows(load_as("planned", 1)).await, first, "planned again");
}
