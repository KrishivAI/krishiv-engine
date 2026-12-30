// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the factory: the schema `load()` shows, the order of its refusals, what a runtime's
//! egress policy and a server refuse, and the text of the progress. Nothing here connects.

use krishiv_common::error::ErrorClass;
use krishiv_session::EngineRuntime;
use krishiv_types::{DataType, StructField};

use super::*;

type Options = BTreeMap<String, OptionValue>;

/// The least a source needs, with `extra` as a user writes it.
fn options(extra: &[(&str, &str)]) -> Options {
    [("kafka.bootstrap.servers", "h:9092"), ("subscribe", "t")]
        .iter()
        .chain(extra)
        .map(|(k, v)| ((*k).to_owned(), OptionValue::from_user(k, *v)))
        .collect()
}

fn with_reference(key: &str) -> Options {
    let mut options = options(&[]);
    options.insert(key.to_owned(), OptionValue::reference("prod", "login"));
    options
}

/// Dependencies of a runtime whose `krishiv.io.egress.privateAddresses` is `egress`.
fn deps(mode: DeclMode, egress: &str) -> StreamSourceDeps {
    let runtime = EngineRuntime::builder()
        .config("krishiv.io.egress.privateAddresses", egress)
        .build()
        .unwrap();
    StreamSourceDeps::new(mode, Arc::clone(runtime.egress_policy()))
}

fn schema(options: &Options) -> Result<StructType, KrishivError> {
    KafkaSourceFactory.schema(options, None)
}

fn build(options: &Options, mode: DeclMode) -> Result<BuiltStreamSource, KrishivError> {
    KafkaSourceFactory.build(SourceId(0), options, &deps(mode, "allow"))
}

fn parameter(e: &KrishivError, name: &str) -> String {
    e.message_parameters()
        .iter()
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v.clone())
        .unwrap_or_default()
}

fn names(schema: &StructType) -> Vec<&str> {
    schema.fields().iter().map(StructField::name).collect()
}

#[test]
fn the_schema_is_sparks_and_headers_are_asked_for() {
    let plain = [
        "key",
        "value",
        "topic",
        "partition",
        "offset",
        "timestamp",
        "timestampType",
    ];
    assert_eq!(names(&schema(&options(&[])).unwrap()), plain);
    let with_headers = schema(&options(&[("includeHeaders", "true")])).unwrap();
    assert_eq!(names(&with_headers)[..7], plain);
    assert_eq!(names(&with_headers)[7..], ["headers"]);
}

#[test]
fn the_built_source_has_the_schema_load_showed() {
    for headers in ["false", "true"] {
        let options = options(&[("includeHeaders", headers)]);
        let shown = schema(&options).unwrap();
        let built = build(&options, DeclMode::Embedded).unwrap();
        let read = built.source.schema();
        assert_eq!(shown.fields().len(), read.fields().len());
        for (shown, read) in shown.fields().iter().zip(read.fields()) {
            let shown = shown
                .data_type()
                .to_arrow_field(shown.name(), shown.nullable());
            assert_eq!(&shown, read.as_ref());
        }
    }
}

#[test]
fn a_user_schema_is_refused_after_the_options_and_before_include_headers() {
    let user = StructType::new([StructField::new("a", DataType::Long, true)]);
    let refused = |extra: &[(&str, &str)]| {
        KafkaSourceFactory
            .schema(&options(extra), Some(&user))
            .unwrap_err()
    };
    let e = refused(&[]);
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivConnectorInvalidOption,
        "{e}"
    );
    assert_eq!(parameter(&e, "message"), FIXED_SCHEMA);
    // A bad `includeHeaders` is only read once the schema passed.
    let e = refused(&[("INCLUDEHEADERS", "maybe")]);
    assert_eq!(parameter(&e, "message"), FIXED_SCHEMA);
    let e = refused(&[("failOnDataLoss", "maybe")]);
    assert_ne!(parameter(&e, "message"), FIXED_SCHEMA);
}

#[test]
fn a_secret_reference_passes_the_check_only_in_a_client_option() {
    assert_eq!(
        names(&schema(&with_reference("kafka.ssl.keystore.password")).unwrap()).len(),
        7
    );
    let e = schema(&with_reference("startingOffsets")).unwrap_err();
    assert_eq!(
        parameter(&e, "message"),
        "option `startingOffsets`: only a kafka.* option takes a secret reference"
    );
    // A query cannot start with it before references are resolved.
    let options = with_reference("kafka.ssl.keystore.password");
    let e = build(&options, DeclMode::Embedded).unwrap_err();
    assert_eq!(
        parameter(&e, "message"),
        "option `kafka.ssl.keystore.password`: secret references are not resolved yet"
    );
}

#[test]
fn an_enforced_egress_policy_refuses_the_source() {
    for mode in [DeclMode::Embedded, DeclMode::Server] {
        let e = KafkaSourceFactory
            .build(SourceId(0), &options(&[]), &deps(mode, "deny"))
            .unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivConnectorUnavailable,
            "{e}"
        );
        assert!(parameter(&e, "reason").contains("egress policy"), "{e}");
    }
}

#[test]
fn a_server_refuses_options_that_name_its_own_files() {
    const JAAS: &str = "com.sun.security.auth.module.Krb5LoginModule required keyTab=\"/etc/k\";";
    for (key, value) in [
        ("kafka.ssl.truststore.location", "/etc/passwd"),
        ("KAFKA.SSL.Keystore.Location", "/etc/passwd"),
        ("kafka.sasl.kerberos.keytab", "/etc/k"),
        ("kafka.sasl.oauthbearer.token.file", "/etc/k"),
        ("kafka.sasl.jaas.config", JAAS),
    ] {
        let e = build(&options(&[(key, value)]), DeclMode::Server).unwrap_err();
        assert_eq!(
            parameter(&e, "reason"),
            format!("the option {key} names a file on the server."),
            "{key}"
        );
        // The value may be a credential.
        assert!(!e.to_string().contains("/etc/"), "{e}");
    }
    // The last part of the name decides, not any part of it.
    assert!(names_local_file("kafka.file.name", &OptionValue::Plain("x".to_owned())).is_none());
    build(&options(&[]), DeclMode::Server).unwrap();
}

#[test]
fn an_embedded_runtime_does_not_refuse_a_file_option_as_the_servers() {
    let options = options(&[("kafka.ssl.truststore.location", "/no/such/file")]);
    // The client may refuse the option for a reason of its own.
    if let Err(e) = build(&options, DeclMode::Embedded) {
        assert_ne!(
            e.error_class(),
            ErrorClass::KrishivConnectorUnavailable,
            "{e}"
        );
    }
}

#[test]
fn the_progress_shows_sparks_text_and_the_read_limit() {
    let built = build(&options(&[("subscribe", " b, a ,,")]), DeclMode::Embedded).unwrap();
    assert_eq!(built.description, "KafkaV2[Subscribe[b, a]]");
    assert_eq!(built.read_limit, None);

    let mut assign = options(&[("assign", r#"{"t":[0,2]}"#), ("maxOffsetsPerTrigger", "10")]);
    assign.remove("subscribe");
    let built = build(&assign, DeclMode::Embedded).unwrap();
    assert_eq!(built.description, "KafkaV2[Assign[t-0, t-2]]");
    assert_eq!(built.read_limit.as_deref(), Some("MaxRows: 10"));

    let mut pattern = options(&[("subscribePattern", "t[0-9]+")]);
    pattern.remove("subscribe");
    let built = build(&pattern, DeclMode::Embedded).unwrap();
    assert_eq!(built.description, "KafkaV2[SubscribePattern[t[0-9]+]]");
}
