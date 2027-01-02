// SPDX-License-Identifier: Apache-2.0
//! Each wired facade feature (ADR 0066) names its re-exported crate: this file stops compiling if one is dropped.

#[cfg(feature = "connect")]
#[test]
fn connect_exposes_the_server_crate() {
    #[expect(unused_imports, reason = "the path compiling is the test")]
    use krishiv::connect::config as _;
}

#[cfg(feature = "flight-sql")]
#[test]
fn flight_sql_exposes_its_crate_and_implies_connect() {
    #[expect(unused_imports, reason = "the path compiling is the test")]
    use krishiv::connect::config as _;
    #[expect(unused_imports, reason = "the path compiling is the test")]
    use krishiv::flight_sql::server as _;
}

#[cfg(feature = "mcp")]
#[test]
fn mcp_exposes_its_crate() {
    #[expect(unused_imports, reason = "the path compiling is the test")]
    use krishiv::mcp::tools as _;
}

#[cfg(feature = "iceberg")]
#[test]
fn iceberg_exposes_catalogs() {
    #[expect(unused_imports, reason = "the path compiling is the test")]
    use krishiv::catalogs::declared as _;
}

#[cfg(feature = "kafka")]
#[test]
fn kafka_exposes_its_crate_and_registers_its_source_and_sink() {
    let runtime = krishiv::EngineRuntime::builder()
        .stream_source(std::sync::Arc::new(krishiv::kafka::KafkaSourceFactory))
        .stream_sink(std::sync::Arc::new(krishiv::kafka::KafkaSinkFactory))
        .build()
        .expect("runtime");
    let session = krishiv::Session::builder()
        .runtime(runtime)
        .build()
        .expect("session");
    let checkpoint =
        std::env::temp_dir().join(format!("krishiv-facade-kafka-{}", std::process::id()));
    let writer = session
        .read_stream()
        .format("rate")
        .load()
        .expect("load")
        .write_stream()
        .format("kafka")
        .option("topic", "out")
        .option("checkpointLocation", &checkpoint.to_string_lossy());
    // The missing option is named by the Kafka sink itself: an unregistered sink fails otherwise.
    let error = futures::executor::block_on(writer.start()).expect_err("no brokers");
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_INVALID_FORMAT_OPTION_VALUE",
        "{error}"
    );
    assert!(
        error.to_string().contains("kafka.bootstrap.servers"),
        "{error}"
    );
    // Nothing to remove when the start failed before it wrote its checkpoint folder.
    let _ = std::fs::remove_dir_all(&checkpoint);
}
