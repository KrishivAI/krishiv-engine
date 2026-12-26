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
    let source = std::sync::Arc::new(krishiv::kafka::KafkaSourceFactory);
    let sink = std::sync::Arc::new(krishiv::kafka::KafkaSinkFactory);
    let _ = krishiv::EngineRuntime::builder()
        .stream_source(source)
        .stream_sink(sink);
}
