// SPDX-License-Identifier: Apache-2.0
//! End-to-end tests of `GlueCatalog` and `GlueClient` against a fake server that replays Glue JSON-1.1 answers: the
//! signed wire form, paging, absence, the format and location policies, and the hostile-catalog tests of design
//! P3-lakehouse §5.6 (redirect not followed, request timeout, parse limits, locations, no secret in an error).

use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::secret::SecretString;
use krishiv_plan::analyzer::{Catalog, NameForm, TableIdent};
use krishiv_store::egress::{EgressPolicy, PrivateAddresses, ProviderEndpoints};
use krishiv_store::{AwsCredentialChain, AwsKeys, PolicyConnector, Redirects, SharedHttpClients};
use krishiv_types::DataType;
use serde_json::json;
use url::Url;

use super::{GlueCatalog, GlueClient, GlueConfig, GlueCredentials, GlueError, GlueFormat};
use crate::http_test_server::{Reply, Seen, Server, serve};
use crate::location::RemoteLocationPolicy;

const SECRET: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";

fn action(seen: &Seen) -> &str {
    seen.header("x-amz-target")
        .and_then(|t| t.strip_prefix("AWSGlue."))
        .unwrap_or("")
}

fn config_for(server: &Server) -> GlueConfig {
    let mut c = GlueConfig::new("eu-west-1", "AKIDEXAMPLE", SecretString::new(SECRET)).unwrap();
    c.endpoint = Url::parse(&server.base).unwrap();
    c.allow_http = true;
    c
}

fn catalog_with(config: GlueConfig) -> GlueCatalog {
    GlueCatalog::new("glue", config, Arc::new(RemoteLocationPolicy::default())).unwrap()
}

fn catalog_of(server: &Server) -> GlueCatalog {
    catalog_with(config_for(server))
}

fn class(e: &KrishivError) -> ErrorClass {
    e.error_class()
}

/// A `GetTable` answer in the shape Glue sends.
fn table(params: &str, location: &str, input_format: &str) -> String {
    format!(
        r#"{{"Table": {{"Name": "orders", "DatabaseName": "sales", "TableType": "EXTERNAL_TABLE",
            "StorageDescriptor": {{
              "Columns": [
                {{"Name": "id", "Type": "bigint"}},
                {{"Name": "note", "Type": "varchar(10)", "Comment": "free text"}},
                {{"Name": "tags", "Type": "array<string>"}}
              ],
              "Location": "{location}", "InputFormat": "{input_format}",
              "SerdeInfo": {{"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"}}
            }},
            "PartitionKeys": [{{"Name": "dt", "Type": "string"}}],
            "Parameters": {{{params}}}}}}}"#
    )
}

fn load(c: &GlueCatalog) -> Result<Option<super::GlueTable>, KrishivError> {
    c.load("sales", "orders")
}

fn not_found() -> Reply {
    Reply::Json(
        400,
        r#"{"__type": "com.amazonaws.glue#EntityNotFoundException", "Message": "Table not found"}"#
            .into(),
    )
}

#[test]
fn a_parquet_table_has_columns_partitions_location_and_a_signed_request() {
    let server = serve(|r| match action(r) {
        "GetTable" => Reply::Json(
            200,
            table(
                r#""spark.sql.sources.provider": "parquet", "n": 3"#,
                "s3://bucket/sales/orders",
                "x",
            ),
        ),
        _ => not_found(),
    });
    let mut config = config_for(&server);
    config.credentials = with_token("sess-tok");
    config.catalog_id = Some("123456789012".into());
    let t = load(&catalog_with(config)).unwrap().unwrap();
    assert_eq!(t.format, GlueFormat::Parquet);
    assert_eq!(t.location, "s3://bucket/sales/orders");
    assert_eq!(t.table_type.as_deref(), Some("EXTERNAL_TABLE"));
    let names: Vec<_> = t.meta.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "note", "tags", "dt"], "partition keys last");
    assert_eq!(t.meta.columns[0].data_type, DataType::Long);
    assert_eq!(
        t.meta.columns[1].char_varchar.as_deref(),
        Some("varchar(10)")
    );
    assert_eq!(t.partition_columns, ["dt"]);
    assert_eq!(t.meta.column_comments.get("note").unwrap(), "free text");
    assert_eq!(t.meta.ident.namespace, ["sales"]);
    assert!(!t.properties.contains_key("n"), "only string parameters");

    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    let r = &seen[0];
    assert_eq!(r.method, "POST");
    assert_eq!(r.target, "/");
    assert_eq!(r.header("content-type"), Some("application/x-amz-json-1.1"));
    assert_eq!(r.header("accept-encoding"), Some("identity"));
    assert_eq!(r.header("x-amz-security-token"), Some("sess-tok"));
    let body: serde_json::Value = serde_json::from_str(&r.body).unwrap();
    assert_eq!(body["DatabaseName"], "sales");
    assert_eq!(body["Name"], "orders");
    assert_eq!(body["CatalogId"], "123456789012");
    let auth = r.header("authorization").unwrap();
    assert!(
        auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/")
            && auth.contains("/eu-west-1/glue/aws4_request, ")
            && auth.contains(
                "SignedHeaders=content-type;host;x-amz-date;x-amz-security-token;x-amz-target, "
            ),
        "{auth}"
    );
    assert!(!auth.contains(SECRET));
}

#[test]
fn the_signature_covers_the_body_and_the_date_the_request_carries() {
    use crate::sigv4::{Signing, hex, hmac_sha256};
    let server = serve(|_| not_found());
    load(&catalog_of(&server)).unwrap();
    let r = &server.seen()[0];
    let date = r.header("x-amz-date").unwrap();
    assert_eq!(date.len(), 16, "{date}");
    let host = r.header("host").unwrap();
    let expected = Signing {
        method: "POST",
        path: "/",
        query: "",
        host,
        service: "glue",
        region: "eu-west-1",
        date,
        headers: &[
            ("content-type", "application/x-amz-json-1.1"),
            ("x-amz-target", "AWSGlue.GetTable"),
        ],
        body: r.body.as_bytes(),
        access_key_id: "AKIDEXAMPLE",
        secret_access_key: SECRET,
    }
    .authorization();
    assert_eq!(r.header("authorization"), Some(expected.as_str()));
    // A changed body changes the signature.
    let other = Signing {
        method: "POST",
        path: "/",
        query: "",
        host,
        service: "glue",
        region: "eu-west-1",
        date,
        headers: &[
            ("content-type", "application/x-amz-json-1.1"),
            ("x-amz-target", "AWSGlue.GetTable"),
        ],
        body: b"{}",
        access_key_id: "AKIDEXAMPLE",
        secret_access_key: SECRET,
    }
    .authorization();
    assert_ne!(other, expected);
    let _ = (hex(&hmac_sha256(b"k", b"d")), 0);
}

#[test]
fn delta_csv_and_iceberg_tables_expose_format_and_location() {
    for (params, want, location) in [
        (
            r#""spark.sql.sources.provider": "delta""#,
            GlueFormat::Delta,
            "s3://b/t",
        ),
        (
            r#""spark.sql.sources.provider": "CSV""#,
            GlueFormat::Csv,
            "s3://b/t",
        ),
        (
            r#""table_type": "ICEBERG", "metadata_location": "s3://b/t/metadata/00001.metadata.json""#,
            GlueFormat::Iceberg,
            "s3://b/t/metadata/00001.metadata.json",
        ),
    ] {
        let body = table(params, "s3://b/t", "x");
        let server = serve(move |_| Reply::Json(200, body.clone()));
        let t = load(&catalog_of(&server)).unwrap().unwrap();
        assert_eq!(t.format, want, "{params}");
        assert_eq!(t.location, location, "{params}");
    }
}

#[test]
fn a_hive_table_takes_its_format_from_the_input_format_or_serde() {
    let body = table(
        "",
        "s3://b/t",
        "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
    );
    let server = serve(move |_| Reply::Json(200, body.clone()));
    assert_eq!(
        load(&catalog_of(&server)).unwrap().unwrap().format,
        GlueFormat::Parquet
    );
}

#[test]
fn listings_follow_pages_and_send_the_names_in_the_body() {
    let server = serve(|r| {
        let body: serde_json::Value = serde_json::from_str(&r.body).unwrap();
        match (action(r), body.get("NextToken").and_then(|t| t.as_str())) {
            ("GetDatabases", _) => Reply::Json(
                200,
                r#"{"DatabaseList": [{"Name": "default"}, {"Name": "sales"}]}"#.into(),
            ),
            ("GetTables", None) => {
                assert_eq!(body["DatabaseName"], "sales");
                assert_eq!(body["MaxResults"], 100);
                Reply::Json(
                    200,
                    r#"{"TableList": [{"Name": "a"}, {"Name": "b"}], "NextToken": "p 2"}"#.into(),
                )
            }
            ("GetTables", Some("p 2")) => {
                Reply::Json(200, r#"{"TableList": [{"Name": "c"}]}"#.into())
            }
            _ => not_found(),
        }
    });
    let c = catalog_of(&server);
    assert_eq!(c.list_databases().unwrap(), ["default", "sales"]);
    assert_eq!(c.list_tables("sales").unwrap(), ["a", "b", "c"]);
    assert_eq!(server.seen().len(), 3);
}

#[test]
fn an_empty_listing_may_omit_its_array() {
    let server = serve(|_| Reply::Json(200, "{}".into()));
    assert!(catalog_of(&server).list_databases().unwrap().is_empty());
}

#[test]
fn a_listing_that_repeats_its_token_or_never_ends_is_stopped() {
    let server = serve(|_| {
        Reply::Json(
            200,
            r#"{"DatabaseList": [{"Name": "a"}], "NextToken": "same"}"#.into(),
        )
    });
    let e = catalog_of(&server).list_databases().unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogFailure);

    let n = std::sync::atomic::AtomicU64::new(0);
    let server = serve(move |_| {
        let i = n.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Reply::Json(
            200,
            format!(r#"{{"DatabaseList": [{{"Name": "a"}}], "NextToken": "t{i}"}}"#),
        )
    });
    let mut config = config_for(&server);
    config.limits.max_pages = 3;
    let e = catalog_with(config).list_databases().unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogLimitExceeded);
    assert_eq!(server.seen().len(), 3);

    let server = serve(|_| {
        Reply::Json(
            200,
            r#"{"DatabaseList": [{"Name": "a"}, {"Name": "b"}]}"#.into(),
        )
    });
    let mut config = config_for(&server);
    config.limits.max_list_entries = 1;
    let e = catalog_with(config).list_databases().unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogLimitExceeded);

    let long = "x".repeat(5000);
    let server = serve(move |_| {
        Reply::Json(
            200,
            format!(r#"{{"DatabaseList": [], "NextToken": "{long}"}}"#),
        )
    });
    assert!(catalog_of(&server).list_databases().is_err());
}

#[test]
fn an_unknown_table_is_absent_and_the_contract_suite_passes() {
    let server = serve(|_| not_found());
    let c = catalog_of(&server);
    assert!(load(&c).unwrap().is_none());
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(krishiv_plan::analyzer::contract::read_only_contract(&c))
        .unwrap();
    assert!(c.as_write().is_none() && !c.capabilities().writes);
}

#[test]
fn an_error_that_is_not_entity_not_found_is_a_failure_not_absence() {
    for (status, body) in [
        (
            400,
            r#"{"__type": "InvalidInputException", "Message": "x"}"#,
        ),
        (400, r#"{"__type": "AccessDeniedException"}"#),
        (400, "not json"),
        (400, ""),
        (404, r#"{"__type": "EntityNotFoundException"}"#),
        (500, r#"{"__type": "InternalServiceException"}"#),
        (403, r#"{"__type": "UnrecognizedClientException"}"#),
    ] {
        let sent = body.to_owned();
        let server = serve(move |_| Reply::Json(status, sent.clone()));
        let e = load(&catalog_of(&server)).unwrap_err();
        assert_eq!(
            class(&e),
            ErrorClass::KrishivCatalogFailure,
            "{status} {body}"
        );
    }
}

#[test]
fn an_error_status_names_the_catalog_and_table_and_not_the_servers_words_or_the_keys() {
    let server = serve(|_| {
        Reply::Json(
            500,
            r#"{"__type": "InternalServiceException", "Message": "secret=hunter2 at /etc/passwd"}"#
                .into(),
        )
    });
    let mut config = config_for(&server);
    config.credentials = with_token("tok-secret");
    let e = load(&catalog_with(config)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogFailure);
    let text = e.to_string();
    assert!(
        text.contains("`glue`") && text.contains("`orders`"),
        "{text}"
    );
    for leak in ["hunter2", "passwd", "tok-secret", SECRET, "AKIDEXAMPLE"] {
        assert!(!text.contains(leak), "{text}");
    }
}

#[test]
fn formats_and_providers_krishiv_does_not_read_are_table_operation_refusals() {
    for (params, input, note) in [
        (r#""spark.sql.sources.provider": "avro""#, "x", "avro"),
        (
            r#""spark.sql.sources.provider": "a b/c""#,
            "x",
            "unrecognised",
        ),
        (
            "",
            "org.apache.hadoop.mapred.SequenceFileInputFormat",
            "does not read",
        ),
        // A serde is its whole class name, not a part of it.
        (
            "",
            "org.apache.hadoop.mapred.TextInputFormat",
            "does not read",
        ),
        (r#""table_type": "ICEBERG""#, "x", "no metadata_location"),
        (
            r#""spark.sql.sources.provider": "parquet", "spark.sql.sources.schema.numParts": "1""#,
            "x",
            "table properties",
        ),
    ] {
        let body = table(params, "s3://b/t", input);
        let body = if input.contains("Sequence") {
            body.replace(
                "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
            )
        } else if input.contains("TextInput") {
            body.replace(
                "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                "com.example.MyLazySimpleSerDe",
            )
        } else {
            body
        };
        let server = serve(move |_| Reply::Json(200, body.clone()));
        let e = load(&catalog_of(&server)).unwrap_err();
        assert_eq!(
            class(&e),
            ErrorClass::UnsupportedFeatureTableOperation,
            "{params}"
        );
        assert!(e.to_string().contains(note), "{e}");
    }
}

#[test]
fn hive_and_class_name_providers_are_read() {
    for provider in ["hive", "org.apache.spark.sql.parquet"] {
        let params = format!(r#""spark.sql.sources.provider": "{provider}""#);
        let body = table(&params, "s3://b/t", "x");
        let server = serve(move |_| Reply::Json(200, body.clone()));
        assert!(load(&catalog_of(&server)).is_ok(), "{provider}");
    }
}

#[test]
fn views_are_refused_before_the_location_check() {
    let body = table(
        r#""spark.sql.sources.provider": "parquet""#,
        "file:///etc/x",
        "x",
    )
    .replace("EXTERNAL_TABLE", "VIRTUAL_VIEW");
    let server = serve(move |_| Reply::Json(200, body.clone()));
    let e = load(&catalog_of(&server)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::UnsupportedFeatureTableOperation);
    assert!(e.to_string().contains("VIRTUAL_VIEW"), "{e}");
}

#[test]
fn a_location_the_rules_refuse_is_a_catalog_fault_that_never_names_it() {
    for location in [
        "file:///etc/shadow",
        "s3://k:s3cret@bucket/t",
        "s3://b/../x",
        "relative/path",
        "",
    ] {
        let body = table(r#""spark.sql.sources.provider": "delta""#, location, "x");
        let server = serve(move |_| Reply::Json(200, body.clone()));
        let e = load(&catalog_of(&server)).unwrap_err();
        assert_eq!(
            class(&e),
            ErrorClass::KrishivCatalogLocationRefused,
            "{location:?}"
        );
        let text = e.to_string();
        for leak in ["shadow", "s3cret", "relative"] {
            assert!(!text.contains(leak), "{text}");
        }
    }
}

#[test]
fn a_redirect_is_not_followed() {
    let elsewhere = serve(|_| Reply::Json(200, "{}".into()));
    let target = format!("{}/x", elsewhere.base);
    let server = serve(move |_| {
        Reply::Raw(
            format!("HTTP/1.1 302 Found\r\nLocation: {target}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .into_bytes(),
        )
    });
    let e = load(&catalog_of(&server)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogFailure);
    assert!(
        elsewhere.seen().is_empty(),
        "the redirect target was contacted"
    );
}

#[test]
fn a_stalled_server_is_cut_at_the_request_timeout() {
    let server = serve(|_| Reply::Stall(Duration::from_secs(5)));
    let mut config = config_for(&server);
    config.limits.request_timeout = Duration::from_millis(300);
    let started = std::time::Instant::now();
    let e = load(&catalog_with(config)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogFailure);
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[test]
fn oversize_deep_and_compressed_responses_are_refused() {
    let big = table(
        r#""spark.sql.sources.provider": "parquet""#,
        "s3://b/t",
        "x",
    );
    let server = serve(move |_| Reply::Json(200, big.clone()));
    let mut config = config_for(&server);
    config.limits.max_response_bytes = 100;
    let e = load(&catalog_with(config)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogLimitExceeded);

    let deep = format!("{}1{}", "[".repeat(200), "]".repeat(200));
    let server = serve(move |_| Reply::Json(200, deep.clone()));
    let e = load(&catalog_of(&server)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogLimitExceeded);

    let server = serve(|_| {
        Reply::Raw(
            b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"
                .to_vec(),
        )
    });
    let e = load(&catalog_of(&server)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogFailure);
}

#[test]
fn a_table_wider_than_max_columns_is_refused() {
    let server = serve(|_| {
        Reply::Json(
            200,
            table(
                r#""spark.sql.sources.provider": "parquet""#,
                "s3://b/t",
                "x",
            ),
        )
    });
    let mut config = config_for(&server);
    config.limits.max_columns = 3;
    let e = load(&catalog_with(config)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogLimitExceeded);
}

#[test]
fn an_unusable_column_type_stays_out_of_the_error() {
    let body = table(
        r#""spark.sql.sources.provider": "parquet""#,
        "s3://b/t",
        "x",
    )
    .replace("array<string>", "wibble<secret=hunter2>");
    let server = serve(move |_| Reply::Json(200, body.clone()));
    let e = load(&catalog_of(&server)).unwrap_err();
    assert!(!e.to_string().contains("hunter2"), "{e}");
}

#[test]
fn the_catalog_trait_folds_names_and_has_no_versions_temporary_or_nested_names() {
    let server = serve(|r| {
        let body: serde_json::Value = serde_json::from_str(&r.body).unwrap();
        // Glue stores lower-case names: the request must carry them so.
        assert_eq!(body["DatabaseName"], "sales");
        assert_eq!(body["Name"], "orders");
        Reply::Json(
            200,
            table(
                r#""spark.sql.sources.provider": "parquet""#,
                "s3://b/t",
                "x",
            ),
        )
    });
    let c = catalog_of(&server);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let ident = |ns: &[&str], name: &str| TableIdent {
        catalog: "glue".into(),
        namespace: ns.iter().map(|s| (*s).to_owned()).collect(),
        name: name.to_owned(),
    };
    let form = NameForm {
        case_sensitive: true,
        qualified: true,
        temporary_only: false,
    };
    let meta = rt
        .block_on(c.load_table(&ident(&["Sales"], "Orders"), None, form))
        .unwrap();
    assert!(meta.is_some());
    assert!(c.single_part_namespace());
    for id in [ident(&[], "orders"), ident(&["a", "b"], "orders")] {
        assert!(
            rt.block_on(c.load_table(&id, None, form))
                .unwrap()
                .is_none()
        );
    }
    let temporary = NameForm {
        case_sensitive: true,
        qualified: true,
        temporary_only: true,
    };
    assert!(
        rt.block_on(c.load_table(&ident(&["sales"], "orders"), None, temporary))
            .unwrap()
            .is_none()
    );
    assert_eq!(server.seen().len(), 1, "only the first lookup reached Glue");
}

#[test]
fn a_server_that_trickles_bytes_is_cut_at_the_deadline() {
    let body = table(
        r#""spark.sql.sources.provider": "parquet""#,
        "s3://b/t",
        "x",
    );
    let server = serve(move |_| Reply::Trickle(body.clone(), Duration::from_millis(40)));
    let mut config = config_for(&server);
    config.limits.request_timeout = Duration::from_millis(300);
    let started = std::time::Instant::now();
    let e = load(&catalog_with(config)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogFailure);
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[test]
fn an_error_type_header_alone_makes_a_table_absent() {
    let body = r#"{"Message": "Table not found"}"#;
    let raw = format!(
        "HTTP/1.1 400 Bad Request\r\ncontent-type: application/x-amz-json-1.1\r\nx-amzn-errortype: EntityNotFoundException:http://internal.amazon.com/coral/\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let server = serve(move |_| Reply::Raw(raw.clone().into_bytes()));
    assert!(load(&catalog_of(&server)).unwrap().is_none());
}

#[test]
fn a_listing_that_is_not_an_object_is_a_failure() {
    let server = serve(|_| Reply::Json(200, "[]".into()));
    let e = catalog_of(&server).list_databases().unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogFailure);
}

#[test]
fn a_spark_schema_property_that_is_not_a_string_is_a_failure() {
    let server = serve(|_| {
        Reply::Json(
            200,
            table(
                r#""spark.sql.sources.provider": "parquet", "spark.sql.sources.schema": 7"#,
                "s3://b/t",
                "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            ),
        )
    });
    let e = load(&catalog_of(&server)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogFailure);
}

#[test]
fn a_malformed_varchar_length_is_a_failure() {
    let server = serve(|_| {
        Reply::Json(
            200,
            table(
                "",
                "s3://b/t",
                "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            )
            .replace("varchar(10)", "varchar(not_a_length)"),
        )
    });
    let e = load(&catalog_of(&server)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogFailure);
}

#[test]
fn the_declaration_is_checked_at_construction() {
    let key = || SecretString::new(SECRET);
    assert!(GlueConfig::new("eu-west-1", "", key()).is_err());
    assert!(GlueConfig::new("eu-west-1", "AKID", SecretString::new("")).is_err());
    let cn = GlueConfig::new("cn-north-1", "AKID", key()).unwrap();
    assert_eq!(
        cn.endpoint.as_str(),
        "https://glue.cn-north-1.amazonaws.com.cn/"
    );
    let limits = super::GlueLimits {
        request_timeout: Duration::MAX,
        ..super::GlueLimits::default()
    };
    assert!(limits.validate().is_err());
    let mut limits = super::GlueLimits {
        max_depth: 128,
        ..super::GlueLimits::default()
    };
    assert!(limits.validate().is_err());
    limits.max_depth = 127;
    assert!(limits.validate().is_ok());
}

/// Java's `IcebergToGlueConverter` keeps the columns of an Iceberg table's earlier schemas, marked
/// `iceberg.field.current = false`: they are not the table's columns.
#[test]
fn columns_of_earlier_iceberg_schemas_are_left_out() {
    let answer = r#"{"Table": {"Name": "orders", "DatabaseName": "sales", "TableType": "EXTERNAL_TABLE",
        "StorageDescriptor": {"Columns": [
            {"Name": "id", "Type": "bigint", "Parameters": {"iceberg.field.current": "true"}},
            {"Name": "old", "Type": "string", "Parameters": {"iceberg.field.current": "false"}},
            {"Name": "note", "Type": "string"}
          ], "Location": "s3://bucket/sales/orders"},
        "Parameters": {"table_type": "ICEBERG", "metadata_location": "s3://bucket/sales/orders/metadata/00001.metadata.json"}}}"#;
    let server = serve(move |r| match action(r) {
        "GetTable" => Reply::Json(200, answer.to_owned()),
        _ => not_found(),
    });
    let t = load(&catalog_of(&server)).unwrap().unwrap();
    let names: Vec<_> = t.meta.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "note"]);
}

/// Only an Iceberg table's columns are filtered by `iceberg.field.current`: a Parquet table keeps them all.
#[test]
fn the_iceberg_marker_on_a_column_of_another_table_is_ignored() {
    let answer = r#"{"Table": {"Name": "orders", "DatabaseName": "sales", "TableType": "EXTERNAL_TABLE",
        "StorageDescriptor": {"Columns": [
            {"Name": "id", "Type": "bigint", "Parameters": {"iceberg.field.current": "true"}},
            {"Name": "old", "Type": "string", "Parameters": {"iceberg.field.current": "false"}},
            {"Name": "note", "Type": "string"}
          ], "Location": "s3://bucket/sales/orders"},
        "Parameters": {"spark.sql.sources.provider": "parquet"}}}"#;
    let server = serve(move |r| match action(r) {
        "GetTable" => Reply::Json(200, answer.to_owned()),
        _ => not_found(),
    });
    let t = load(&catalog_of(&server)).unwrap().unwrap();
    let names: Vec<_> = t.meta.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "old", "note"]);
}

/// The declared test keys with a session token.
fn with_token(token: &str) -> GlueCredentials {
    GlueCredentials::Static(AwsKeys {
        access_key_id: "AKIDEXAMPLE".into(),
        secret_access_key: SecretString::new(SECRET),
        session_token: Some(SecretString::new(token)),
    })
}

fn chain(vars: &[(&str, &str)], clients: Option<&SharedHttpClients>) -> GlueCredentials {
    let vars = vars.iter().map(|(k, v)| ((*k).into(), (*v).into()));
    GlueCredentials::Chain(
        AwsCredentialChain::from_vars(vars, "eu-west-1", "glue", "(test)", clients).unwrap(),
    )
}

/// The chain of a container whose role is served at `uri`, with the token in `token`.
fn container_role(
    uri: &str,
    token: &std::path::Path,
    clients: Option<&SharedHttpClients>,
) -> GlueCredentials {
    chain(
        &[
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", uri),
            (
                "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
                token.to_str().unwrap(),
            ),
        ],
        clients,
    )
}

#[test]
fn a_request_is_signed_with_the_keys_the_process_has() {
    let server = serve(|_| not_found());
    let mut config = config_for(&server);
    config.credentials = chain(
        &[
            ("AWS_ACCESS_KEY_ID", "ASIAPROCESS"),
            ("AWS_SECRET_ACCESS_KEY", "s"),
            ("AWS_SESSION_TOKEN", "process-tok"),
        ],
        None,
    );
    assert!(load(&catalog_with(config)).unwrap().is_none());
    let seen = server.seen();
    let auth = seen[0].header("authorization").unwrap();
    assert!(auth.contains("Credential=ASIAPROCESS/"), "{auth}");
    assert_eq!(seen[0].header("x-amz-security-token"), Some("process-tok"));
}

/// The container service gives temporary keys; Glue is asked only once they arrived.
#[test]
fn keys_fetched_from_a_container_role_sign_the_request() {
    let role = serve(|_| {
        Reply::Json(
            200,
            r#"{"AccessKeyId": "ASIAROLE", "SecretAccessKey": "s", "Token": "role-tok",
                "Expiration": "2099-01-01T00:00:00Z"}"#
                .into(),
        )
    });
    let token = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(token.path(), "pod-token").unwrap();
    let server = serve(|_| not_found());
    let mut config = config_for(&server);
    config.credentials = container_role(&role.base, token.path(), None);
    let catalog = catalog_with(config);
    assert!(load(&catalog).unwrap().is_none());
    assert!(load(&catalog).unwrap().is_none());
    assert_eq!(role.seen().len(), 1, "the keys are kept until they expire");
    let seen = server.seen();
    assert_eq!(seen.len(), 2);
    for r in &seen {
        assert!(
            r.header("authorization")
                .unwrap()
                .contains("Credential=ASIAROLE/")
        );
        assert_eq!(r.header("x-amz-security-token"), Some("role-tok"));
    }
}

/// No keys: the error says what to set, not what the metadata service said, and Glue is not asked.
#[test]
fn a_process_without_credentials_is_told_what_to_set() {
    let role = serve(|_| Reply::Json(404, "hunter2".into()));
    let server = serve(|_| not_found());
    let mut config = config_for(&server);
    config.credentials = chain(&[("AWS_METADATA_ENDPOINT", role.base.as_str())], None);
    let e = load(&catalog_with(config)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivCatalogFailure);
    let text = e.to_string();
    assert!(
        text.contains("option.accessKeyId") && text.contains("`glue`"),
        "{text}"
    );
    assert!(!text.contains("hunter2"), "{text}");
    assert!(server.seen().is_empty());
}

/// The chain's own requests obey the egress policy too: a private address is refused, by name.
#[test]
fn the_egress_policy_holds_for_the_credential_service() {
    let role = serve(|_| Reply::Json(200, "{}".into()));
    let token = tempfile::NamedTempFile::new().unwrap();
    let policy = EgressPolicy::new(
        PrivateAddresses::Deny,
        Vec::new(),
        ProviderEndpoints::default(),
    );
    let clients = SharedHttpClients::with_egress(PolicyConnector::new(
        policy.scope(Vec::<String>::new()),
        Redirects::None,
        None,
    ));
    let server = serve(|_| not_found());
    let mut config = config_for(&server);
    config.credentials = container_role(&role.base, token.path(), Some(&clients));
    let e = load(&catalog_with(config)).unwrap_err();
    assert!(e.to_string().contains("egress policy"), "{e}");
    assert!(role.seen().is_empty() && server.seen().is_empty());
}

/// Keys that ran out are fetched again before the next request, which is signed with the new ones.
#[test]
fn expired_role_keys_are_fetched_again() {
    let mut fetched = 0;
    let role = serve(move |_| {
        fetched += 1;
        let (id, until) = if fetched == 1 {
            ("ASIAFIRST", "2000-01-01T00:00:00Z")
        } else {
            ("ASIANEXT", "2099-01-01T00:00:00Z")
        };
        let keys =
            json!({"AccessKeyId": id, "SecretAccessKey": "s", "Token": "t", "Expiration": until});
        Reply::Json(200, keys.to_string())
    });
    let token = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(token.path(), "pod-token").unwrap();
    let server = serve(|_| not_found());
    let mut config = config_for(&server);
    config.credentials = container_role(&role.base, token.path(), None);
    let catalog = catalog_with(config);
    for _ in 0..3 {
        assert!(load(&catalog).unwrap().is_none());
    }
    assert_eq!(role.seen().len(), 2);
    let signed_with = ["ASIAFIRST", "ASIANEXT", "ASIANEXT"];
    let seen = server.seen();
    assert_eq!(seen.len(), signed_with.len());
    for (r, id) in seen.iter().zip(signed_with) {
        let auth = r.header("authorization").unwrap();
        assert!(auth.contains(&format!("Credential={id}/")), "{auth}");
    }
}

/// A silent credential service is a credentials error, not a Glue request that may have landed.
#[test]
fn a_silent_credential_service_is_not_a_sent_request() {
    let role = serve(|_| Reply::Stall(Duration::from_secs(2)));
    let token = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(token.path(), "pod-token").unwrap();
    let server = serve(|_| not_found());
    let mut config = config_for(&server);
    config.limits.request_timeout = Duration::from_millis(300);
    config.credentials = container_role(&role.base, token.path(), None);
    let e = GlueClient::new("glue", config)
        .unwrap()
        .update_table("db", &json!({"Name": "t"}), None, true)
        .unwrap_err();
    assert!(matches!(e, GlueError::Credentials(_)), "{e:?}");
    assert!(!e.was_sent());
    assert!(server.seen().is_empty());
}

/// The address the process environment gives for the credential service is allowed, private or not.
#[test]
fn the_egress_policy_allows_the_declared_credential_service() {
    let role = serve(|_| {
        let keys = json!({"AccessKeyId": "ASIAROLE", "SecretAccessKey": "s", "Token": "t",
            "Expiration": "2099-01-01T00:00:00Z"});
        Reply::Json(200, keys.to_string())
    });
    let token = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(token.path(), "pod-token").unwrap();
    let policy = EgressPolicy::new(
        PrivateAddresses::Deny,
        Vec::new(),
        ProviderEndpoints::from_env(|k| {
            (k == "AWS_CONTAINER_CREDENTIALS_FULL_URI").then(|| role.base.clone())
        }),
    );
    let clients = SharedHttpClients::with_egress(PolicyConnector::new(
        policy.scope(Vec::<String>::new()),
        Redirects::None,
        None,
    ));
    let server = serve(|_| not_found());
    let mut config = config_for(&server);
    config.credentials = container_role(&role.base, token.path(), Some(&clients));
    assert!(load(&catalog_with(config)).unwrap().is_none());
    assert_eq!(role.seen().len(), 1);
    let seen = server.seen();
    let auth = seen[0].header("authorization").unwrap();
    assert!(auth.contains("Credential=ASIAROLE/"), "{auth}");
}
