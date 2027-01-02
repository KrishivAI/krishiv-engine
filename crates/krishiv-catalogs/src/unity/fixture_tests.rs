// SPDX-License-Identifier: Apache-2.0
//! Acceptance against a real open-source Unity Catalog server (v0.7.0). Runs only when `KRISHIV_UNITY_URL` names one;
//! `tests/scripts/unity_catalog_fixture.sh` starts a throw-away container and sets it. The test creates what it reads
//! with plain HTTP (the client is read-only). Lines starting `probe:` record behaviour later work depends on and
//! assert nothing.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use url::Url;

use super::{RestCaller, UnityCatalog, UnityClient, UnityConfig, UnityFormat};
use crate::location::{LocationPolicy, LocationRule};

/// The seeded tables name the server's own local disk (`file:`), which a remote catalog may never name in
/// production; this acceptance is about the wire, so it accepts any location.
struct AnyLocation;

impl LocationPolicy for AnyLocation {
    fn check(&self, _: &str) -> Result<(), LocationRule> {
        Ok(())
    }
}

/// One request over a fresh connection; returns the status and the body, read to its own end: the server keeps the
/// connection open for seconds after it.
pub(crate) fn call(base: &Url, method: &str, path: &str, body: &str) -> (u16, String) {
    let host = format!(
        "{}:{}",
        base.host_str().unwrap(),
        base.port_or_known_default().unwrap()
    );
    let mut s = TcpStream::connect(&host).unwrap();
    // A server that accepts and goes quiet fails the test; it does not hang the nightly job.
    let deadline = Some(std::time::Duration::from_secs(30));
    s.set_read_timeout(deadline).unwrap();
    s.set_write_timeout(deadline).unwrap();
    write!(
        s,
        "{method} /api/2.1/unity-catalog{path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut reader = BufReader::new(s);
    let line = |reader: &mut BufReader<TcpStream>| {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        line.trim_end().to_owned()
    };
    let status = line(&mut reader);
    let status = status.split_whitespace().nth(1).unwrap().parse().unwrap();
    let (mut length, mut chunked) = (None, false);
    loop {
        let header = line(&mut reader).to_ascii_lowercase();
        match header.split_once(':') {
            Some(("content-length", v)) => length = v.trim().parse().ok(),
            Some(("transfer-encoding", v)) => chunked = v.trim() == "chunked",
            Some(_) => {}
            None => break,
        }
    }
    let mut body = Vec::new();
    if chunked {
        loop {
            let size = u64::from_str_radix(&line(&mut reader), 16).unwrap();
            if size == 0 {
                break;
            }
            (&mut reader).take(size).read_to_end(&mut body).unwrap();
            line(&mut reader);
        }
    } else {
        let length = length.unwrap_or(u64::MAX);
        reader.take(length).read_to_end(&mut body).unwrap();
    }
    (status, String::from_utf8(body).unwrap())
}

/// Creates an entity; 409 (it is there from an earlier run) is as good as 200.
pub(crate) fn create(base: &Url, path: &str, body: &str) {
    let (status, answer) = call(base, "POST", path, body);
    assert!(
        status == 200 || status == 409 || answer.contains("ALREADY_EXISTS"),
        "{path}: {status} {answer}"
    );
}

fn table_body(name: &str, table_type: &str, format: &str) -> String {
    format!(
        r#"{{"name": "{name}", "catalog_name": "krishiv_acc", "schema_name": "s", "table_type": "{table_type}",
        "data_source_format": "{format}", "storage_location": "file:///tmp/krishiv_acc/{name}",
        "columns": [
          {{"name": "a", "type_text": "bigint", "type_name": "LONG", "position": 0, "nullable": true,
            "type_json": "{{\"name\":\"a\",\"type\":\"long\",\"nullable\":true,\"metadata\":{{}}}}"}},
          {{"name": "p", "type_text": "string", "type_name": "STRING", "position": 1, "nullable": true,
            "partition_index": 0,
            "type_json": "{{\"name\":\"p\",\"type\":\"string\",\"nullable\":true,\"metadata\":{{}}}}"}}
        ]}}"#
    )
}

#[test]
fn fixture_lists_and_loads_what_the_uc_server_holds() {
    let Ok(base) = std::env::var("KRISHIV_UNITY_URL") else {
        return;
    };
    let base = Url::parse(&base).unwrap();
    create(&base, "/catalogs", r#"{"name": "krishiv_acc"}"#);
    create(
        &base,
        "/schemas",
        r#"{"name": "s", "catalog_name": "krishiv_acc"}"#,
    );
    create(&base, "/tables", &table_body("d", "EXTERNAL", "DELTA"));
    create(&base, "/tables", &table_body("q", "EXTERNAL", "PARQUET"));
    // v0.7.0 refuses to create a native Iceberg table over this API (`UNSUPPORTED_TABLE_FORMAT`, 400): the table
    // exists only on a server that accepts one, and the checks on it run only then.
    let (status, answer) = call(
        &base,
        "POST",
        "/tables",
        &table_body("i", "EXTERNAL", "ICEBERG"),
    );
    let has_iceberg = status == 200 || status == 409 || answer.contains("ALREADY_EXISTS");
    if !has_iceberg {
        assert!(
            answer.contains("UNSUPPORTED_TABLE_FORMAT"),
            "/tables: {status} {answer}"
        );
        eprintln!("probe: native iceberg table create: HTTP {status} {answer}");
    }

    let mut config = UnityConfig::new(base.as_str(), "krishiv_acc").unwrap();
    config.allow_http = true;
    let catalog = UnityCatalog::new("fixture", config, Arc::new(AnyLocation)).unwrap();

    assert!(catalog.list_schemas().unwrap().contains(&"s".to_owned()));
    let mut tables = catalog.list_tables("s").unwrap();
    tables.sort();
    let expected: &[&str] = if has_iceberg {
        &["d", "i", "q"]
    } else {
        &["d", "q"]
    };
    assert_eq!(tables, expected);

    for (name, format) in [("d", UnityFormat::Delta), ("q", UnityFormat::Parquet)] {
        let t = catalog.load("s", name).unwrap().unwrap();
        assert_eq!(t.format, format);
        assert_eq!(t.table_type.as_deref(), Some("EXTERNAL"));
        assert!(t.location.ends_with(name), "{}", t.location);
        assert_eq!(t.partition_columns, ["p"]);
        let columns: Vec<&str> = t.meta.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(columns, ["a", "p"]);
    }
    if has_iceberg {
        assert_eq!(
            catalog.load("s", "i").unwrap_err().error_class(),
            ErrorClass::UnsupportedFeatureTableOperation
        );
    }

    // The two 404 codes the client reads as absence.
    assert!(catalog.load("s", "absent").unwrap().is_none());
    assert!(catalog.load("absent", "d").unwrap().is_none());

    // A UC catalog the server lacks is a failure, never an empty catalog.
    let mut other = UnityConfig::new(base.as_str(), "krishiv_absent").unwrap();
    other.allow_http = true;
    let other = UnityCatalog::new("fixture", other, Arc::new(AnyLocation)).unwrap();
    assert!(other.load("s", "d").is_err());
    assert!(other.list_schemas().is_err());

    // The server pages by the names the client follows.
    let (status, page) = call(
        &base,
        "GET",
        "/tables?catalog_name=krishiv_acc&schema_name=s&max_results=1",
        "",
    );
    assert_eq!(status, 200, "{page}");
    assert!(page.contains("\"next_page_token\":\""), "{page}");

    #[cfg(feature = "iceberg-rest")]
    iceberg_rest_endpoint(&base);

    drop_by_rename(&base, &catalog);

    probes(&base);
}

/// The server lists the rename route, and `DROP TABLE` through it leaves nothing registered.
fn drop_by_rename(base: &Url, catalog: &UnityCatalog) {
    let caller = RestCaller::server();
    let mut config = UnityConfig::new(base.as_str(), "krishiv_acc").unwrap();
    config.allow_http = true;
    let client = UnityClient::new("fixture", config).unwrap();
    assert!(client.renames_tables_as(&caller).unwrap());
    create(base, "/tables", &table_body("gone", "EXTERNAL", "DELTA"));
    let schema = ["s".to_owned()];
    assert!(catalog.drop_table_as(&caller, &schema, "gone").unwrap());
    assert!(!catalog.drop_table_as(&caller, &schema, "gone").unwrap());
    let left = catalog.list_tables("s").unwrap();
    assert!(
        !left
            .iter()
            .any(|t| t == "gone" || t.starts_with("__krishiv_drop_")),
        "{left:?}"
    );
}

/// What UC's Iceberg REST endpoint must do for the Iceberg client a declared catalog reads it with (UC-4): take the
/// UC catalog as `warehouse`, route by the prefix it answers, list the schemas, and call a table with no Iceberg
/// metadata absent.
#[cfg(feature = "iceberg-rest")]
fn iceberg_rest_endpoint(base: &Url) {
    let uri = format!(
        "{}/api/2.1/unity-catalog/iceberg",
        base.as_str().trim_end_matches('/')
    );
    let mut config = crate::iceberg_rest::RestConfig::new(&uri).unwrap();
    config.warehouse = Some("krishiv_acc".to_owned());
    config.allow_http = true;
    let client =
        crate::iceberg_rest::RestClient::new("fixture", config, Arc::new(AnyLocation)).unwrap();
    let namespaces = client.list_namespaces(&[]).unwrap().unwrap();
    assert!(namespaces.contains(&vec!["s".to_owned()]), "{namespaces:?}");
    assert!(client.load_table(&["s".to_owned()], "i").unwrap().is_none());
}

/// What the server does with calls Krishiv does not make yet; printed for the job log.
fn probes(base: &Url) {
    for (label, method, path, body) in [
        (
            "iceberg-rest config",
            "GET",
            "/iceberg/v1/config?warehouse=krishiv_acc",
            String::new(),
        ),
        (
            "missing table",
            "GET",
            "/tables/krishiv_acc.s.absent",
            String::new(),
        ),
        (
            "missing catalog",
            "GET",
            "/tables/krishiv_absent.s.d",
            String::new(),
        ),
        ("table d", "GET", "/tables/krishiv_acc.s.d", String::new()),
        (
            "temporary-table-credentials",
            "POST",
            "/temporary-table-credentials",
            r#"{"table_id": "00000000-0000-0000-0000-000000000000", "operation": "READ"}"#
                .to_owned(),
        ),
        (
            "staging-tables (managed create)",
            "POST",
            "/staging-tables",
            r#"{"name": "m", "catalog_name": "krishiv_acc", "schema_name": "s"}"#.to_owned(),
        ),
        ("view", "POST", "/tables", table_body("v", "VIEW", "DELTA")),
        (
            "delta config",
            "GET",
            "/delta/v1/config?catalog=krishiv_acc&protocol-versions=1.0",
            String::new(),
        ),
        (
            "rename of a missing table",
            "POST",
            "/delta/v1/catalogs/krishiv_acc/schemas/s/tables/absent/rename",
            r#"{"new-name": "absent2"}"#.to_owned(),
        ),
        (
            "rename to a taken name",
            "POST",
            "/delta/v1/catalogs/krishiv_acc/schemas/s/tables/d/rename",
            r#"{"new-name": "q"}"#.to_owned(),
        ),
    ] {
        let (status, answer) = call(base, method, path, &body);
        eprintln!("probe: {label}: HTTP {status} {answer}");
    }
}
