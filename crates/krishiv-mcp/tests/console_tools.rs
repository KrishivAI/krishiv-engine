// SPDX-License-Identifier: Apache-2.0
//! The console's MCP page (`ui/apps/console/src/mcp-tools.json`) lists the tools this server registers, in
//! `tools/list` order, with the first part of each description, and the limits this server applies. A tool added
//! here without the console file (or a changed cap) fails this test, the way the route manifest test works.
#![expect(clippy::unwrap_used, reason = "test code")]

use krishiv_mcp::status_tool;
use krishiv_mcp::tools::{
    DEFAULT_GATE_BYTES, DEFAULT_MAX_SECONDS, MAX_RUNNING, QUEUE_DEPTH, definitions,
};
use krishiv_session::agent::{DEFAULT_MAX_BYTES, DEFAULT_MAX_CELL_CHARS, DEFAULT_MAX_ROWS};
use serde_json::Value;

fn console_file() -> Value {
    let dir = env!("CARGO_MANIFEST_DIR");
    let text =
        std::fs::read_to_string(format!("{dir}/../../ui/apps/console/src/mcp-tools.json")).unwrap();
    serde_json::from_str(&text).unwrap()
}

#[test]
fn console_lists_the_registered_tools() {
    let file = console_file();
    let listed: Vec<(String, String)> = file["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            (
                t["name"].as_str().unwrap().to_owned(),
                t["description"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let status = status_tool();
    let mut served = vec![(
        status.name.to_string(),
        status.description.unwrap_or_default().to_string(),
    )];
    served.extend(definitions().into_iter().map(|(n, d, _)| (n.to_owned(), d)));
    let names = |v: &[(String, String)]| v.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>();
    assert_eq!(
        names(&listed),
        names(&served),
        "mcp-tools.json and the server list different tools"
    );
    for ((name, short), (_, full)) in listed.iter().zip(&served) {
        assert!(
            full.starts_with(short.as_str()),
            "{name}: the console says {short:?}, the server {full:?}"
        );
    }
    // Every tool today is a read on both servers, and no setting turns one on (design/0.4-mcp-split.md §2.1). A
    // tool behind a switch comes with a server built both ways here: on, the full list; off, only the switched missing.
    for t in file["tools"].as_array().unwrap() {
        assert_eq!(t["class"], "read", "{t}");
        assert_eq!(t["server"], "both", "{t}");
        assert_eq!(t.get("switch"), Some(&Value::Null), "{t}");
        assert!(t["data"].is_boolean() || t["data"].is_string(), "{t}");
    }
}

#[test]
fn console_shows_the_server_limits() {
    let limits = &console_file()["limits"];
    let n = |k: &str| limits[k].as_u64().unwrap();
    assert_eq!(n("max_rows"), DEFAULT_MAX_ROWS as u64);
    assert_eq!(n("max_bytes"), DEFAULT_MAX_BYTES as u64);
    assert_eq!(n("max_cell_chars"), DEFAULT_MAX_CELL_CHARS as u64);
    assert_eq!(limits["max_seconds"].as_f64().unwrap(), DEFAULT_MAX_SECONDS);
    assert_eq!(n("heavy_scan_bytes"), DEFAULT_GATE_BYTES);
    assert_eq!(n("running"), MAX_RUNNING as u64);
    assert_eq!(n("queued"), QUEUE_DEPTH as u64);
}
