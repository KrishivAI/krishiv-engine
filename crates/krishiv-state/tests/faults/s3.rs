// SPDX-License-Identifier: Apache-2.0
//! The S3-compatible server that `KRISHIV_TEST_S3_ENDPOINT` names (credentials `minioadmin`/`minioadmin`, bucket
//! `krishiv-test`, as `tests/scripts/object_store_emulators.sh` starts it), through the engine's own store registry.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_store::{StoreRegistry, parse_object_url};
use object_store::ObjectStore;

/// A new client of the server, or `None` when the variable is not set. It needs `--features krishiv-store/cloud`.
pub(crate) fn connect() -> Option<Arc<dyn ObjectStore>> {
    let endpoint = std::env::var("KRISHIV_TEST_S3_ENDPOINT")
        .ok()
        .filter(|v| !v.is_empty())?;
    let settings: BTreeMap<String, String> = [
        ("fs.s3a.endpoint", endpoint.as_str()),
        ("fs.s3a.access.key", "minioadmin"),
        ("fs.s3a.secret.key", "minioadmin"),
        ("fs.s3a.path.style.access", "true"),
        ("fs.s3a.endpoint.region", "us-east-1"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect();
    let store = parse_object_url("s3a://krishiv-test/state")
        .and_then(|url| StoreRegistry::new(Arc::new(settings)).store(&url));
    Some(store.unwrap_or_else(|e| panic!("the S3 store: {e:?}")))
}
