// SPDX-License-Identifier: Apache-2.0
//! External catalogs behind `krishiv_plan`'s `Catalog` trait (layer L5; design P3-lakehouse §2.3, §3, §5.6): the
//! Hive metastore, Iceberg REST, Unity Catalog, AWS Glue and Lance Namespace. A catalog is input, not a trusted party: every location it
//! returns goes through [`location`] before anything reads it.

#![forbid(unsafe_code)]

#[cfg(any(
    feature = "iceberg-rest",
    feature = "unity",
    feature = "lance-namespace"
))]
mod auth;
#[cfg(feature = "session")]
pub mod declared;
#[cfg(feature = "glue")]
pub mod glue;
#[cfg(feature = "hive")]
pub mod hive;
#[cfg(any(
    feature = "iceberg-rest",
    feature = "unity",
    feature = "lance-namespace"
))]
mod http;
#[cfg(test)]
#[cfg(any(
    feature = "iceberg-rest",
    feature = "unity",
    feature = "lance-namespace",
    feature = "glue"
))]
mod http_test_server;
#[cfg(feature = "iceberg-rest")]
pub mod iceberg_rest;
#[cfg(feature = "lance-namespace")]
pub mod lance_namespace;
pub mod location;
#[cfg(any(test, feature = "testing"))]
#[cfg(feature = "session")]
#[expect(
    clippy::unwrap_used,
    reason = "a test server: a poisoned lock or a failed bind ends the test"
)]
#[cfg_attr(
    not(feature = "testing"),
    expect(
        unreachable_pub,
        reason = "`pub` for the `testing` re-export; without that feature only this crate's tests use it"
    )
)]
mod s3_test_server;
#[cfg(any(feature = "iceberg-rest", feature = "glue"))]
mod sigv4;

/// Test helpers for other crates' tests (feature `testing`; never in a product build).
#[cfg(feature = "testing")]
pub mod testing {
    pub use crate::s3_test_server::{S3Seen, S3Server, serve_s3, write_s3_table};
}
#[cfg(feature = "sqlite")]
pub mod iceberg_sql;
#[cfg(feature = "sqlite")]
pub mod sqlite;
#[cfg(feature = "unity")]
pub mod unity;
