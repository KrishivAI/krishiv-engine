// SPDX-License-Identifier: Apache-2.0
//! The Hive metastore catalog (feature `hive`; design P3-lakehouse §2.3): the hand-written structs of
//! `hive_metastore.thrift` ([`types`]) and a blocking client of its read calls ([`client`]), over the plain
//! `thrift` runtime, and [`catalog::HiveCatalog`], the read-only `Catalog` over it. The write calls (IF-2 PR 3,
//! design `0.4-hms-glue.md` §4) are [`mod@write`], over [`value::TValue`], a Thrift value kept field for field so an
//! `alter_table` sends back what it did not change.

pub mod catalog;
pub mod client;
#[cfg(test)]
pub(crate) mod fake_metastore;
// Not in a build yet: the Kerberos context that calls these two comes with the feature `kerberos`.
#[cfg(test)]
mod keytab;
pub mod limits;
#[cfg(test)]
mod sasl;
#[cfg(test)]
pub(crate) mod test_server;
pub mod types;
pub mod value;
pub mod write;
