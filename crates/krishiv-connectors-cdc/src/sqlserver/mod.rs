// SPDX-License-Identifier: Apache-2.0
//! Change capture from SQL Server and Azure SQL (design 0.4-sqlserver-cdc).
//!
//! The server's own capture job writes the changes of a table into a change table; Krishiv reads that table with
//! queries. There is no log to read and nothing to spool: a unit of work is a range of commits, and reading it again
//! gives the same rows for as long as the server keeps them. Krishiv changes nothing on the server.
//!
//! Not yet run against a real server: the statements and the server's answers in the tests come from its documentation.

#![expect(
    clippy::result_large_err,
    reason = "errors name the table, the position and the columns, and are built only when a source fails"
)]

pub mod checks;
pub mod columns;
pub mod copy;
mod ddl;
mod feed;
pub mod position;
pub mod query;
pub mod rows;
pub mod source;

#[cfg(test)]
mod fake;
