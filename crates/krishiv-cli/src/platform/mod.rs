// SPDX-License-Identifier: Apache-2.0
//! The platform commands (feature `platform`, default on): `login`, `whoami`, `logout`, the
//! remote path of `sql --compute` and the `platform` group (design/cli-command-tree.md §4.2).
//! A slim engine-only build drops the feature.

pub(crate) mod account;
pub(crate) mod api;
#[cfg(test)]
mod fake;
pub(crate) mod http;
pub(crate) mod login;
pub(crate) mod token_store;
