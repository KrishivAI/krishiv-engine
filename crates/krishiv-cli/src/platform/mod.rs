// SPDX-License-Identifier: Apache-2.0
//! The platform commands (feature `platform`, default on): `login`, `whoami`, `logout`, the
//! remote path of `sql --compute` and the `platform` group (design/cli-command-tree.md §4.2).
//! A slim engine-only build drops the feature.

#[expect(
    dead_code,
    reason = "WIP on p3/perf4-cli-first-slice: `login`/`whoami`/`logout` use it in the next commit"
)]
pub(crate) mod http;
#[expect(
    dead_code,
    reason = "WIP on p3/perf4-cli-first-slice: `login`/`whoami`/`logout` use it in the next commit"
)]
pub(crate) mod token_store;
