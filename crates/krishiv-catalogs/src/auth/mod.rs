// SPDX-License-Identifier: Apache-2.0
//! Where a REST catalog's bearer token comes from (design P3-T067 §3.2-§3.4, `0.4-unity.md` §3.1): the server's
//! own identity (`tokens`) or the end user's (`delegated`).

pub mod delegated;
pub(crate) mod oauth;
pub(crate) mod tokens;
