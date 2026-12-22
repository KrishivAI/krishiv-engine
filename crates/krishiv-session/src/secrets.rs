// SPDX-License-Identifier: Apache-2.0
//! Secret providers (P4-T053, design `design/0.4-S9-secrets.md`). This first part is the
//! file-backed key lookup of the `file` and `kubernetes` providers; the scope declarations, the
//! `USAGE` check and the cache come later, after the owner approves the design.

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the providers that call it come with the owner's approval"
    )
)]
mod path;

#[cfg(test)]
mod canary;
