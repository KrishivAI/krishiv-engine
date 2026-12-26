// SPDX-License-Identifier: Apache-2.0
//! Link setup of the WebAssembly module: a stack that fits the deepest statement it checks.

/// The parser has no thread to run a deep statement on in WebAssembly, so the module's own stack
/// must fit `MAX_NESTING` levels (`tests/module.mjs` checks it). The engine's call stack, which this
/// does not change, runs out first.
const STACK: usize = 16 << 20;

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    if std::env::var("CARGO_CFG_TARGET_FAMILY").is_ok_and(|f| f == "wasm") {
        println!("cargo::rustc-link-arg-cdylib=-zstack-size={STACK}");
    }
}
