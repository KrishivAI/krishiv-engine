#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Builds the Rust guest that krishiv-ext-wasm's tests load. Needs the wasm32-unknown-unknown target.
set -eu
cd "$(dirname "$0")/../.."
target=wasm32-unknown-unknown
# Flags for this machine's linker and CPU do not apply to a guest.
unset RUSTFLAGS CARGO_ENCODED_RUSTFLAGS
cargo build --locked --release --target "$target" -p krishiv-ext-guest --example slug \
    --config 'profile.release.strip="symbols"' --config 'profile.release.opt-level="s"' \
    --config 'profile.release.lto="fat"' --config 'profile.release.codegen-units=1'
install -m 644 "${CARGO_TARGET_DIR:-target}/$target/release/examples/slug.wasm" crates/krishiv-ext-wasm/tests/slug.wasm
ls -l crates/krishiv-ext-wasm/tests/slug.wasm
