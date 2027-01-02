#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Builds the Rust guest that krishiv-ext-wasm's `rust_guest` tests load, and prints the module's path.
# Needs the wasm32-unknown-unknown target.
#
#   KRISHIV_RUST_GUEST_WASM=$(tests/scripts/build-rust-guest.sh) \
#     cargo nextest run -p krishiv-ext-wasm --test rust_guest --run-ignored only
set -eu
cd "$(dirname "$0")/../.."
target=wasm32-unknown-unknown
# Flags for this machine's linker and CPU do not apply to a guest.
unset RUSTFLAGS CARGO_ENCODED_RUSTFLAGS
cargo build --locked --release --target "$target" -p krishiv-ext-guest --example slug \
    --config 'profile.release.strip="symbols"' --config 'profile.release.opt-level="s"' \
    --config 'profile.release.lto="fat"' --config 'profile.release.codegen-units=1' >&2
dir=${CARGO_TARGET_DIR:-target}
case $dir in /*) ;; *) dir=$PWD/$dir ;; esac
echo "$dir/$target/release/examples/slug.wasm"
