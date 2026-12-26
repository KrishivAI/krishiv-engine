#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Builds the guest modules into ../modules. With --check: fails when the committed modules differ from a fresh build.
# The C part (QuickJS) depends on the clang version, which ../modules/BUILD records.
set -euo pipefail
cd "$(dirname "$0")"
target="${CARGO_TARGET_DIR:-$PWD/target}"
clang="${CLANG:-clang}"
# Paths of this machine must not end up in the modules.
home="${CARGO_HOME:-$HOME/.cargo}"
export RUSTFLAGS="-C target-feature=+simd128 --remap-path-prefix=$home=/cargo --remap-path-prefix=$PWD=/guest \
--remap-path-prefix=$(rustc --print sysroot)=/rust"
export CC_wasm32_unknown_unknown="$clang"
export AR_wasm32_unknown_unknown="${LLVM_AR:-llvm-ar-21}"
export CFLAGS_wasm32_unknown_unknown="-ffile-prefix-map=$home=/cargo -ffile-prefix-map=$target=/target"
export CARGO_INCREMENTAL=0
cargo build --release --locked --target wasm32-unknown-unknown

out=../modules
if [[ "${1:-}" == --check ]]; then out="$(mktemp -d)"; fi
mkdir -p "$out"
for m in js ts; do
    install -m 644 "$target/wasm32-unknown-unknown/release/krishiv_${m}_guest.wasm" "$out/$m.wasm"
done
if grep -a -o "$HOME[ -~]*" "$out/js.wasm" "$out/ts.wasm"; then
    echo "the modules contain paths of this machine" >&2
    exit 1
fi
# The host allows no other import.
if grep -a -q __wbindgen "$out/js.wasm" "$out/ts.wasm"; then
    echo "a module imports browser functions" >&2
    exit 1
fi
{
    rustc --version
    "$clang" --version | head -1
    # tests/modules.rs compares this line, so that a change to the sources without a new build fails without clang.
    echo "sources $(find . -type f \( -name '*.rs' -o -name '*.toml' -o -name Cargo.lock -o -name build.sh \) \
        -not -path './target/*' -not -path './*/tests/*' | LC_ALL=C sort | xargs sha256sum | sha256sum | cut -d' ' -f1)"
    (cd "$out" && sha256sum js.wasm ts.wasm)
} > "$out/BUILD"
root="$(cd ../../.. && pwd)"
python3 -I "$root/.github/scripts/third_party_notices.py" --root . --package krishiv-js-guest \
    --package krishiv-ts-guest --target wasm32-unknown-unknown \
    --title "the JavaScript UDF modules of krishiv-ext-js" --out "$out/THIRD-PARTY-NOTICES.txt"
if [[ "${1:-}" == --check ]]; then
    diff ../modules/THIRD-PARTY-NOTICES.txt "$out/THIRD-PARTY-NOTICES.txt"
    diff ../modules/BUILD "$out/BUILD"
fi
cat "$out/BUILD"
