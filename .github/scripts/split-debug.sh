#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Splits the debug info (line tables) off a release binary built with CARGO_PROFILE_DIST_STRIP=none and
# CARGO_PROFILE_DIST_DEBUG=line-tables-only: <binary>.debug holds it, the binary is stripped as a `strip = "symbols"`
# build would be and keeps a GNU debuglink to the .debug file (gdb, lldb and perf find it beside the binary).
# Usage: split-debug.sh <binary>   (writes <binary>.debug next to it)
set -euo pipefail
bin="${1:?usage: split-debug.sh <binary>}"
[ -s "$bin" ] || { echo "::error::$bin is missing or empty" >&2; exit 1; }
dbg="$bin.debug"
# The binary must carry debug info, or the asset would be an empty promise.
readelf -S "$bin" | grep -q '\.debug_line' || { echo "::error::$bin has no .debug_line: was it built with debug=line-tables-only?" >&2; exit 1; }
objcopy --only-keep-debug "$bin" "$dbg"
objcopy --strip-all "$bin"
# --add-gnu-debuglink stores the file's base name and CRC; run it from the binary's folder.
(cd "$(dirname "$bin")" && objcopy --add-gnu-debuglink="$(basename "$dbg")" "$(basename "$bin")")
readelf -S "$dbg" | grep -q '\.debug_line' || { echo "::error::$dbg has no .debug_line" >&2; exit 1; }
if readelf -S "$bin" | grep -q '\.debug_line'; then echo "::error::$bin still has debug info" >&2; exit 1; fi
ls -l "$bin" "$dbg"
