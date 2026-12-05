#!/usr/bin/env sh
# SPDX-License-Identifier: Apache-2.0
# Shared by pre-commit and pre-push: map changed files to the cargo packages
# they touch, so the local hooks check only those (CI runs the full workspace).
# Source it, then: scope_packages < file-list
#   prints "-p <crate>" words for crates/<name>/ and xtask/ paths;
#   prints "WORKSPACE" instead when a workspace-wide input changed (root
#   Cargo.toml/Cargo.lock, rust-toolchain.toml, deny.toml, .cargo/, clippy.toml,
#   rustfmt.toml), because those affect every crate.
# KRISHIV_HOOKS_FULL=1 forces WORKSPACE.
scope_packages() {
  if [ "${KRISHIV_HOOKS_FULL:-0}" = "1" ]; then cat >/dev/null; echo WORKSPACE; return 0; fi
  awk '
    BEGIN { ws = 0 }
    /^(Cargo\.toml|Cargo\.lock|rust-toolchain\.toml|deny\.toml|clippy\.toml|rustfmt\.toml|\.rustfmt\.toml)$/ { ws = 1; next }
    /^\.cargo\// { ws = 1; next }
    /^crates\/[^\/]+\// { split($0, a, "/"); seen[a[2]] = 1; next }
    /^xtask\// { seen["xtask"] = 1; next }
    END {
      if (ws) { print "WORKSPACE"; exit }
      for (p in seen) print "-p " p
    }' | sort | while read -r a b; do
    # a crate deleted by the change has no manifest left to check
    case "$a" in -p) [ -f "crates/$b/Cargo.toml" ] || [ "$b" = xtask ] || continue ;; esac
    printf '%s ' "${a}${b:+ $b}"
  done | sed 's/ *$//'
}
