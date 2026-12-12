#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Tests scripts/install.sh against a fake release directory (file:// URLs): artifact choice per CPU,
# checksum verification, refusal on a mismatch, version selection. Runs on Linux and macOS.
# shellcheck disable=SC2015,SC2016 # "A && echo ok || fail" is the test idiom; the sh -c bodies are single-quoted on purpose
set -eu
here=$(cd "$(dirname "$0")" && pwd)
script="$here/../../scripts/install.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
fails=0
# The fake binaries run anywhere; pretend glibc so an Alpine host still exercises the other paths.
export KRISHIV_LIBC=glibc

sum() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi; }

rel="$work/rel"
mkdir -p "$rel"
for a in krishiv-linux-x86_64 krishiv-compat-linux-x86_64 krishiv-linux-aarch64 krishiv-macos-arm64; do
  printf '#!/bin/sh\necho %s\n' "$a" > "$rel/$a"
done
(cd "$rel" && for f in krishiv-*; do sum "$f"; done > SHA256SUMS)

check() { # name, expected-exit(0|1), expected output of installed binary (or "-")
  name=$1; want_rc=$2; want_out=$3; shift 3
  dest="$work/bin-$name"
  rc=0
  env KRISHIV_NO_ATTEST=1 KRISHIV_BASE_URL="file://$rel" KRISHIV_INSTALL_DIR="$dest" "$@" sh "$script" >"$work/log-$name" 2>&1 || rc=$?
  if [ "$rc" != "$want_rc" ]; then echo "FAIL $name: exit $rc, wanted $want_rc"; cat "$work/log-$name"; fails=$((fails + 1)); return; fi
  if [ "$want_out" = "-" ]; then
    [ ! -e "$dest/krishiv" ] || { echo "FAIL $name: installed despite refusal"; fails=$((fails + 1)); return; }
  else
    got=$("$dest/krishiv")
    [ "$got" = "$want_out" ] || { echo "FAIL $name: installed $got, wanted $want_out"; fails=$((fails + 1)); return; }
  fi
  echo "ok $name"
}

os=$(uname -s); arch=$(uname -m)
v3="pni ssse3 sse4_1 sse4_2 popcnt cx16 avx avx2 bmi1 bmi2 f16c fma abm movbe xsave"
if [ "$os" = Linux ] && { [ "$arch" = x86_64 ] || [ "$arch" = amd64 ]; }; then
  check v3-cpu 0 krishiv-linux-x86_64 KRISHIV_CPU_FLAGS="$v3"
  check old-cpu 0 krishiv-compat-linux-x86_64 KRISHIV_CPU_FLAGS="sse4_2 avx"
  check no-flags 0 krishiv-compat-linux-x86_64 KRISHIV_CPU_FLAGS=""
  check forced-compat 0 krishiv-compat-linux-x86_64 KRISHIV_CPU_FLAGS="$v3" KRISHIV_COMPAT=1
  want=krishiv-linux-x86_64
elif [ "$os" = Linux ]; then
  want=krishiv-linux-aarch64
elif [ "$os/$arch" = Darwin/arm64 ]; then
  want=krishiv-macos-arm64
else
  echo "skip: no build for $os $arch"; exit 0
fi
check host 0 "$want" KRISHIV_CPU_FLAGS="$v3"

# A tampered binary is refused and nothing is installed.
cp -R "$rel" "$work/rel-bad"
printf 'tampered\n' >> "$work/rel-bad/$want"
rel="$work/rel-bad"
check mismatch 1 - KRISHIV_CPU_FLAGS="$v3"
grep -q 'checksum mismatch' "$work/log-mismatch" || { echo "FAIL mismatch: no message"; fails=$((fails + 1)); }

# A SHA256SUMS without the artifact is refused.
rel="$work/rel-missing"; mkdir -p "$rel"; cp "$work/rel/$want" "$rel/"; : > "$rel/SHA256SUMS"
check no-entry 1 - KRISHIV_CPU_FLAGS="$v3"

# A version is turned into the release download URL (no network: only the URL is checked).
out=$(env KRISHIV_VERSION=v0.3.1 KRISHIV_INSTALL_DIR="$work/bin-ver" KRISHIV_CPU_FLAGS="$v3" PATH="$work/fakebin:$PATH" sh -c '
  mkdir -p "$0/fakebin"; printf "#!/bin/sh\necho \"\$@\" >> \"$0/curl.log\"; exit 22\n" > "$0/fakebin/curl"; chmod +x "$0/fakebin/curl"
  PATH="$0/fakebin:$PATH" sh "$1" 2>&1 || true; cat "$0/curl.log"' "$work" "$script")
case "$out" in *"releases/download/v0.3.1/"*) echo "ok version-url" ;; *) echo "FAIL version-url: $out"; fails=$((fails + 1)) ;; esac

# --dry-run changes nothing; --version selects the release; unknown flags are refused.
rel="$work/rel"
rc=0; sh "$script" --dry-run --version 0.3.1 KRISHIV_X >/dev/null 2>&1 || rc=$?
[ "$rc" != 0 ] && echo "ok unknown-arg" || { echo "FAIL unknown-arg"; fails=$((fails + 1)); }
out=$(KRISHIV_CPU_FLAGS="$v3" KRISHIV_INSTALL_DIR="$work/bin-dry" sh "$script" --dry-run --version 0.3.1 2>&1)
case "$out" in *"releases/download/v0.3.1/"*) [ ! -e "$work/bin-dry" ] && echo "ok dry-run" || { echo "FAIL dry-run: created dir"; fails=$((fails + 1)); } ;; *) echo "FAIL dry-run: $out"; fails=$((fails + 1)) ;; esac

# A gh that can verify: a failing check installs nothing, KRISHIV_NO_ATTEST=1 skips it. A gh that cannot
# verify (no `attestation` command, as in gh before 2.49, or not logged in) is reported and the checksum stands.
fakegh() { # dir, exit of "attestation verify --help", exit of "auth status", exit of "attestation verify", help text
  mkdir -p "$1"
  printf '#!/bin/sh\ncase "$*" in\n  "attestation verify --help") echo "%s"; exit %s ;;\n  "auth status"*) exit %s ;;\n  "attestation verify "*) printf "%%s\\n" "$*" >>"${0%%/*}/verify.args"; echo "fake gh: verify said %s" >&2; exit %s ;;\nesac\nexit 1\n' "${5:---cert-identity-regex}" "$2" "$3" "$4" "$4" >"$1/gh"
  chmod +x "$1/gh"
}
attest() { # name, fake gh dir, expected-exit, expected log text, extra env...
  name=$1; ghdir=$2; want_rc=$3; want_log=$4; shift 4
  dest="$work/bin-$name"
  rc=0; env PATH="$ghdir:$PATH" KRISHIV_NO_ATTEST= KRISHIV_BASE_URL="file://$rel" KRISHIV_INSTALL_DIR="$dest" KRISHIV_CPU_FLAGS="$v3" "$@" sh "$script" >"$work/log-$name" 2>&1 || rc=$?
  installed=1; [ -e "$dest/krishiv" ] && installed=0
  if [ "$rc" = "$want_rc" ] && [ "$installed" = "$want_rc" ] && grep -q "$want_log" "$work/log-$name"; then echo "ok $name"; else echo "FAIL $name: exit $rc"; cat "$work/log-$name"; fails=$((fails + 1)); fi
}
fakegh "$work/gh-bad" 0 0 1
fakegh "$work/gh-good" 0 0 0
fakegh "$work/gh-old" 1 0 1
fakegh "$work/gh-anon" 0 1 1
fakegh "$work/gh-noflag" 0 0 1 "--repo only"
attest attestation-refused "$work/gh-bad" 1 'attestation check failed'
grep -q 'fake gh: verify said 1' "$work/log-attestation-refused" || { echo "FAIL attestation-refused: gh's reason is hidden"; fails=$((fails + 1)); }
attest attestation-ok "$work/gh-good" 0 'attestation ok'
attest attestation-old-gh "$work/gh-old" 0 'attestation not checked'
attest attestation-gh-not-logged-in "$work/gh-anon" 0 'attestation not checked'
attest attestation-gh-without-identity-flag "$work/gh-noflag" 0 'attestation not checked'
# The identity gh is told to require: either release workflow of this repository, run from a v* tag.
id_re=$(sed -n 's/.*--cert-identity-regex \([^ ]*\).*/\1/p' "$work/gh-good/verify.args")
grep -q -- '--repo KrishivAI/krishiv-engine ' "$work/gh-good/verify.args" \
  && echo "ok attestation-repo" || { echo "FAIL attestation-repo"; fails=$((fails + 1)); }
signer() { # expected (accept|refuse), certificate identity
  got=refuse
  printf '%s\n' "$2" | grep -Eq -- "${id_re:-no-identity-given}" && got=accept
  if [ "$got" = "$1" ]; then echo "ok signer-$1 $2"; else echo "FAIL signer: $2 should $1 (regex: $id_re)"; fails=$((fails + 1)); fi
}
wf=https://github.com/KrishivAI/krishiv-engine/.github/workflows
signer accept "$wf/release.yml@refs/tags/v0.3.1"
signer accept "$wf/publish-release-assets.yml@refs/tags/v0.4.0-rc.1"
signer refuse "$wf/release.yml@refs/heads/main"
signer refuse "$wf/release.yml@refs/heads/release/0.3.1"
signer refuse "$wf/release.yml@refs/tags/nightly"
signer refuse "$wf/release.yml@refs/tags/v1/../../heads/main"
signer refuse "$wf/ci.yml@refs/tags/v0.3.1"
signer refuse "$wf/release.yml.evil.yml@refs/tags/v0.3.1"
signer refuse "https://github.com/someone/krishiv-engine/.github/workflows/release.yml@refs/tags/v0.3.1"
signer refuse "https://evil.example/$wf/release.yml@refs/tags/v0.3.1"
signer refuse "https://githubXcom/KrishivAI/krishiv-engine/.github/workflows/release.yml@refs/tags/v0.3.1"
attest attestation-skipped "$work/gh-bad" 0 'attestation not checked: KRISHIV_NO_ATTEST=1' KRISHIV_NO_ATTEST=1

# Without `gh` at all, the script says that nothing checked the attestation.
mkdir -p "$work/nogh"
for t in sh uname grep cut cat mktemp rm mkdir cp chmod mv awk sha256sum shasum curl wget sysctl; do
  p=$(command -v "$t" 2>/dev/null) && ln -s "$p" "$work/nogh/$t"
done
rc=0; env PATH="$work/nogh" KRISHIV_NO_ATTEST= KRISHIV_BASE_URL="file://$rel" KRISHIV_INSTALL_DIR="$work/bin-nogh" KRISHIV_CPU_FLAGS="$v3" sh "$script" >"$work/log-nogh" 2>&1 || rc=$?
if [ "$rc" = 0 ] && grep -q 'attestation not checked: gh' "$work/log-nogh"; then echo "ok attestation-no-gh"; else echo "FAIL attestation-no-gh: exit $rc"; cat "$work/log-nogh"; fails=$((fails + 1)); fi

# The staged file has a name of its own (another run's file is left alone), the installed binary is
# mode 755 and no staging file stays behind.
d="$work/bin-stage"; mkdir -p "$d"; printf other >"$d/.krishiv.new"
rc=0; env KRISHIV_NO_ATTEST=1 KRISHIV_BASE_URL="file://$rel" KRISHIV_INSTALL_DIR="$d" KRISHIV_CPU_FLAGS="$v3" sh "$script" >"$work/log-stage" 2>&1 || rc=$?
# shellcheck disable=SC2012 # the mode string of one known file
if [ "$rc" = 0 ] && [ "$(cat "$d/.krishiv.new")" = other ] && [ "$(ls -A "$d" | wc -l | tr -d ' ')" = 2 ] \
  && [ "$(ls -l "$d/krishiv" | cut -c1-10)" = -rwxr-xr-x ]; then echo "ok staging"; else echo "FAIL staging: exit $rc"; ls -la "$d"; fails=$((fails + 1)); fi

# An Intel Mac takes the x86-64 macOS build; a release without it is refused with what to use instead.
mkdir -p "$work/intelmac"; printf '#!/bin/sh\ncase "$1" in -s) echo Darwin ;; -m) echo x86_64 ;; esac\n' >"$work/intelmac/uname"; chmod +x "$work/intelmac/uname"
rc=0; env PATH="$work/intelmac:$PATH" KRISHIV_BASE_URL="file://$rel" KRISHIV_INSTALL_DIR="$work/bin-intel" sh "$script" >"$work/log-intel" 2>&1 || rc=$?
if [ "$rc" != 0 ] && grep -q 'downloading krishiv-macos-x86_64' "$work/log-intel" && grep -q 'cargo install krishiv-cli' "$work/log-intel" \
  && [ ! -e "$work/bin-intel/krishiv" ]; then echo "ok intel-mac-missing-build"; else echo "FAIL intel-mac-missing-build"; cat "$work/log-intel"; fails=$((fails + 1)); fi

mkdir -p "$work/rel-intel"; printf '#!/bin/sh\necho krishiv-macos-x86_64\n' >"$work/rel-intel/krishiv-macos-x86_64"
(cd "$work/rel-intel" && sum krishiv-macos-x86_64 >SHA256SUMS)
rc=0; env PATH="$work/intelmac:$PATH" KRISHIV_NO_ATTEST=1 KRISHIV_BASE_URL="file://$work/rel-intel" KRISHIV_INSTALL_DIR="$work/bin-intel-ok" sh "$script" >"$work/log-intel-ok" 2>&1 || rc=$?
if [ "$rc" = 0 ] && [ "$("$work/bin-intel-ok/krishiv")" = krishiv-macos-x86_64 ]; then echo "ok intel-mac-installed"; else echo "FAIL intel-mac-installed"; cat "$work/log-intel-ok"; fails=$((fails + 1)); fi

# Under Rosetta an Apple Silicon Mac reports x86_64: the arm64 build runs there.
printf '#!/bin/sh\necho 1\n' >"$work/intelmac/sysctl"; chmod +x "$work/intelmac/sysctl"
out=$(env PATH="$work/intelmac:$PATH" KRISHIV_INSTALL_DIR="$work/bin-rosetta" sh "$script" --dry-run 2>&1) || true
case "$out" in *krishiv-macos-arm64*) echo "ok rosetta" ;; *) echo "FAIL rosetta: $out"; fails=$((fails + 1)) ;; esac

# A download that cannot run here (an older glibc) fails with the loader's message and the other ways to
# install; an earlier install stays as it was and no temporary file is left.
rel="$work/rel-broken"; mkdir -p "$rel"
printf '#!/bin/sh\necho "fake loader: GLIBC_2.39 not found" >&2\nexit 1\n' >"$rel/$want"
(cd "$rel" && sum "$want" >SHA256SUMS)
mkdir -p "$work/bin-broken"; printf 'previous' >"$work/bin-broken/krishiv"
rc=0; env KRISHIV_NO_ATTEST=1 KRISHIV_BASE_URL="file://$rel" KRISHIV_INSTALL_DIR="$work/bin-broken" KRISHIV_CPU_FLAGS="$v3" sh "$script" >"$work/log-broken" 2>&1 || rc=$?
if [ "$rc" != 0 ] && grep -q 'GLIBC_2.39 not found' "$work/log-broken" && grep -q 'pip install krishiv' "$work/log-broken" \
  && [ "$(cat "$work/bin-broken/krishiv")" = previous ] && [ "$(ls -A "$work/bin-broken")" = krishiv ]; then
  echo "ok broken-binary"; else echo "FAIL broken-binary: exit $rc"; cat "$work/log-broken"; fails=$((fails + 1)); fi
rel="$work/rel"

# --help prints the variables as written, without escape characters.
out=$(sh "$script" --help 2>&1)
case "$out" in *'\$'*) echo "FAIL help-text: $out"; fails=$((fails + 1)) ;; *'$KRISHIV_INSTALL_DIR/krishiv'*) echo "ok help-text" ;; *) echo "FAIL help-text: $out"; fails=$((fails + 1)) ;; esac

# --uninstall removes the binary; a second one fails loudly; --dry-run keeps it.
d="$work/bin-un"; mkdir -p "$d"; printf x > "$d/krishiv"
KRISHIV_INSTALL_DIR="$d" sh "$script" --uninstall --dry-run >/dev/null 2>&1 && [ -e "$d/krishiv" ] && echo "ok uninstall-dry-run" || { echo "FAIL uninstall-dry-run"; fails=$((fails + 1)); }
KRISHIV_INSTALL_DIR="$d" sh "$script" --uninstall >/dev/null 2>&1 && [ ! -e "$d/krishiv" ] && echo "ok uninstall" || { echo "FAIL uninstall"; fails=$((fails + 1)); }
rc=0; KRISHIV_INSTALL_DIR="$d" sh "$script" --uninstall >/dev/null 2>&1 || rc=$?
[ "$rc" != 0 ] && echo "ok uninstall-missing" || { echo "FAIL uninstall-missing"; fails=$((fails + 1)); }

# musl (Alpine) is refused with the pip/Docker advice on Linux.
if [ "$os" = Linux ]; then
  rc=0; env KRISHIV_LIBC=musl KRISHIV_BASE_URL="file://$rel" KRISHIV_INSTALL_DIR="$work/bin-musl" sh "$script" >"$work/log-musl" 2>&1 || rc=$?
  if [ "$rc" != 0 ] && grep -q 'musl' "$work/log-musl" && [ ! -e "$work/bin-musl/krishiv" ]; then echo "ok musl-refused"; else echo "FAIL musl-refused"; fails=$((fails + 1)); fi
fi

# On a real musl host (the Alpine container) the script itself must detect it, with no override.
for f in /lib/ld-musl-*.so.1; do
  if [ -e "$f" ]; then
    rc=0; env -u KRISHIV_LIBC KRISHIV_BASE_URL="file://$rel" KRISHIV_INSTALL_DIR="$work/bin-realmusl" sh "$script" >"$work/log-realmusl" 2>&1 || rc=$?
    if [ "$rc" != 0 ] && grep -q 'musl' "$work/log-realmusl"; then echo "ok musl-detected"; else echo "FAIL musl-detected"; fails=$((fails + 1)); fi
  fi
  break
done

[ "$fails" = 0 ] || { echo "$fails failure(s)"; exit 1; }
echo "all install tests passed"
