---
description: "Install, check, update and uninstall the krishiv command-line binary with the install script or by hand."
---

# Install the `krishiv` binary

The install script is the quickest way to get the `krishiv` binary. It picks the build for your machine, downloads
it, checks it and installs it into `~/.local/bin`. It never uses `sudo` and never edits a shell start-up file.

```bash
curl -fsSL https://krishiv.ai/install.sh | sh
```

Builds exist for Linux x86-64 and aarch64, and for macOS arm64. On an x86-64 Linux CPU without AVX2 the script installs
the compatible build. For the other systems and their alternatives, see [Install](../get-started/install.md).

## Check the download

The script downloads the release's `SHA256SUMS` and checks the binary against it before installing anything. When
the GitHub CLI (`gh`) is installed and logged in, it also checks the build attestation, and installs nothing when that
check fails. When it cannot check the attestation (no `gh`, an older `gh`, a logged-out `gh`, or
`KRISHIV_NO_ATTEST=1`), it says so.

To check by hand, download the binary and `SHA256SUMS` from the release page, then run:

```bash
sha256sum --check --ignore-missing SHA256SUMS
```

## Choose a version and a directory

| Variable or flag | Effect |
|---|---|
| `KRISHIV_VERSION`, `--version 0.3.1` | Release to install (default: the latest) |
| `KRISHIV_INSTALL_DIR` | Directory for the binary (default: `$HOME/.local/bin`) |
| `KRISHIV_COMPAT=1` | Install the compatible build even on a CPU that could run the fast one |
| `KRISHIV_NO_ATTEST=1` | Skip the attestation check; the checksum is still verified |
| `KRISHIV_BASE_URL` | Download from this URL instead, for a mirror of one release's files |
| `--dry-run` | Show what would happen without changing anything |

`sh -s -- --help` lists the flags.

## Update

Run the script again. It replaces `krishiv` in the target directory in one step. A new run can also install an older
version with `--version`.

## Uninstall

Run the script with `--uninstall`. It removes the one file it installed, from `KRISHIV_INSTALL_DIR` if you set that
for the install. Add `--dry-run` to see which file it would remove.

```bash
curl -fsSL https://krishiv.ai/install.sh | sh -s -- --uninstall
```

## Check the install

```bash
krishiv --version
krishiv sql -e "SELECT 1"
```

If `krishiv` is not found, the directory is not on `PATH`. The script prints the line to add for your shell.
