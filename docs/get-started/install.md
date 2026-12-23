---
description: "Install Krishiv: the Python package, the Docker image, the command-line binaries or the Rust crates, and the platforms and Python versions each supports."
---

# Install

Pick the form that matches how you will use Krishiv.

| You want | Install | Page |
|---|---|---|
| The engine inside your Python program | `pip install krishiv` | [Quickstart](quickstart.md) |
| A server for PySpark, JDBC or ADBC clients | the Docker image or the `krishiv` binary (Spark Connect, Flight SQL, Delta, Iceberg REST, cloud stores) | [Deployment](../guides/deploy.md) |
| The `krishiv sql` shell | the `krishiv` binary | [Run SQL from the command line](../guides/run-sql-from-the-command-line.md) |
| Krishiv from Rust | `cargo add krishiv` | [Rust reference](../reference/rust/index.md) |

<!-- RELEASE-DAY: every command below is checked on a clean machine against the published 0.3.2 artifacts before the tag is announced. -->

## Python

```bash
pip install krishiv
```

Python 3.11 to 3.14 is supported, including the free-threaded 3.14t build. `pyarrow` is installed with the package.
`toPandas` also needs pandas and numpy: `pip install "krishiv[pandas]"`.

On Python 3.10 or older, pip does not name the reason. It answers
`ERROR: No matching distribution found for krishiv`, although the package exists. Ubuntu 22.04 is such a system: its
`python3` is 3.10. Check with `python3 --version`, then create the environment with a newer Python. [uv](https://docs.astral.sh/uv/)
downloads one for you:

```bash
uv venv --python 3.12
uv pip install krishiv
source .venv/bin/activate
```

`uv venv` creates the environment in the folder `.venv` and `uv pip install` installs into it; without activating it,
run `.venv/bin/python`.

### Older x86-64 CPUs: `krishiv-compat`

The Linux x86-64 wheel needs a CPU with AVX2 (x86-64-v3). On an older CPU `import krishiv` raises an `ImportError` that
names the missing features. Install `krishiv-compat` instead: it is the same package built for every x86-64 CPU, and it
imports as `krishiv`. It exists for glibc Linux x86-64 only. The wheels are not built with profile-guided optimization
yet; the Linux x86-64 `krishiv` CLI binaries and the amd64 Docker image are (a profile trained on TPC-H, TPC-DS and ClickBench).

Install one of the two, never both. They install the same folder, and pip does not refuse the second one: the package
installed last replaces the files it shares with the first, and `pip uninstall` of either removes the files of both
while `pip list` still shows the other. The result is a mix: with `krishiv-compat` installed over `krishiv`, the CPU
check of `krishiv` stays in place, so on an older CPU `import krishiv` still raises the `ImportError` although
`krishiv-compat` is installed. `import krishiv` warns when it finds both. To change from one to the
other, or to repair an environment that has both, remove both and install one:

```bash
pip uninstall krishiv krishiv-compat
pip install krishiv-compat        # or: pip install krishiv
```

To connect to a running Krishiv server from stock PySpark you need only the thin client, not Krishiv:

```bash
pip install pyspark-client "pandas<3"
```

The `pandas<3` pin keeps the client from warning about an unsupported pandas; the warning comes from the client, not from Krishiv.

## Docker

<!-- DOCKER-IMAGE: link the Docker guide here once `run-krishiv-in-docker.md` is on main. -->

The official image runs `krishiv server`: Spark Connect and Arrow Flight SQL on port `15002`, the admin API and web console
on `8080`. It runs as a non-root user and has a health check.

```bash
docker pull ghcr.io/krishivai/krishiv:0.3.2
```

Images exist for `linux/amd64` and `linux/arm64`. A server on a non-loopback address needs authentication and TLS before
it starts; see [Securing a single-node server](../guides/single-node-server-security.md).

## Command-line binaries

Each release attaches the `krishiv` binary to its [GitHub release](https://github.com/KrishivAI/krishiv-engine/releases),
with a `.sha256` file for each, an SBOM and a build provenance attestation.

From 0.3.1 the quickest way is the install script (until that release, krishiv.ai does not serve it; download by
hand as below). It picks the build for your machine (Linux x86-64 and aarch64, macOS arm64 and, when the release has it, x86-64; on
x86-64 Linux the `krishiv-compat` build when the CPU lacks AVX2), downloads it and `SHA256SUMS` from the release, checks the
checksum and only then installs `krishiv` into `~/.local/bin`:

```bash
curl -fsSL https://krishiv.ai/install.sh | sh
```

| Variable | Effect |
|---|---|
| `KRISHIV_VERSION` | Release to install, for example `0.3.1` (default: the latest) |
| `KRISHIV_INSTALL_DIR` | Directory for the binary (default: `$HOME/.local/bin`) |
| `KRISHIV_COMPAT=1` | Install the `krishiv-compat` build even on a CPU that could run the fast one |
| `KRISHIV_NO_ATTEST=1` | Skip the build attestation check; the checksum is still verified |
| `KRISHIV_BASE_URL` | Download the binary and `SHA256SUMS` from this URL, for a mirror of one release's files |

`--version 0.3.1` (or `KRISHIV_VERSION`) picks a release and `--dry-run` shows what would happen without changing anything:
`curl -fsSL https://krishiv.ai/install.sh | sh -s -- --dry-run`. When a current GitHub CLI (`gh`) is installed
and logged in, the script also verifies the build attestation and installs nothing if the check fails
(`KRISHIV_NO_ATTEST=1` skips it). Whenever it does not check (no `gh`, an older or logged-out `gh`, or
`KRISHIV_NO_ATTEST=1`), it says that the attestation was not checked. On Windows, once the Windows build is in a
release, `irm https://krishiv.ai/install.ps1 | iex` downloads it, checks it against `SHA256SUMS` and installs it; it
does not check the attestation and has no flags (set `KRISHIV_VERSION`, `KRISHIV_INSTALL_DIR` or `KRISHIV_DRY_RUN=1`).

The script installs nothing, and says what to use instead, where there is no build for the machine:

- Alpine and other musl systems: `pip install krishiv` (the musllinux wheel, x86-64 only), the Docker image or a
  glibc distribution.
- An Intel Mac, for a release without a macOS x86-64 build: `cargo install krishiv-cli`. A shell running under
  Rosetta on Apple Silicon gets the arm64 build.
- A system where the downloaded binary does not start (an older glibc, for example): an earlier install stays as
  it was.

Running a script again upgrades or downgrades. `install.sh` replaces `krishiv` in the target directory in one step.
`install.ps1` replaces `krishiv.exe` in one call and, where Windows refuses that, renames the old program aside
(allowed while it runs), moves the new one into place and, if that fails, tries to put the old one back. If that
fails too, the old program stays in the same directory as `.krishiv-<id>.old.exe`. When the target directory is not
on `PATH`, the script prints the line to add (`install.sh`: `export PATH=...`; `install.ps1`: a PowerShell
`$env:PATH = ...` assignment); it never edits a shell start-up file and never uses `sudo`.

To uninstall, run the script with `--uninstall` (add `--dry-run` to see which file it would remove). It removes the
one file it installed, from `KRISHIV_INSTALL_DIR` if you set that for the install:

```bash
curl -fsSL https://krishiv.ai/install.sh | sh -s -- --uninstall
```

`sh -s -- --help` lists the flags.

To download by hand instead:

<!-- BINARIES: replace with the final asset names and the install one-liners from the binaries workflow (sonnet-8): Linux x86-64 and aarch64 (gnu and musl), macOS arm64 and x86-64, Windows x86-64. Verify the checksum and the attestation command. -->

```bash
# Replace <asset> with the file for your platform from the release page.
curl -fsSLO https://github.com/KrishivAI/krishiv-engine/releases/download/v0.3.2/<asset>
curl -fsSLO https://github.com/KrishivAI/krishiv-engine/releases/download/v0.3.2/<asset>.sha256
sha256sum -c <asset>.sha256
chmod +x <asset> && ./<asset> --version
```

The x86-64 Linux build needs a CPU with AVX2 (x86-64-v3) and checks this on start; a `krishiv-compat` build for older CPUs
is also attached.

## Rust

```bash
cargo add krishiv                 # the library
cargo install krishiv-cli         # the `krishiv` command, from source: the embedded CLI (`krishiv sql`), no `krishiv server`
cargo install krishiv-cli --features ui,flight-sql,connect,cloud,delta,iceberg,catalog-iceberg-rest   # with the server and the web console
```

What each feature adds to `cargo install krishiv-cli` (features add up; `ui` implies `server`):

| Features | Adds |
|---|---|
| none (the default build) | the embedded CLI (`krishiv sql`); no `krishiv server`, no web console |
| `server` | `krishiv server`: Spark Connect, the admin API and metrics; no web console |
| `ui` | the web console on top of `server` |
| `flight-sql` | Arrow Flight SQL on the server's Spark Connect port |
| `connect` | the Spark Connect endpoint and the Python UDF workers |
| `cloud` | cloud object stores |
| `delta`, `iceberg`, `catalog-iceberg-rest` | Delta tables, Iceberg tables, and Iceberg REST catalogs |

The default `cargo install krishiv-cli` build has no `krishiv server` and no web console; the prebuilt binaries and the Docker image carry them. [Packaging matrix](../reference/packaging.md) lists each artifact's features. Building needs Rust 1.97 or newer. Features are additive; the [Rust reference](../reference/rust/index.md) lists them.

## Platforms and versions

<!-- PLATFORMS: the table states what the RC acceptance run passed; Windows x86-64 and macOS x86-64 are in only if their CI jobs pass. -->

| Platform | Python wheel | CLI binary | Docker |
|---|---|---|---|
| Linux x86-64, glibc | yes | yes | yes |
| Linux x86-64, musl (Alpine) | yes | no | yes |
| Linux aarch64, glibc | yes | yes | yes |
| macOS arm64 | yes | yes | no |
| macOS x86-64 | pending | pending | no |
| Windows x86-64 | pending | pending | no |

Python 3.11 to 3.14 on every platform with a wheel. A platform marked pending ships only if its release checks pass.

## What each artifact includes

| Artifact | Delta tables | Iceberg tables | Arrow Flight SQL | Cloud stores (`s3://` ...) |
|---|---|---|---|---|
| Docker image | yes | yes | yes | yes |
| `krishiv` release binary | yes | yes | yes | yes |
| Python wheel | yes | yes, from 0.3.1 (the 0.3.0 wheel: no) | no | yes |

The 0.3.2 release binary is built with `server,ui,connect,flight-sql,cloud,delta,iceberg,catalog-iceberg-rest` (no
`oidc`, no Kafka); a build without a feature refuses its tables (`DATA_SOURCE_NOT_FOUND` for Delta). The Python wheel
has no Flight SQL. A source build gets the same set with those cargo features.

## Check the install

With the Python package and CLI on the host (the pip or cargo routes):

```bash
python -c "import krishiv; print(krishiv.session().sql('SELECT 1 AS ok').collect())"
krishiv --version
```

With only the Docker image, start it on loopback and check its health endpoint (the image has no host CLI or Python package):

```bash
docker run -d --name krishiv -p 127.0.0.1:15002:15002 -p 127.0.0.1:8080:8080 ghcr.io/krishivai/krishiv:0.3.2
# The image serves TLS with a self-signed certificate (-k); retry while the server starts.
curl -fsSk --retry 30 --retry-delay 1 --retry-all-errors https://127.0.0.1:8080/healthz
```
