// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask packaging [--check]` (0.4 IE-13a): which user feature each shipped artifact carries.
//!
//! The artifacts are the Python wheel (and its free-threaded build), the CLI release binaries, the container image,
//! `cargo install krishiv-cli`, the `krishiv` crate (default and `full`) and the npm addon. Their feature lists are
//! read from where the release builds take them (`Cargo.toml` defaults, `RELEASE_FEATURES` in binaries.yml,
//! `KRISHIV_FEATURES` in docker/Dockerfile, `FT_ARGS` in wheels.yml, the addon build script), and `cargo tree` resolves
//! each to the crates and crate features it links. A row is available in an artifact when the crate (or crate
//! feature) that implements it is linked, so a reserved Cargo feature with no effect never counts.
//!
//! Every cell that is not available carries a reason in `ROWS`; a reason on a cell that is available is an error, so
//! the reasons stay true. The command writes `docs/reference/packaging.md` and `tests/packaging/matrix.json`;
//! `--check` (also run by `source-guard`) fails when either differs, so a feature-list change that drops or adds a
//! row in some artifact fails CI until the matrix (and its reasons) is regenerated. Both forms also fail when an
//! artifact would link a crate from a git repository (the Arrow patch excepted): a release takes crates from crates.io.
//! They fail as well when a crate for crates.io depends on one that is not, even optionally (`release_check`).

#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;
use std::process::Command;

const MD: &str = "docs/reference/packaging.md";
const JSON: &str = "tests/packaging/matrix.json";
/// The platform the matrix is resolved for: target-specific dependencies differ by platform, and the release
/// artifacts are built for this one first.
const TARGET: &str = "x86_64-unknown-linux-gnu";

/// Where an artifact's extra features come from.
#[derive(Clone, Copy)]
enum Extra {
    /// Only the package's default features.
    Defaults,
    /// `ABI3_ARGS:` in `.github/workflows/wheels.yml` (crate defaults unless it sets features).
    Abi3Wheel,
    /// These features on top of the defaults.
    Fixed(&'static str),
    /// `RELEASE_FEATURES:` in `.github/workflows/binaries.yml`, on top of the defaults.
    ReleaseFeatures,
    /// `ARG KRISHIV_FEATURES=` in `docker/Dockerfile`, on top of the defaults.
    DockerArg,
    /// `FT_ARGS:` in `.github/workflows/wheels.yml` (`--no-default-features --features ...`).
    FreeThreadedWheel,
    /// The addon build in `.github/scripts/node-addon-build.sh` (`cargo build -p krishiv-node`, default features).
    NodeAddon,
}

/// One shipped artifact: a column of the matrix.
struct Build {
    key: &'static str,
    title: &'static str,
    package: &'static str,
    extra: Extra,
    /// What `cargo xtask budgets` / `wheel-sizes` gate for this artifact (shown on the page).
    budget: &'static str,
}

/// Wheels: their bytes too, gated per platform tag by `cargo xtask wheel-sizes`.
const WHEEL: &str = "bytes per wheel tag (`wheel-sizes`), third-party crates (`budgets`)";
/// `cargo install krishiv-cli`: the `dist` binary's bytes too.
const BINARY: &str = "`dist` binary bytes, third-party crates (`budgets`)";
/// The budget every artifact has: its third-party crate count, gated by `cargo xtask budgets` (0.4 IE-13c).
const CRATES: &str = "third-party crates (`budgets`)";
/// Release binaries and the image: their bytes are measured and reported per platform (`cargo xtask
/// artifact-sizes`, the `sizes` jobs of binaries.yml and docker.yml) but not gated until main is measured. The npm
/// addon is built only by its publish workflow, so its bytes are not measured.
const SIZED: &str = "third-party crates (`budgets`); bytes per platform measured and reported (`artifact-sizes`), not gated";

/// The matrix columns whose bytes `cargo xtask artifact-sizes` gates; a size key is `<column>:<platform>`.
pub const SIZED_ARTIFACTS: &[&str] = &["cli-release", "docker"];

/// Checks an `artifact-sizes` key: `<column>:<platform>`, the column one of [`SIZED_ARTIFACTS`] and the
/// platform non-empty without spaces.
///
/// # Errors
/// Names the key and the columns allowed.
pub fn check_size_key(key: &str) -> Result<(), String> {
    let ok = key.split_once(':').is_some_and(|(column, platform)| {
        SIZED_ARTIFACTS.contains(&column)
            && !platform.is_empty()
            && !platform.contains(char::is_whitespace)
            && !platform.contains(':')
    });
    if ok {
        Ok(())
    } else {
        Err(format!(
            "artifact size key `{key}` is not `<column>:<platform>` with a column of {}",
            SIZED_ARTIFACTS.join(", ")
        ))
    }
}

const BUILDS: &[Build] = &[
    Build {
        key: "wheel",
        title: "Python wheel (`pip install krishiv`)",
        package: "krishiv-python",
        extra: Extra::Abi3Wheel,
        budget: WHEEL,
    },
    Build {
        key: "wheel-cp314t",
        title: "Free-threaded wheel (cp314t)",
        package: "krishiv-python",
        extra: Extra::FreeThreadedWheel,
        budget: WHEEL,
    },
    Build {
        key: "cli-release",
        title: "CLI release binaries (install.sh, GitHub releases)",
        package: "krishiv-cli",
        extra: Extra::ReleaseFeatures,
        budget: SIZED,
    },
    Build {
        key: "docker",
        title: "Container image",
        package: "krishiv-cli",
        extra: Extra::DockerArg,
        budget: SIZED,
    },
    Build {
        key: "cargo-install",
        title: "`cargo install krishiv-cli`",
        package: "krishiv-cli",
        extra: Extra::Defaults,
        budget: BINARY,
    },
    Build {
        key: "crate",
        title: "`krishiv` crate (default features)",
        package: "krishiv",
        extra: Extra::Defaults,
        budget: CRATES,
    },
    Build {
        key: "crate-full",
        title: "`krishiv` crate (`full`)",
        package: "krishiv",
        extra: Extra::Fixed("full"),
        budget: CRATES,
    },
    Build {
        key: "npm",
        title: "npm addon (`npm install krishiv`)",
        package: "krishiv-node",
        extra: Extra::NodeAddon,
        budget: CRATES,
    },
];

/// What implements a row: linked when the crate (or the crate with that feature) is in the artifact's build.
#[derive(Clone, Copy)]
enum Source {
    /// The crate is linked.
    Crate(&'static str),
    /// The crate is linked with this feature on.
    Feature(&'static str, &'static str),
    /// No crate implements it yet.
    Nothing,
}

/// One user feature: a row of the matrix.
struct Row {
    key: &'static str,
    name: &'static str,
    source: Source,
    /// The reason for every cell that is not available and has no entry in `reasons`.
    everywhere: Option<&'static str>,
    /// `(build key, reason)` for the cells that are not available.
    reasons: &'static [(&'static str, &'static str)],
}

/// Why no wheel has Vortex.
const WHEEL_VORTEX: &str = "no published wheel enables `vortex` yet; on Linux its build needs a C++17 compiler and libclang";

/// Why no wheel has PostgreSQL.
const WHEEL_POSTGRES: &str = "no published wheel enables `postgres` yet";
const WHEEL_POSTGRES_CATALOG: &str = "the Python package has no `postgres` catalog yet";
const CRATE_POSTGRES_CATALOG: &str = "the facade does not build it; depend on `krishiv-catalogs` with feature `postgres-session` and register `PostgresFactory`";

const ROWS: &[Row] = &[
    Row {
        key: "delta",
        name: "Delta Lake tables (read, write, DML, MERGE)",
        source: Source::Feature("krishiv-session", "delta"),
        everywhere: None,
        reasons: &[
            (
                "cargo-install",
                "the CLI's default features have no `delta`; `cargo install krishiv-cli --features delta`",
            ),
            ("crate", "opt-in feature `delta`"),
        ],
    },
    Row {
        key: "vortex",
        name: "Vortex files (read and write)",
        source: Source::Feature("krishiv-session", "vortex"),
        everywhere: None,
        reasons: &[
            ("wheel", WHEEL_VORTEX),
            ("wheel-cp314t", WHEEL_VORTEX),
            (
                "cli-release",
                "`vortex` is not in `RELEASE_FEATURES` yet; `cargo install krishiv-cli --features vortex` (on Linux with a C++17 compiler and libclang)",
            ),
            (
                "docker",
                "`vortex` is not in the image's `KRISHIV_FEATURES` yet",
            ),
            (
                "cargo-install",
                "the CLI's default features have no `vortex`; `cargo install krishiv-cli --features vortex` (on Linux with a C++17 compiler and libclang)",
            ),
            ("crate", "opt-in feature `vortex`"),
            (
                "crate-full",
                "`full` does not include `vortex`, which on Linux needs a C++17 compiler and libclang; enable it by name",
            ),
            ("npm", "the addon does not enable `vortex` yet"),
        ],
    },
    Row {
        key: "postgres",
        name: "PostgreSQL tables (`format(\"jdbc\")`: read, preview; write)",
        source: Source::Feature("krishiv-session", "postgres"),
        everywhere: None,
        reasons: &[
            ("wheel", WHEEL_POSTGRES),
            ("wheel-cp314t", WHEEL_POSTGRES),
            (
                "cargo-install",
                "the CLI's default features have no `postgres`; `cargo install krishiv-cli --features postgres`",
            ),
            ("crate", "opt-in feature `postgres`"),
            (
                "crate-full",
                "`full` does not include `postgres`; enable it by name",
            ),
            ("npm", "the addon does not enable `postgres` yet"),
        ],
    },
    Row {
        key: "iceberg-rest",
        name: "Iceberg tables through declared `iceberg-rest` catalogs",
        source: Source::Feature("krishiv-catalogs", "session"),
        everywhere: None,
        reasons: &[
            (
                "cargo-install",
                "the CLI's default features have no `catalog-iceberg-rest`; `cargo install krishiv-cli --features catalog-iceberg-rest`",
            ),
            ("crate", "opt-in feature `iceberg`"),
            ("npm", "the addon has no catalog support yet"),
        ],
    },
    Row {
        key: "iceberg-sql",
        name: "Iceberg tables through declared `sql` catalogs (a SQLite file shared with PyIceberg)",
        source: Source::Feature("krishiv-catalogs", "sqlite"),
        everywhere: None,
        reasons: &[
            (
                "cargo-install",
                "the CLI's default features have no `catalog-sql`; `cargo install krishiv-cli --features catalog-sql`",
            ),
            (
                "crate",
                "the facade does not build SQLite; depend on `krishiv-catalogs` with features `sqlite` and `session` and register `IcebergSqlFactory`",
            ),
            (
                "crate-full",
                "the facade does not build SQLite; depend on `krishiv-catalogs` with features `sqlite` and `session` and register `IcebergSqlFactory`",
            ),
            ("npm", "the addon has no catalog support yet"),
        ],
    },
    Row {
        key: "unity",
        name: "Unity Catalog",
        source: Source::Feature("krishiv-catalogs", "unity"),
        everywhere: None,
        reasons: &[
            (
                "cargo-install",
                "the CLI's default features have no `catalog-unity`; `cargo install krishiv-cli --features catalog-unity`",
            ),
            ("crate", "opt-in feature `unity`"),
            ("npm", "the addon has no catalog support yet"),
        ],
    },
    Row {
        key: "postgres-catalog",
        name: "PostgreSQL databases through declared `postgres` catalogs (read only)",
        source: Source::Feature("krishiv-catalogs", "postgres-session"),
        everywhere: None,
        reasons: &[
            ("wheel", WHEEL_POSTGRES_CATALOG),
            ("wheel-cp314t", WHEEL_POSTGRES_CATALOG),
            (
                "cargo-install",
                "the CLI's default features have no `catalog-postgres`; `cargo install krishiv-cli --features catalog-postgres`",
            ),
            ("crate", CRATE_POSTGRES_CATALOG),
            ("crate-full", CRATE_POSTGRES_CATALOG),
            ("npm", "the addon has no catalog support yet"),
        ],
    },
    Row {
        key: "hive",
        name: "Hive metastore catalogs",
        source: Source::Feature("krishiv-catalogs", "hive"),
        everywhere: Some("no artifact enables `krishiv-catalogs/hive` yet"),
        reasons: &[],
    },
    Row {
        key: "kafka",
        name: "Kafka source for `readStream` (preview)",
        source: Source::Crate("krishiv-connectors-kafka"),
        everywhere: None,
        reasons: &[
            (
                "wheel",
                "the Python package cannot start a streaming query yet",
            ),
            (
                "wheel-cp314t",
                "the Python package cannot start a streaming query yet",
            ),
            (
                "cli-release",
                "the server cannot start a streaming query yet",
            ),
            ("docker", "the server cannot start a streaming query yet"),
            (
                "cargo-install",
                "the CLI cannot start a streaming query yet",
            ),
            ("crate", "opt-in feature `kafka`"),
            ("npm", "the addon cannot start a streaming query yet"),
        ],
    },
    Row {
        key: "kinesis",
        name: "Amazon Kinesis sources and sinks",
        source: Source::Crate("krishiv-connectors-kinesis"),
        everywhere: Some(
            "no artifact links `krishiv-connectors-kinesis` yet; the facade and the CLI have no `kinesis` feature until the connector reads and writes a stream (ADR 0066)",
        ),
        reasons: &[],
    },
    Row {
        key: "cloudfiles",
        name: "File notifications for cloudFiles (Amazon SQS, Azure Queue Storage)",
        source: Source::Crate("krishiv-connectors-cloudfiles"),
        everywhere: Some(
            "no artifact links `krishiv-connectors-cloudfiles` yet; the facade and the CLI have no `cloudfiles` feature until a session can start a cloudFiles stream (ADR 0066)",
        ),
        reasons: &[],
    },
    Row {
        key: "pulsar",
        name: "Apache Pulsar sources and sinks",
        source: Source::Crate("krishiv-connectors-pulsar"),
        everywhere: Some(
            "no artifact links `krishiv-connectors-pulsar` yet; the facade and the CLI have no `pulsar` feature until a session can use the connector (ADR 0066)",
        ),
        reasons: &[],
    },
    Row {
        key: "nats",
        name: "NATS JetStream sources and sinks",
        source: Source::Crate("krishiv-connectors-nats"),
        everywhere: Some(
            "no artifact links `krishiv-connectors-nats` yet; the facade and the CLI have no `nats` feature until the connector reads and writes a stream (ADR 0066)",
        ),
        reasons: &[],
    },
    Row {
        key: "redis",
        name: "Redis Streams sources and sinks",
        source: Source::Crate("krishiv-connectors-redis"),
        everywhere: Some(
            "no artifact links `krishiv-connectors-redis` yet; the facade and the CLI have no `redis` feature until the connector reads and writes a stream (ADR 0066)",
        ),
        reasons: &[],
    },
    Row {
        key: "pubsub",
        name: "Google Pub/Sub sources and sinks",
        source: Source::Crate("krishiv-connectors-pubsub"),
        everywhere: Some(
            "no artifact links `krishiv-connectors-pubsub` yet; the facade and the CLI have no `pubsub` feature until a session can use the connector (ADR 0066)",
        ),
        reasons: &[],
    },
    Row {
        key: "rabbitmq",
        name: "RabbitMQ sources and sinks",
        source: Source::Crate("krishiv-connectors-rabbitmq"),
        everywhere: Some(
            "no artifact links `krishiv-connectors-rabbitmq` yet; the facade and the CLI have no `rabbitmq` feature until a session can use the connector (ADR 0066)",
        ),
        reasons: &[],
    },
    Row {
        key: "mqtt",
        name: "MQTT sources and sinks",
        source: Source::Crate("krishiv-connectors-mqtt"),
        everywhere: Some(
            "no artifact links `krishiv-connectors-mqtt` yet; the facade and the CLI have no `mqtt` feature until a session can use the connector (ADR 0066)",
        ),
        reasons: &[],
    },
    Row {
        key: "fluss",
        name: "Apache Fluss sources and sinks",
        source: Source::Crate("krishiv-connectors-fluss"),
        everywhere: Some(
            "no artifact links `krishiv-connectors-fluss` yet; the facade and the CLI have no `fluss` feature until a session can use the connector (ADR 0066)",
        ),
        reasons: &[],
    },
    Row {
        key: "cdc",
        name: "Change data capture sources",
        source: Source::Crate("krishiv-connectors-cdc"),
        everywhere: Some(
            "no artifact links `krishiv-connectors-cdc` yet; the facade and the CLI have no `cdc` feature until the connector does something (ADR 0066)",
        ),
        reasons: &[],
    },
    Row {
        key: "connect",
        name: "Spark Connect server",
        source: Source::Crate("krishiv-connect-server"),
        everywhere: None,
        reasons: &[
            (
                "cargo-install",
                "the CLI's default features have no `server`; `cargo install krishiv-cli --features server`",
            ),
            ("crate", "opt-in feature `connect`"),
            ("npm", "the addon runs in-process only"),
        ],
    },
    Row {
        key: "flight-sql",
        name: "Arrow Flight SQL server",
        source: Source::Crate("krishiv-flight-sql"),
        everywhere: None,
        reasons: &[
            (
                "wheel",
                "the wheel's in-process Connect server has no Flight SQL; run `krishiv server`",
            ),
            (
                "wheel-cp314t",
                "the wheel's in-process Connect server has no Flight SQL; run `krishiv server`",
            ),
            (
                "cargo-install",
                "the CLI's default features have no `flight-sql`; `cargo install krishiv-cli --features flight-sql`",
            ),
            ("crate", "opt-in feature `flight-sql`"),
            ("npm", "the addon runs in-process only"),
        ],
    },
    Row {
        key: "mcp",
        name: "MCP server (`krishiv mcp`)",
        source: Source::Crate("krishiv-mcp"),
        everywhere: None,
        reasons: &[
            (
                "cargo-install",
                "the CLI's default features have no `mcp`; `cargo install krishiv-cli --features mcp`",
            ),
            ("crate", "opt-in feature `mcp`"),
            ("npm", "the MCP server is a CLI command"),
        ],
    },
    Row {
        key: "ui",
        name: "Web console (UI)",
        source: Source::Crate("krishiv-ui-assets"),
        everywhere: None,
        reasons: &[
            (
                "cargo-install",
                "the CLI's default features have no `ui`; `cargo install krishiv-cli --features ui`",
            ),
            ("crate", "opt-in feature `ui`"),
            ("npm", "the addon has no web console yet"),
        ],
    },
    Row {
        key: "cloud",
        name: "Cloud object stores (`s3://`, `gs://`, `az://`)",
        source: Source::Feature("krishiv-io", "cloud"),
        everywhere: None,
        reasons: &[
            (
                "cargo-install",
                "opt-in feature `cloud` (dependency and size budgets); `cargo install krishiv-cli --features cloud`",
            ),
            (
                "crate",
                "opt-in feature `cloud` (dependency and size budgets)",
            ),
        ],
    },
    Row {
        key: "collations-icu",
        name: "ICU collations (`COLLATE 'UNICODE'`, locales)",
        source: Source::Feature("krishiv-kernels", "collations-icu"),
        everywhere: None,
        reasons: &[
            (
                "wheel",
                "the wheel does not enable `collations-icu` yet; ICU-backed collations fail",
            ),
            (
                "wheel-cp314t",
                "the wheel does not enable `collations-icu` yet; ICU-backed collations fail",
            ),
            (
                "npm",
                "the addon does not enable `collations-icu` yet; ICU-backed collations fail",
            ),
        ],
    },
    Row {
        key: "python-udf",
        name: "Python UDFs",
        source: Source::Crate("krishiv-udf-pool"),
        everywhere: None,
        reasons: &[
            (
                "cargo-install",
                "Python UDFs run in the Connect server; `cargo install krishiv-cli --features server`",
            ),
            (
                "crate",
                "opt-in feature `connect` (the Connect server hosts the Python UDF pool; an embedder also depends on `krishiv-udf-pool` and calls `run_trampoline_if_requested` first in `main`)",
            ),
            ("npm", "the addon registers JavaScript functions only"),
        ],
    },
    Row {
        key: "python-function-catalog",
        name: "Persisted Python functions (SQLite function catalog)",
        source: Source::Feature("krishiv-connect-server", "function-catalog"),
        everywhere: Some(
            "opt-in CLI feature `python-function-catalog` (a C build, bundled SQLite); no artifact enables it",
        ),
        reasons: &[],
    },
    Row {
        key: "wasm-udf",
        name: "WASM UDFs",
        source: Source::Nothing,
        everywhere: Some(
            "no crate implements WASM UDFs yet, so no feature of the facade or the CLI names them (ADR 0066)",
        ),
        reasons: &[],
    },
    Row {
        key: "telemetry-logs",
        name: "JSON logs with query and trace ids (`KRISHIV_LOG=json`)",
        source: Source::Feature("krishiv-session", "telemetry-logs"),
        everywhere: None,
        reasons: &[
            (
                "wheel",
                "the wheel does not enable `telemetry-logs` yet; `KRISHIV_LOG=json` has no effect in it",
            ),
            (
                "wheel-cp314t",
                "the wheel does not enable `telemetry-logs` yet; `KRISHIV_LOG=json` has no effect in it",
            ),
            ("cargo-install", "opt-in feature `telemetry-logs`"),
            ("crate", "opt-in feature `telemetry-logs`"),
            (
                "crate-full",
                "`full` does not include `telemetry-logs`; enable it by name",
            ),
            ("npm", "the addon does not enable `telemetry-logs`"),
        ],
    },
    Row {
        key: "telemetry-otlp",
        name: "OTLP export of query spans and engine metrics",
        source: Source::Feature("krishiv-session", "telemetry-otlp"),
        everywhere: None,
        reasons: &[
            ("wheel", "the wheel does not enable `telemetry-otlp` yet"),
            (
                "wheel-cp314t",
                "the wheel does not enable `telemetry-otlp` yet",
            ),
            (
                "cli-release",
                "`telemetry-otlp` is not in `RELEASE_FEATURES` yet",
            ),
            (
                "docker",
                "`telemetry-otlp` is not in the image's `KRISHIV_FEATURES` yet",
            ),
            ("cargo-install", "opt-in feature `telemetry-otlp`"),
            ("crate", "opt-in feature `telemetry-otlp`"),
            (
                "crate-full",
                "`full` does not include `telemetry-otlp`; enable it by name",
            ),
            ("npm", "the addon does not enable `telemetry-otlp`"),
        ],
    },
];

/// The value after `marker` on the first line (trimmed) that starts with it, in `rel`.
fn line_value(root: &Path, rel: &str, marker: &str) -> Result<String, String> {
    let text = std::fs::read_to_string(root.join(rel)).map_err(|e| format!("{rel}: {e}"))?;
    text.lines()
        .find_map(|l| l.trim().strip_prefix(marker))
        .map(|v| v.trim().to_owned())
        .ok_or_else(|| format!("{rel}: no line starting with `{marker}`"))
}

/// `(default features on, extra features)` of a build, read from the files the release builds read.
fn build_features(root: &Path, build: &Build) -> Result<(bool, String), String> {
    Ok(match build.extra {
        Extra::Defaults => (true, String::new()),
        Extra::Fixed(f) => (true, f.to_owned()),
        Extra::ReleaseFeatures => (
            true,
            line_value(root, ".github/workflows/binaries.yml", "RELEASE_FEATURES:")?,
        ),
        Extra::DockerArg => (
            true,
            line_value(root, "docker/Dockerfile", "ARG KRISHIV_FEATURES=")?,
        ),
        Extra::Abi3Wheel => cargo_args(
            "wheels.yml ABI3_ARGS",
            &line_value(root, ".github/workflows/wheels.yml", "ABI3_ARGS:")?,
            false,
        )?,
        Extra::FreeThreadedWheel => cargo_args(
            "wheels.yml FT_ARGS",
            &line_value(root, ".github/workflows/wheels.yml", "FT_ARGS:")?,
            true,
        )?,
        Extra::NodeAddon => {
            let rel = ".github/scripts/node-addon-build.sh";
            let text =
                std::fs::read_to_string(root.join(rel)).map_err(|e| format!("{rel}: {e}"))?;
            let line = text
                .lines()
                .find(|l| l.trim_start().starts_with("cargo build -p krishiv-node"))
                .ok_or_else(|| format!("{rel}: no `cargo build -p krishiv-node` line"))?;
            if line.contains("--features") || line.contains("--no-default-features") {
                return Err(format!(
                    "{rel}: the addon build sets features (`{}`); teach xtask/src/packaging.rs to read them",
                    line.trim()
                ));
            }
            (true, String::new())
        }
    })
}

/// `(default features on, extra features)` of cargo arguments: `--no-default-features`, and every
/// `--features a,b`, `--features=a,b` or `-F a` joined. `--all-features` is refused (no column can
/// say what it means); so are a missing feature list when `features_required`, and a flag with no
/// value.
fn cargo_args(what: &str, args: &str, features_required: bool) -> Result<(bool, String), String> {
    let mut defaults = true;
    let mut features: Vec<&str> = Vec::new();
    let mut seen = false;
    let mut words = args.split_whitespace();
    while let Some(word) = words.next() {
        let list = match word {
            "--no-default-features" => {
                defaults = false;
                continue;
            }
            "--all-features" => {
                return Err(format!(
                    "{what} sets `--all-features`; teach xtask/src/packaging.rs what it means: {args}"
                ));
            }
            "--features" | "-F" => Some(
                words
                    .next()
                    .ok_or_else(|| format!("{what}: `{word}` has no value: {args}"))?,
            ),
            _ => word.strip_prefix("--features="),
        };
        if let Some(list) = list {
            seen = true;
            features.extend(
                list.split([',', ' '])
                    .map(str::trim)
                    .filter(|f| !f.is_empty()),
            );
        }
    }
    if features_required && !seen {
        return Err(format!("{what} has no `--features`: {args}"));
    }
    Ok((defaults, features.join(",")))
}

/// Crate name -> the features `cargo tree` resolves for it in one build.
type Resolved = BTreeMap<String, BTreeSet<String>>;

/// Parses `cargo tree --prefix none -f '{p}|{f}'` output.
fn parse_tree(out: &str) -> Resolved {
    let mut crates = Resolved::new();
    for line in out.lines() {
        let Some((package, features)) = line.split_once('|') else {
            continue;
        };
        let Some(name) = package.split_whitespace().next() else {
            continue;
        };
        let set = crates.entry(name.to_owned()).or_default();
        let features = features.trim().trim_end_matches("(*)").trim();
        set.extend(
            features
                .split(',')
                .filter(|f| !f.is_empty())
                .map(str::to_owned),
        );
    }
    crates
}

/// Counts the distinct third-party packages (name and version; path crates excluded, as in
/// [`crate::budgets::count_tree_crates`]) in `cargo tree --prefix none -f '{p}|{f}'` output.
fn count_third_party(out: &str) -> u64 {
    let set: BTreeSet<&str> = out
        .lines()
        .filter_map(|l| l.split_once('|').map(|(p, _)| p.trim()))
        // `{p}` ends in ` (proc-macro)` for a proc macro: the same crate either way.
        .map(|p| p.strip_suffix(" (proc-macro)").unwrap_or(p))
        .filter(|p| !p.is_empty() && !p.contains(" (/"))
        .collect();
    u64::try_from(set.len()).unwrap_or(u64::MAX)
}

/// The git repositories a shipped artifact may take crates from: the Arrow and iceberg patches of the root
/// `Cargo.toml` (ADR 0028 updates 2026-11-22 and 2026-12-31). Each goes when its patch goes.
const GIT_SOURCES_ALLOWED: &[&str] = &[
    "https://github.com/KrishivAI/arrow-rs",
    "https://github.com/KrishivAI/iceberg-rust",
];

/// The packages in `cargo tree --prefix none -f '{p}|{f}'` output that come from a git repository outside
/// [`GIT_SOURCES_ALLOWED`]: what a release must not carry, such as Sarathi before it is on crates.io.
fn unreleased_git_crates(out: &str) -> BTreeSet<&str> {
    out.lines()
        .filter_map(|l| l.split_once('|').map(|(p, _)| p.trim()))
        .filter(|p| {
            // A git package shows its source: `name v1.2.3 (https://host/repo?rev=abc#abc)`; a path package shows a
            // path and a registry package nothing. A proc macro has `(proc-macro)` before it.
            p.rsplit_once(" (")
                .map(|(_, source)| source)
                .filter(|source| source.contains("://"))
                .is_some_and(|source| {
                    let repo = source.split(['?', '#', ')']).next().unwrap_or(source);
                    !GIT_SOURCES_ALLOWED.contains(&repo.trim_end_matches(".git"))
                })
        })
        .collect()
}

/// Fails when an artifact's tree has a crate from git: `artifacts` pairs a matrix column with its `cargo tree` output.
fn check_git_crates(artifacts: &[(&str, &str)]) -> Result<(), String> {
    let hits: Vec<String> = artifacts
        .iter()
        .flat_map(|(key, out)| {
            unreleased_git_crates(out).into_iter().map(move |package| {
                format!(
                    "{key}: links {package} from git; a shipped artifact takes its crates from crates.io"
                )
            })
        })
        .collect();
    if hits.is_empty() {
        Ok(())
    } else {
        Err(hits.join("\n"))
    }
}

/// Fails when a crate for crates.io depends on one of ours that is not, such as `krishiv-assistant` while it needs a
/// crate from git. `cargo tree` leaves an optional dependency out, so this reads the manifests.
fn check_unlisted_dependencies(root: &Path) -> Result<(), String> {
    let hits: Vec<String> = crate::release_check::unlisted_dependencies(root)?
        .into_iter()
        .map(|(name, dependency)| {
            format!("{name}: is for crates.io and depends on {dependency}, which is not")
        })
        .collect();
    if hits.is_empty() {
        Ok(())
    } else {
        Err(hits.join("\n"))
    }
}

/// The raw `cargo tree` output of `package` with (or without) its default features plus `features`.
fn run_tree(root: &Path, package: &str, defaults: bool, features: &str) -> Result<String, String> {
    let mut cmd = Command::new(std::env::var("CARGO").unwrap_or_else(|_| "cargo".into()));
    cmd.current_dir(root).args([
        "tree", "--locked", "--color", "never", "-p", package, "-e", "normal", "--target", TARGET,
        "--prefix", "none", "-f", "{p}|{f}",
    ]);
    if !defaults {
        cmd.arg("--no-default-features");
    }
    if !features.is_empty() {
        cmd.args(["--features", features]);
    }
    let out = cmd
        .output()
        .map_err(|e| format!("cannot run cargo tree: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "cargo tree -p {package} failed:\n{}",
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// The build's flags as the page shows them and the raw `cargo tree` output.
fn tree(root: &Path, build: &Build) -> Result<(String, String), String> {
    let (defaults, features) = build_features(root, build)?;
    let out = run_tree(root, build.package, defaults, &features)?;
    let mut flags = if defaults {
        String::new()
    } else {
        "--no-default-features ".to_owned()
    };
    if !features.is_empty() {
        let _ = write!(flags, "--features {features}");
    }
    Ok((flags.trim_end().to_owned(), out))
}

/// The packages whose Cargo features must each link something (ADR 0066 decision 3).
const FEATURE_PACKAGES: &[(&str, &str)] = &[
    ("krishiv", "crates/krishiv/Cargo.toml"),
    ("krishiv-cli", "crates/krishiv-cli/Cargo.toml"),
];

/// The features of `package` whose activation changes nothing in `base`: `with` maps a feature to what `cargo tree`
/// resolves with it on top of `base` (no crate added and no crate feature turned on).
fn no_op_features(base: &Resolved, with: &BTreeMap<String, Resolved>) -> Vec<String> {
    with.iter()
        .filter(|(_, resolved)| *resolved == base)
        .map(|(feature, _)| feature.clone())
        .collect()
}

/// ADR 0066 decision 3: a facade or CLI feature that adds no crate and turns on no crate feature is a reserved name
/// with no effect, and an error.
fn check_features_link_something(root: &Path) -> Result<(), String> {
    let mut hits = Vec::new();
    for (package, manifest) in FEATURE_PACKAGES {
        let text =
            std::fs::read_to_string(root.join(manifest)).map_err(|e| format!("{manifest}: {e}"))?;
        let doc: toml::Table = text.parse().map_err(|e| format!("{manifest}: {e}"))?;
        let names: Vec<String> = doc
            .get("features")
            .and_then(toml::Value::as_table)
            .map(|t| t.keys().filter(|k| *k != "default").cloned().collect())
            .unwrap_or_default();
        // The root package lists its own enabled features, the one under test included: leave it out.
        let others = |out: &str| {
            let mut r = parse_tree(out);
            r.remove(*package);
            r
        };
        let base = others(&run_tree(root, package, false, "")?);
        let mut with = BTreeMap::new();
        for name in names {
            with.insert(
                name.clone(),
                others(&run_tree(root, package, false, &name)?),
            );
        }
        hits.extend(no_op_features(&base, &with).into_iter().map(|f| {
            format!(
                "{manifest}: feature `{f}` links no crate and turns on no crate feature (ADR 0066)"
            )
        }));
    }
    if hits.is_empty() {
        Ok(())
    } else {
        Err(hits.join("\n"))
    }
}

/// Third-party crates linked by each artifact of the matrix, keyed by its key (`wheel`, `cli-release`, ...): the
/// `artifact_crates` budget of `cargo xtask budgets` (0.4 IE-13c), resolved from the same feature lists as the matrix.
///
/// Empty outside a Krishiv checkout.
///
/// # Errors
/// Returns an error when a feature list cannot be read or `cargo tree` fails.
pub fn artifact_crates(root: &Path) -> Result<BTreeMap<String, u64>, String> {
    // Another project (`budgets --repo`) has no matrix.
    if !root.join("crates/krishiv-cli/Cargo.toml").is_file() {
        return Ok(BTreeMap::new());
    }
    BUILDS
        .iter()
        .map(|b| Ok((b.key.to_owned(), count_third_party(&tree(root, b)?.1))))
        .collect()
}

fn available(source: Source, crates: &Resolved) -> bool {
    match source {
        Source::Crate(name) => crates.contains_key(name),
        Source::Feature(name, feature) => crates.get(name).is_some_and(|f| f.contains(feature)),
        Source::Nothing => false,
    }
}

/// One evaluated cell: `None` when available, else the reason.
type Cell = Option<&'static str>;

/// The cells of every row (in [`BUILDS`] order), or every inconsistency between [`ROWS`] and the builds.
fn evaluate(rows: &[Row], resolved: &[Resolved]) -> Result<Vec<Vec<Cell>>, String> {
    let mut errors = Vec::new();
    let mut table = Vec::new();
    for row in rows {
        for (key, _) in row.reasons {
            if !BUILDS.iter().any(|b| b.key == *key) {
                errors.push(format!(
                    "row `{}`: a reason for an unknown artifact `{key}`",
                    row.key
                ));
            }
        }
        let mut cells = Vec::new();
        for (build, crates) in BUILDS.iter().zip(resolved) {
            let own = row
                .reasons
                .iter()
                .find(|(k, _)| *k == build.key)
                .map(|(_, r)| *r);
            if available(row.source, crates) {
                if own.is_some() {
                    errors.push(format!(
                        "row `{}`: `{}` now has it; drop its reason in xtask/src/packaging.rs",
                        row.key, build.key
                    ));
                }
                cells.push(None);
            } else if let Some(reason) = own.or(row.everywhere) {
                cells.push(Some(reason));
            } else {
                errors.push(format!(
                    "row `{}`: `{}` does not have it; add the reason to xtask/src/packaging.rs",
                    row.key, build.key
                ));
                cells.push(Some(""));
            }
        }
        table.push(cells);
    }
    if errors.is_empty() {
        Ok(table)
    } else {
        Err(errors.join("\n"))
    }
}

fn render_md(flags: &[String], table: &[Vec<Cell>]) -> String {
    let mut md = String::from(
        "---\ntitle: Packaging matrix\ndescription: Which features each Krishiv artifact (wheel, CLI, image, crate, npm) carries.\n---\n\n\
         <!-- Generated by `cargo xtask packaging`; do not edit. -->\n\n\
         Which user features each Krishiv artifact carries. A feature is listed as available when the crate that \
         implements it is linked into the artifact's release build, read from the feature lists the release builds \
         use. Every feature an artifact lacks has its reason below the table.\n\n",
    );
    md.push_str("| Feature |");
    for b in BUILDS {
        let _ = write!(md, " {} |", b.title);
    }
    md.push_str("\n|---|");
    for _ in BUILDS {
        md.push_str("---|");
    }
    md.push('\n');
    for (row, cells) in ROWS.iter().zip(table) {
        let _ = write!(md, "| {} |", row.name);
        for c in cells {
            md.push_str(if c.is_none() { " yes |" } else { " no |" });
        }
        md.push('\n');
    }
    md.push_str("\n## Why a feature is missing\n");
    for (row, cells) in ROWS.iter().zip(table) {
        if cells.iter().all(Option::is_none) {
            continue;
        }
        let _ = write!(md, "\n### {}\n\n", row.name);
        let mut by_reason: Vec<(&str, Vec<&str>)> = Vec::new();
        for (b, c) in BUILDS.iter().zip(cells) {
            if let Some(reason) = c {
                match by_reason.iter_mut().find(|(r, _)| r == reason) {
                    Some((_, titles)) => titles.push(b.title),
                    None => by_reason.push((reason, vec![b.title])),
                }
            }
        }
        for (reason, titles) in by_reason {
            let _ = writeln!(md, "- {}: {reason}.", titles.join(", "));
        }
    }
    md.push_str(
        "\n## Build flags and size budgets\n\n\
         A pull request that grows a gated measure (third-party crates, wheel bytes, the `dist` binary's bytes) by \
         more than 5% over main needs the `budget-approved` label. The release binaries' and the image's bytes are \
         measured and reported per platform, not yet compared with main.\n\n| Artifact | Package | Features | Budget |\n|---|---|---|---|\n",
    );
    for (b, f) in BUILDS.iter().zip(flags) {
        let f = if f.is_empty() { "default" } else { f.as_str() };
        let _ = writeln!(
            md,
            "| {} | `{}` | `{f}` | {} |",
            b.title, b.package, b.budget
        );
    }
    md
}

fn render_json(flags: &[String], table: &[Vec<Cell>]) -> Result<String, String> {
    let builds: Vec<_> = BUILDS
        .iter()
        .zip(flags)
        .map(|(b, f)| {
            serde_json::json!({ "key": b.key, "title": b.title, "package": b.package, "flags": f, "budget": b.budget })
        })
        .collect();
    let rows: Vec<_> = ROWS
        .iter()
        .zip(table)
        .map(|(row, cells)| {
            let cells: Vec<_> = BUILDS
                .iter()
                .zip(cells)
                .map(|(b, c)| serde_json::json!({ "artifact": b.key, "available": c.is_none(), "reason": c }))
                .collect();
            serde_json::json!({ "key": row.key, "name": row.name, "cells": cells })
        })
        .collect();
    let mut s =
        serde_json::to_string_pretty(&serde_json::json!({ "artifacts": builds, "features": rows }))
            .map_err(|e| e.to_string())?;
    s.push('\n');
    Ok(s)
}

/// The generated `(path, text)` pairs.
fn generate(root: &Path) -> Result<[(&'static str, String); 2], String> {
    check_features_link_something(root)?;
    check_unlisted_dependencies(root)?;
    let mut flags = Vec::new();
    let mut trees = Vec::new();
    for b in BUILDS {
        let (f, out) = tree(root, b)?;
        flags.push(f);
        trees.push((b.key, out));
    }
    let sources: Vec<(&str, &str)> = trees.iter().map(|(k, out)| (*k, out.as_str())).collect();
    check_git_crates(&sources)?;
    let resolved: Vec<Resolved> = trees.iter().map(|(_, out)| parse_tree(out)).collect();
    let table = evaluate(ROWS, &resolved)?;
    Ok([
        (MD, render_md(&flags, &table)),
        (JSON, render_json(&flags, &table)?),
    ])
}

/// The generated files that differ from the committed ones, as `source-guard` hits; nothing outside a Krishiv
/// checkout (no `crates/krishiv-cli`).
///
/// # Errors
/// Returns an error when a feature list cannot be read, `cargo tree` fails or the matrix is inconsistent.
pub fn stale(root: &Path) -> Result<Vec<String>, String> {
    if !root.join("crates/krishiv-cli/Cargo.toml").is_file() {
        return Ok(Vec::new());
    }
    Ok(generate(root)?
        .into_iter()
        .filter(|(path, text)| {
            std::fs::read_to_string(root.join(path)).ok().as_deref() != Some(text.as_str())
        })
        .map(|(path, _)| format!("{path} is stale; run `cargo xtask packaging`"))
        .collect())
}

/// Writes the matrix, or with `check` compares it with the committed files.
///
/// # Errors
/// Returns an error when generation fails, a write fails, or (`check`) a file is stale.
pub fn run(root: &Path, check: bool) -> Result<(), String> {
    if check {
        let hits = stale(root)?;
        return if hits.is_empty() {
            println!("packaging: OK");
            Ok(())
        } else {
            Err(hits.join("\n"))
        };
    }
    for (path, text) in generate(root)? {
        let p = root.join(path);
        if let Some(dir) = p.parent() {
            std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        }
        std::fs::write(&p, text).map_err(|e| format!("{}: {e}", p.display()))?;
        println!("wrote {path}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_feature_that_changes_nothing_is_a_no_op() {
        let base = resolved(&[("a", &[]), ("b", &["x"])]);
        let with = BTreeMap::from([
            ("reserved".to_owned(), base.clone()),
            (
                "adds-crate".to_owned(),
                resolved(&[("a", &[]), ("b", &["x"]), ("c", &[])]),
            ),
            (
                "adds-feature".to_owned(),
                resolved(&[("a", &[]), ("b", &["x", "y"])]),
            ),
        ]);
        assert_eq!(no_op_features(&base, &with), vec!["reserved".to_owned()]);
    }

    #[test]
    fn size_keys_name_a_sized_column_and_a_platform() {
        assert!(check_size_key("cli-release:x86_64-unknown-linux-gnu").is_ok());
        assert!(check_size_key("docker:linux/amd64").is_ok());
        for bad in [
            "npm:linux-x64-gnu",
            "wheel:x",
            "cli-release",
            "cli-release:",
            "docker:a b",
            "docker:a:b",
            "docker",
        ] {
            let err = check_size_key(bad).expect_err(bad);
            assert!(err.contains("cli-release, docker"), "{err}");
        }
        let keys: Vec<&str> = BUILDS
            .iter()
            .filter(|b| b.budget == SIZED)
            .map(|b| b.key)
            .collect();
        assert_eq!(
            keys, SIZED_ARTIFACTS,
            "the page and the gate name the same columns"
        );
    }

    fn resolved(entries: &[(&str, &[&str])]) -> Resolved {
        entries
            .iter()
            .map(|(n, f)| ((*n).to_owned(), f.iter().map(|s| (*s).to_owned()).collect()))
            .collect()
    }

    #[test]
    fn third_party_crates_are_distinct_versions_without_path_crates() {
        let out = "krishiv-io v0.3.0 (/x/crates/krishiv-io)|cloud\n\
                   arrow-array v57.0.0|default\n\
                   arrow-array v57.0.0|default (*)\n\
                   hashbrown v0.15.2|\n\
                   hashbrown v0.16.0|default\n\
                   serde_derive v1.0.219 (proc-macro)|\n\
                   serde_derive v1.0.219 (proc-macro)| (*)\n\
                   serde_derive v1.0.219|\n";
        assert_eq!(count_third_party(out), 4);
        assert_eq!(count_third_party(""), 0);
    }

    #[test]
    fn a_crate_from_git_fails_the_artifact_that_links_it() {
        let clean = "krishiv-cli v0.4.0 (/x/crates/krishiv-cli)|default\n\
                     serde_derive v1.0.219 (proc-macro)|\n\
                     arrow v60.2.0 (https://github.com/KrishivAI/arrow-rs?rev=db75bd4#db75bd43)|\n\
                     iceberg v0.11.0 (https://github.com/KrishivAI/iceberg-rust?rev=d59c914#d59c9143)|\n\
                     iceberg-property-macro v0.11.0 (proc-macro) (https://github.com/KrishivAI/iceberg-rust?rev=d59c914#d59c9143)|\n";
        assert_eq!(
            check_git_crates(&[("docker", clean), ("npm", clean)]),
            Ok(())
        );

        let linked = format!(
            "{clean}sarathi v0.0.0 (https://github.com/KrishivAI/sarathi?rev=26a0c26#26a0c26f)|\n\
             sarathi v0.0.0 (https://github.com/KrishivAI/sarathi?rev=26a0c26#26a0c26f)| (*)\n"
        );
        let error = check_git_crates(&[("docker", clean), ("cli-release", &linked)]).unwrap_err();
        assert_eq!(error.lines().count(), 1, "one line per crate: {error}");
        assert!(
            error.starts_with("cli-release: links sarathi v0.0.0 (https://"),
            "{error}"
        );
    }

    #[test]
    fn a_repository_that_only_starts_like_an_allowed_one_is_refused() {
        let out = "x v1.0.0 (https://github.com/KrishivAI/arrow-rs-fork?rev=1#1)|\n\
                   y v1.0.0 (ssh://git@github.com/KrishivAI/arrow-rs#1)|\n\
                   z v1.0.0 (https://github.com/apache/iceberg-rust?rev=1#1)|\n\
                   m v1.0.0 (proc-macro) (https://github.com/apache/iceberg-rust?rev=1#1)|\n";
        assert_eq!(unreleased_git_crates(out).len(), 4);
    }

    #[test]
    fn a_crate_for_the_registry_may_not_depend_on_one_that_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let write = |path: &str, text: &str| {
            let path = dir.path().join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        };
        write(
            ".github/scripts/publish-crates.txt",
            "krishiv-common\nkrishiv-cli\n",
        );
        write("crates/krishiv-common/Cargo.toml", "");
        write("crates/krishiv-assistant/Cargo.toml", "");
        // `krishiv-client` is no crate of this workspace: it comes from crates.io.
        let common = "[dependencies]\nkrishiv-common = { workspace = true }\n\
                      krishiv-client = { workspace = true }\n";
        write("crates/krishiv-cli/Cargo.toml", common);
        assert_eq!(check_unlisted_dependencies(dir.path()), Ok(()));

        let optional =
            format!("{common}krishiv-assistant = {{ workspace = true, optional = true }}\n");
        write("crates/krishiv-cli/Cargo.toml", &optional);
        assert_eq!(
            check_unlisted_dependencies(dir.path()).unwrap_err(),
            "krishiv-cli: is for crates.io and depends on krishiv-assistant, which is not"
        );

        // A test may use it: the uploaded crate does not name it.
        let test_only = format!("{common}[dev-dependencies]\nkrishiv-assistant.workspace = true\n");
        write("crates/krishiv-cli/Cargo.toml", &test_only);
        assert_eq!(check_unlisted_dependencies(dir.path()), Ok(()));
    }

    #[test]
    fn artifact_crates_is_empty_outside_a_krishiv_checkout() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(artifact_crates(dir.path()), Ok(BTreeMap::new()));
    }

    #[test]
    fn tree_lines_give_crates_and_their_features() {
        let out = "krishiv-io v0.3.0 (/x/crates/krishiv-io)|cloud\n\
                   krishiv-io v0.3.0 (/x/crates/krishiv-io)|cloud (*)\n\
                   krishiv-session v0.3.0 (/x)|delta,tls\n\
                   arrow v57.0.0|\n";
        let got = parse_tree(out);
        assert_eq!(got["krishiv-io"], BTreeSet::from(["cloud".to_owned()]));
        assert_eq!(got["krishiv-session"].len(), 2);
        assert!(got["arrow"].is_empty());
    }

    #[test]
    fn a_crate_or_crate_feature_decides_a_cell() {
        let crates = resolved(&[("krishiv-session", &["delta"]), ("krishiv-mcp", &[])]);
        assert!(available(Source::Crate("krishiv-mcp"), &crates));
        assert!(!available(
            Source::Crate("krishiv-connectors-kafka"),
            &crates
        ));
        assert!(available(
            Source::Feature("krishiv-session", "delta"),
            &crates
        ));
        assert!(!available(
            Source::Feature("krishiv-session", "telemetry-otlp"),
            &crates
        ));
        assert!(!available(Source::Nothing, &crates));
    }

    fn one_row(
        reasons: &'static [(&'static str, &'static str)],
        everywhere: Option<&'static str>,
    ) -> Row {
        Row {
            key: "x",
            name: "X",
            source: Source::Crate("x"),
            everywhere,
            reasons,
        }
    }

    #[test]
    fn a_missing_cell_needs_a_reason_and_an_available_one_must_not_have_one() {
        let with: Vec<Resolved> = BUILDS.iter().map(|_| resolved(&[("x", &[])])).collect();
        let without: Vec<Resolved> = BUILDS.iter().map(|_| Resolved::new()).collect();

        let err = evaluate(&[one_row(&[], None)], &without).unwrap_err();
        assert!(
            err.contains("`wheel` does not have it; add the reason"),
            "{err}"
        );
        let err = evaluate(&[one_row(&[("wheel", "because")], None)], &with).unwrap_err();
        assert!(err.contains("`wheel` now has it; drop its reason"), "{err}");
        let err = evaluate(&[one_row(&[("nope", "r")], Some("all"))], &without).unwrap_err();
        assert!(err.contains("unknown artifact `nope`"), "{err}");

        let table = evaluate(&[one_row(&[("npm", "own")], Some("all"))], &without).unwrap();
        assert_eq!(table[0][0], Some("all"));
        assert_eq!(table[0][BUILDS.len() - 1], Some("own"));
        assert!(
            evaluate(&[one_row(&[], None)], &with).unwrap()[0]
                .iter()
                .all(Option::is_none)
        );
    }

    #[test]
    fn cargo_args_read_every_feature_form() {
        assert_eq!(
            cargo_args("t", "--profile dist --locked", false),
            Ok((true, String::new()))
        );
        assert_eq!(
            cargo_args("t", "--locked --no-default-features --features a,b", true),
            Ok((false, "a,b".to_owned()))
        );
        assert_eq!(
            cargo_args("t", "--features=a,b --features c -F d", false),
            Ok((true, "a,b,c,d".to_owned()))
        );
        assert!(
            cargo_args("t", "--profile dist", true)
                .unwrap_err()
                .contains("has no `--features`")
        );
        assert!(
            cargo_args("t", "--all-features", false)
                .unwrap_err()
                .contains("--all-features")
        );
        assert!(
            cargo_args("t", "--locked --features", false)
                .unwrap_err()
                .contains("has no value")
        );
    }
}
