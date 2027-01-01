// SPDX-License-Identifier: Apache-2.0
//! Krishiv command line binary (layer L7).

// `deny` rather than `forbid`: the allocator test must call a C API (see `tests`).
#![deny(unsafe_code)]

mod archive;
mod bundle;
mod check_compat;
mod common;
mod complete;
#[cfg(all(feature = "server", unix))]
mod container;
#[cfg(feature = "server")]
mod coordinator_dir;
mod deadline;
#[cfg(feature = "server")]
mod doctor;
mod editor;
mod format;
#[cfg(feature = "server")]
mod health;
mod highlight;
mod history;
#[cfg(feature = "mcp-http")]
mod mcp_auth;
#[cfg(feature = "mcp-http")]
mod mcp_http;
mod pipe;
mod pipeline;
mod repl;
#[cfg(feature = "server")]
mod server;
#[cfg(feature = "server")]
mod server_telemetry;
mod sql;
#[cfg(feature = "server")]
mod stderr_report;
#[cfg(feature = "server")]
mod suggest;
#[cfg(feature = "server")]
mod tls_watch;
#[cfg(feature = "ui")]
mod ui;

use clap::Parser;

#[cfg(all(
    feature = "mimalloc",
    not(all(target_os = "linux", target_env = "gnu"))
))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// mimalloc, with blocks of `krishiv_alloc::remap::THRESHOLD` bytes and more
/// as their own mappings, grown by `mremap` (perf gate L5 C3).
#[cfg(all(feature = "mimalloc", target_os = "linux", target_env = "gnu"))]
#[global_allocator]
static GLOBAL: krishiv_alloc::remap::Binary<mimalloc::MiMalloc> =
    krishiv_alloc::remap::Remap(mimalloc::MiMalloc);

/// `--version` output: the crate version plus build info the bench harness reads
/// (`allocator=<name>`, one `key=value` per line).
#[cfg(all(
    feature = "mimalloc",
    not(all(target_os = "linux", target_env = "gnu"))
))]
const LONG_VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), "\nallocator=mimalloc");
/// `--version` output: the crate version plus build info the bench harness reads
/// (`allocator=<name>`, one `key=value` per line). The remap threshold is part
/// of the name, so results before and after a threshold change stay apart.
#[cfg(all(feature = "mimalloc", target_os = "linux", target_env = "gnu"))]
const LONG_VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), "\nallocator=mimalloc+remap-8MiB");
/// `--version` output: the crate version plus build info the bench harness reads
/// (`allocator=<name>`, one `key=value` per line).
#[cfg(not(feature = "mimalloc"))]
const LONG_VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), "\nallocator=system");

/// [`LONG_VERSION`] plus `commit=`: `KRISHIV_GIT_SHA` at build time, as `build_info()` in Python.
fn long_version() -> &'static str {
    static TEXT: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        let commit = option_env!("KRISHIV_GIT_SHA")
            .filter(|sha| !sha.is_empty())
            .unwrap_or("unknown");
        format!("{LONG_VERSION}\ncommit={commit}")
    });
    &TEXT
}

/// Krishiv: a Spark-compatible batch and streaming engine.
#[derive(Parser)]
#[command(name = "krishiv", version, long_version = long_version())]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Report Spark functions in `.py`, `.sql` and `.ipynb` files that Krishiv does not fully support.
    #[command(name = "check-compat")]
    CheckCompat(check_compat::CheckArgs),
    /// Run SQL from `-e`, `-f` or stdin and print the result.
    Sql(sql::SqlArgs),
    /// Run and manage declarative pipelines (`spark-pipeline.yml` projects).
    Pipeline(pipeline::PipelineArgs),
    /// Sign in to a Krishiv platform (device code, or `--token-stdin`) and store the token.
    #[cfg(feature = "platform")]
    Login(krishiv_client::commands::LoginArgs),
    /// Show who the stored platform token belongs to.
    #[cfg(feature = "platform")]
    Whoami(krishiv_client::commands::WhoamiArgs),
    /// Revoke the stored platform token and forget it here.
    #[cfg(feature = "platform")]
    Logout(krishiv_client::commands::LogoutArgs),
    /// Collect a redacted diagnostic archive.
    ///
    /// Per-statement failures are recorded in the bundle and the exit status
    /// stays 0; only I/O or setup failures exit non-zero (unlike
    /// `krishiv sql`, which exits 1 on a query error).
    #[command(name = "debug-bundle")]
    DebugBundle(bundle::BundleArgs),
    /// Serve read-only MCP tools over stdio (design P2-T095).
    #[cfg(feature = "mcp")]
    Mcp {
        /// Directory whose parquet files are the tables; files outside it cannot be read.
        #[arg(long)]
        data: std::path::PathBuf,
        /// Run even as uid 0.
        #[arg(long)]
        allow_root: bool,
    },
    /// Run Krishiv single-node: serve Spark Connect (port 15002) and the admin API (port 8080; the web UI with `ui`).
    #[cfg(feature = "server")]
    Server(server::ServerArgs),
    /// Check a `krishiv server` configuration without starting it: settings, authentication,
    /// TLS files, ports, directories and path allow lists; exit 1 when a check fails.
    #[cfg(feature = "server")]
    Doctor(doctor::DoctorArgs),
    /// Ask the `krishiv server` on this host whether it is up (`/healthz`, HTTP or HTTPS):
    /// exit 0 when it answers 200, else 1.
    #[cfg(feature = "server")]
    Health(health::HealthArgs),
    /// The key, tokens and revocations of a server's own MCP token issuer (`krishiv.mcp.issuer.*`).
    #[cfg(feature = "mcp-http")]
    Auth(mcp_auth::AuthArgs),
    /// Open stored query profiles in the web UI with no server and no engine (`krishiv.history.path` stores).
    #[cfg(feature = "ui")]
    Ui(ui::UiArgs),
}

/// `KRISHIV_LOG=json` turns on JSON log records on stderr (query, session and trace ids on each;
/// at most `KRISHIV_LOG_RATE` events per callsite per second, default 50). Anything else: off.
#[cfg(feature = "telemetry-logs")]
pub(crate) fn log_rate_from_env() -> Option<u32> {
    std::env::var("KRISHIV_LOG")
        .is_ok_and(|v| v.eq_ignore_ascii_case("json"))
        .then(|| {
            std::env::var("KRISHIV_LOG_RATE")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(50)
        })
}

/// The JSON records of every command but `server`, which installs them with its telemetry.
#[cfg(feature = "telemetry-logs")]
#[expect(clippy::print_stderr, reason = "CLI binary: stderr is its interface")]
fn install_logs_unless_server(command: &Command) {
    #[cfg(feature = "server")]
    if matches!(command, Command::Server(_)) {
        return;
    }
    #[cfg(not(feature = "server"))]
    let _ = command;
    if let Some(rate) = log_rate_from_env()
        && let Err(e) = krishiv_session::logging::install_json_logs(rate)
    {
        eprintln!("krishiv: JSON logs not enabled: {e}");
    }
}

fn main() -> std::process::ExitCode {
    // First, so a CPU older than the build targets gets a message instead of SIGILL.
    // `run` holds everything else: the compiler may use the build's CPU level in the
    // prologue of a function with large locals, which must not come before the check.
    krishiv_common::cpu::check_or_exit();
    // `krishiv __udf-worker ...`: the Python UDF worker's sandbox trampoline (P3-T014b). Before
    // anything starts a thread: it confines this thread and replaces the process, returning only
    // on failure.
    #[cfg(any(feature = "connect", feature = "server"))]
    if let Some(code) = krishiv_udf_pool::run_trampoline_if_requested() {
        return code;
    }
    krishiv::register_build_features(&bundle::feature_states());
    #[cfg(any(feature = "catalog-sql", feature = "python-function-catalog"))]
    register_catalog_format();
    #[cfg(feature = "mimalloc")]
    install_allocator_policy();
    warn_invalid_kernel_target_cap();
    run();
    std::process::ExitCode::SUCCESS
}

/// The SQLite catalog file as a `format` row of `system.capabilities`: the session does not link the
/// catalog crate, so the binary that does reports it. Older files are upgraded when opened.
#[cfg(any(feature = "catalog-sql", feature = "python-function-catalog"))]
fn register_catalog_format() {
    let version = krishiv_catalogs::sqlite::FORMAT_VERSION;
    krishiv_session::register_format(
        "catalog_sqlite",
        &version.to_string(),
        &format!("reads=1-{version}"),
    );
}

/// `KRISHIV_KERNEL_TARGET` naming no kernel target is ignored by the kernels: say so, so a typo
/// in a support case or a per-target benchmark does not pass for a capped run.
#[expect(clippy::print_stderr, reason = "CLI binary: stderr is its interface")]
fn warn_invalid_kernel_target_cap() {
    if let Err(e) = krishiv_kernels::Target::cap_from_env() {
        eprintln!("krishiv: {e}; ignored");
    }
}

/// Allocator policy is this binary's (it owns the global allocator): under
/// memory pressure, threads return freed memory to the OS. With a configured
/// limit that is not generous, mimalloc also purges promptly (set before
/// `main`, see `krishiv_alloc`). Every limited root pool keeps the resident
/// set within its reservations plus an allowance, the default limit (80% of
/// the container, lowered on small containers to leave room for the page cache) included: without the probe, memory the pools do not
/// track took a 4 GB container over its cgroup (acceptance SQL-34).
#[cfg(feature = "mimalloc")]
fn install_allocator_policy() {
    krishiv_memory::set_release_hook(krishiv_alloc::install());
    krishiv_memory::set_resident_probe(krishiv_memory::process_resident_bytes);
}

/// [`container::rewrite`], exiting 1 with its message when the container cannot be set up.
#[cfg(all(feature = "server", unix))]
#[expect(clippy::print_stderr, reason = "CLI binary: stderr is its interface")]
fn container_args(args: Vec<std::ffi::OsString>) -> Vec<std::ffi::OsString> {
    match container::rewrite(args, &|name| std::env::var(name).ok()) {
        Ok(args) => args,
        Err(e) => {
            eprintln!("krishiv-image: {e}");
            std::process::exit(1);
        }
    }
}

#[inline(never)]
fn run() {
    #[cfg(feature = "tokio-console")]
    krishiv::maybe_init_tokio_console();
    let args: Vec<std::ffi::OsString> = std::env::args_os().collect();
    // The container image starts `krishiv container-entrypoint ...`: it becomes another command line.
    #[cfg(all(feature = "server", unix))]
    let args = container_args(args);
    let cli = Cli::parse_from(args);
    #[cfg(feature = "telemetry-logs")]
    install_logs_unless_server(&cli.command);
    match cli.command {
        Command::CheckCompat(args) => std::process::exit(check_compat::run(&args)),
        Command::Sql(args) => std::process::exit(sql::run(&args)),
        Command::Pipeline(args) => std::process::exit(pipeline::run(&args)),
        #[cfg(feature = "platform")]
        Command::Login(args) => std::process::exit(krishiv_client::commands::run_login(&args)),
        #[cfg(feature = "platform")]
        Command::Whoami(args) => std::process::exit(krishiv_client::commands::run_whoami(&args)),
        #[cfg(feature = "platform")]
        Command::Logout(args) => std::process::exit(krishiv_client::commands::run_logout(&args)),
        Command::DebugBundle(args) => std::process::exit(bundle::run(&args)),
        #[cfg(feature = "mcp")]
        Command::Mcp { data, allow_root } => {
            std::process::exit(krishiv_mcp::run_stdio(data, allow_root))
        }
        // Returns only after the engine runtime is dropped (spill directory removed).
        #[cfg(feature = "server")]
        Command::Server(args) => std::process::exit(server::run(&args)),
        #[cfg(feature = "server")]
        Command::Doctor(args) => std::process::exit(doctor::run(&args)),
        #[cfg(feature = "server")]
        Command::Health(args) => std::process::exit(health::run(&args)),
        #[cfg(feature = "mcp-http")]
        Command::Auth(args) => std::process::exit(mcp_auth::run(&args)),
        #[cfg(feature = "ui")]
        Command::Ui(args) => std::process::exit(ui::run(&args)),
    }
}

#[cfg(all(test, feature = "mimalloc"))]
#[expect(
    unsafe_code,
    reason = "queries the mimalloc heap through its C API to prove it backs the global allocator"
)]
mod tests {
    /// The allocator name `--version` reports carries the remap threshold
    /// the binary is built with.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn the_version_names_the_remap_threshold() {
        let name = format!(
            "allocator=mimalloc+remap-{}MiB",
            krishiv_alloc::remap::THRESHOLD >> 20
        );
        assert!(
            super::LONG_VERSION.lines().any(|l| l == name),
            "{}",
            super::LONG_VERSION
        );
    }

    #[test]
    fn mimalloc_is_the_global_allocator() {
        let boxed = Box::new([0_u8; 64]);
        let ptr: *const u8 = boxed.as_ptr();
        // SAFETY: `mi_is_in_heap_region` only compares the address with mimalloc's
        // arenas; it never dereferences `ptr`, which is live and valid anyway.
        let in_mimalloc = unsafe { libmimalloc_sys::mi_is_in_heap_region(ptr.cast()) };
        assert!(in_mimalloc, "global allocations must come from mimalloc");
        // SAFETY: `mi_version` takes no arguments and only returns a constant.
        assert!(unsafe { libmimalloc_sys::mi_version() } > 0);
    }

    /// The probe and the hook are installed whatever the limit: this test
    /// process has no limit below `krishiv_alloc`'s generous threshold, the
    /// case that ran without the guard before (acceptance SQL-34).
    #[test]
    fn the_allocator_policy_installs_the_guard_at_a_generous_limit() {
        assert!(
            !krishiv_alloc::bounded(),
            "this test needs a process started without KRISHIV_MEMORY_LIMIT below 4 GiB: unset it"
        );
        super::install_allocator_policy();
        assert!(krishiv_memory::release_hook_installed());
        assert!(krishiv_memory::resident_probe_installed());
    }
}
