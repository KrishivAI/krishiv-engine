// SPDX-License-Identifier: Apache-2.0
//! mimalloc policy for the binaries whose global allocator is mimalloc
//! (`krishiv` CLI, `krishiv-bench-runner`). Libraries, the Python module and
//! embedding hosts never depend on this crate: the host owns its allocator
//! and its policy (P2-T012), and can install its own release hook with
//! `krishiv_memory::set_release_hook`.
//!
//! **Why.** mimalloc 3 keeps freed memory committed for `purge_delay`
//! (1,000 ms by default) and backs its arenas with transparent huge pages,
//! so a query engine's freed memory stays resident: under a 200 MiB limit
//! the resident set ran 2.5-3.3x above the live heap (TPC-H SF1) and
//! processes were OOM-killed under a cgroup cap at the memory bound.
//!
//! **Huge pages are off by default, at every limit.** Faulting them in
//! stalls on the kernel's direct compaction (TPC-H SF10, 12 GiB: q16 and q18
//! took 0.68-0.77x the time with them off, q10 0.82-0.91x, q14 the same;
//! user cycles equal, kernel cycles -68%). [`HUGE_PAGES_KEY`]`=true` or
//! `MIMALLOC_ALLOW_THP=1` turns them back on. With them off mimalloc
//! disables transparent huge pages for the whole process
//! (`PR_SET_THP_DISABLE`), which child processes (UDF workers) inherit;
//! turning them on also clears an inherited setting.
//!
//! **What off costs.** Where free huge pages are plentiful, first touch in
//! 4 KiB pages takes more kernel time: some short or allocation-heavy
//! queries ran 1.15-1.5x slower (ClickBench q24, q34, q35, q37, q40, TPC-H
//! SF10 q15) and peak resident memory rose up to 1.1x. Such a host should
//! set the key.
//!
//! **What, only under a tight memory limit.** [`LIMITED_OPTIONS`]: purge
//! after 10 ms (mimalloc 2's default), purge ranges from 64 KiB. They cost speed (TPC-H SF1, 12 threads, ABBA: the 10 ms purge
//! delay 1.11x, no huge pages 1.05x, the 64 KiB minimum none; 1.16x
//! together), and a tight limit needs both costly ones: at 200 MiB under a
//! 490 MiB cgroup, a 250 ms delay with huge pages off, or a 10 ms delay
//! with huge pages on, was OOM-killed. So they apply below
//! [`GENEROUS_MIN`] only. A generous limit keeps mimalloc's defaults (a
//! fixed delay, as DuckDB keeps one jemalloc decay at every limit) and
//! returns memory through [`release`] under pressure, as an unlimited
//! process does.
//!
//! The options must be in force before mimalloc reserves its first arena,
//! at the process's first allocation, before `main` (set from `main` they
//! did not prevent the OOM kills, measured). So they apply only when the
//! limit is known at process start: on Linux with glibc an ELF
//! `.init_array` constructor reads the limit from `KRISHIV_MEMORY_LIMIT`
//! (the documented, reliable way) or the arguments ([`limit_in_args`]:
//! `--memory-limit`, `krishiv.memory.limit=`), and sets each option the
//! user has not set through its `MIMALLOC_*` variable. With neither, the
//! limit is the default, a share of the container's memory: the
//! constructor reads the cgroup and physical memory without allocating
//! (`container.rs`) and applies the options when that default is not
//! generous, a container under about 5 GiB (QA2-12). A given limit above
//! the container's memory is not honoured by the pool (it gets the default
//! instead), so the constructor decides from the default then too. Where
//! the container's memory cannot be read, the default is the 2 GiB
//! fallback, which is not generous. A limit from a
//! configuration file or a runtime `SET` is still enforced by the memory
//! pools and uses [`release`], but without these options. On other targets
//! (musl, macOS) there is no constructor: set the `MIMALLOC_*` variables of
//! [`LIMITED_OPTIONS`] and `MIMALLOC_ALLOW_THP=0` in the environment
//! instead. [`release`] is the
//! pressure release hook (`mi_collect(true)`).
//!
//! **glibc, at every other limit.** The C libraries the engine links
//! allocate with glibc's malloc, not mimalloc; [`GLIBC_OPTIONS`] raises its
//! mmap and trim thresholds so their per-chunk blocks stay in the heap.

#[cfg(feature = "heap-stats")]
pub mod heap;
#[cfg(target_os = "linux")]
pub mod remap;

use std::ffi::{CStr, c_int, c_long};

/// `(environment variable, mimalloc option number, value)` set under a
/// memory limit. The numbers are mimalloc 3's `mi_option_e` positions
/// (`mi_option_purge_delay` = 15,
/// `mi_option_minimal_purge_size` = 44, in KiB); a test pins them to the
/// linked mimalloc.
pub const LIMITED_OPTIONS: [(&CStr, c_int, c_long); 2] = [
    (c"MIMALLOC_PURGE_DELAY", 15, 10),
    (c"MIMALLOC_MINIMAL_PURGE_SIZE", 44, 64),
];

/// mimalloc's huge-page switch (`mi_option_allow_thp`): the environment
/// variable and the option number.
pub const THP_OPTION: (&CStr, c_int) = (c"MIMALLOC_ALLOW_THP", 43);

/// The startup setting that turns transparent huge pages on for the
/// `krishiv` binaries; read from the program arguments
/// ([`huge_pages_in_args`]).
pub const HUGE_PAGES_KEY: &str = "krishiv.memory.hugePages";

/// What the program arguments say about [`HUGE_PAGES_KEY`] (`--conf
/// krishiv.memory.hugePages=true`): `true` only for `true` in any case.
/// With several, off wins. `None` without the key. Only an argument that is
/// the setting itself counts (with or without `--conf=`), not one that
/// mentions it, such as a `SET` statement.
pub fn huge_pages_in_args<'a>(args: impl IntoIterator<Item = &'a [u8]>) -> Option<bool> {
    let key = HUGE_PAGES_KEY.as_bytes();
    args.into_iter()
        .filter_map(|a| {
            let a = a.strip_prefix(b"--conf=").unwrap_or(a);
            let value = a.strip_prefix(key)?.strip_prefix(b"=")?;
            Some(value.trim_ascii().eq_ignore_ascii_case(b"true"))
        })
        .reduce(|a, b| a && b)
}

/// `(environment variable, mallopt parameter, value)` set for glibc's
/// malloc unless a limit below [`GENEROUS_MIN`] applies (the bounded path
/// keeps glibc's defaults, as it trims mimalloc too). The C libraries the
/// engine links allocate with glibc, not mimalloc: zstd's decompression
/// context (about 160 KiB, one per Parquet column chunk) lies above glibc's
/// default mmap threshold, so each chunk mapped and unmapped it, or trimmed
/// it off the heap top with `madvise`, and faulted it back in (TPC-H SF10,
/// 12 threads: FileScan CPU -26% on q12 and -33% on q14 with these values).
/// The parameter numbers are glibc's `M_MMAP_THRESHOLD` (-3) and
/// `M_TRIM_THRESHOLD` (-1); the values are 4 MiB and 64 MiB. Setting either
/// turns off glibc's dynamic thresholds. What stays resident is bounded by
/// each arena's peak of live C allocations, not by the trim threshold.
pub const GLIBC_OPTIONS: [(&CStr, c_int, c_int); 2] = [
    (c"MALLOC_MMAP_THRESHOLD_", -3, 4 << 20),
    (c"MALLOC_TRIM_THRESHOLD_", -1, 64 << 20),
];

/// The smallest memory limit that keeps mimalloc's defaults (4 GiB).
///
/// Below it the process holds the resident-set bound of the memory gate
/// (`1.25 x limit` plus a floor, `krishiv_bench_runner::rss_bound`), which
/// mimalloc's defaults break whenever the pool fills (TPC-H SF1, 12
/// threads: peak RSS 1,950 MiB at a full 1 GiB pool, against 1,119 MiB with
/// [`LIMITED_OPTIONS`] and a bound of 1,520 MiB). The memory gate runs at
/// 2 GiB; 4 GiB keeps it, and every limit near it, on the bounded path.
/// The threshold is absolute, not relative to the machine: a container
/// sized at twice its limit (24 GiB in 48 GiB) is the usual generous case.
pub const GENEROUS_MIN: u64 = 4 << 30;

/// Whether `limit` (bytes) is generous enough to keep mimalloc's
/// defaults: at least [`GENEROUS_MIN`]. Above it a process that fills its
/// pool can hold more than the `1.25 x limit` bound, up to about twice the
/// limit (TPC-H SF1, 12 threads, defaults: peak RSS 911 MiB at 200 MiB,
/// 1,600 MiB at 512 MiB, 1,950 MiB at 1 GiB), until the pressure hook
/// returns it.
pub fn is_generous(limit: u64) -> bool {
    limit >= GENEROUS_MIN
}

/// A size as `krishiv.memory.limit` takes it (`2g`, `512MB`, `1048576`:
/// digits, then an optional unit `b`, `k`, `kb`, `m`, `mb`, `g`, `gb`, `t`,
/// `tb`, `p` or `pb` in any case), in bytes; `None` if it is not one.
/// Allocates nothing, so the constructor can use it.
pub fn parse_size(value: &[u8]) -> Option<u64> {
    // Trim like `ValueType::Size` (`str::trim`, Unicode whitespace) when
    // the value is UTF-8, else ASCII whitespace.
    let value = match std::str::from_utf8(value) {
        Ok(s) => s.trim().as_bytes(),
        Err(_) => value.trim_ascii(),
    };
    let split = value
        .iter()
        .position(|b| !b.is_ascii_digit())
        .unwrap_or(value.len());
    let (digits, unit) = value.split_at(split);
    if digits.is_empty() {
        return None;
    }
    let shift = unit_shift(unit)?;
    let mut n: u64 = 0;
    for &d in digits {
        n = n.checked_mul(10)?.checked_add(u64::from(d - b'0'))?;
    }
    n.checked_mul(1 << shift)
}

/// The power of two a size unit ([`parse_size`]) multiplies by.
fn unit_shift(unit: &[u8]) -> Option<u32> {
    let Some((letter, rest)) = unit.split_first() else {
        return Some(0);
    };
    let shift = match letter.to_ascii_lowercase() {
        b'b' => return rest.is_empty().then_some(0),
        b'k' => 10,
        b'm' => 20,
        b'g' => 30,
        b't' => 40,
        b'p' => 50,
        _ => return None,
    };
    matches!(rest, [] | [b'b' | b'B']).then_some(shift)
}

/// The memory limit program arguments configure, in bytes: a
/// `--memory-limit <size>` or `--memory-limit=<size>` flag (the bench
/// runner) or a `krishiv.memory.limit=<size>` setting (`--conf`). With
/// several, the smallest; a value that is not a size ([`parse_size`]) or a
/// flag without one counts as 0, so it never makes a limit generous.
/// `None` without a limit.
pub fn limit_in_args<'a>(args: impl IntoIterator<Item = &'a [u8]>) -> Option<u64> {
    const KEY: &[u8] = b"krishiv.memory.limit=";
    const FLAG: &[u8] = b"--memory-limit";
    let size = |v: Option<&[u8]>| v.and_then(parse_size).unwrap_or(0);
    let mut smallest: Option<u64> = None;
    let mut args = args.into_iter();
    while let Some(a) = args.next() {
        let found = if a == FLAG {
            Some(size(args.next()))
        } else if let Some(v) = a.strip_prefix(FLAG).and_then(|r| r.strip_prefix(b"=")) {
            Some(size(Some(v)))
        } else {
            a.windows(KEY.len())
                .position(|w| w == KEY)
                .map(|i| size(Some(&a[i + KEY.len()..])))
        };
        if let Some(l) = found {
            smallest = Some(smallest.map_or(l, |s| s.min(l)));
        }
    }
    smallest
}

/// The environment variable that configures a memory limit for the
/// allocator settings (module docs).
pub const LIMIT_VAR: &CStr = c"KRISHIV_MEMORY_LIMIT";

/// The CPU check that must come before [`init`]: both are compiled for the build's
/// CPU level, and a v3 constructor faults on an older CPU before `main` could report it.
#[cfg(all(target_os = "linux", target_env = "gnu", target_arch = "x86_64"))]
mod cpu_check {
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Whether [`check`] has run, so a test can tell the section survived linking.
    pub(super) static RAN: AtomicBool = AtomicBool::new(false);

    extern "C" fn check() {
        krishiv_common::cpu::check_cpuid_or_exit();
        RAN.store(true, Ordering::Relaxed);
    }

    /// Runs [`check`] before any `.init_array` constructor (a reference from
    /// [`super::install`] keeps it linked). Only an executable may have this section,
    /// and only binaries link this crate.
    #[used]
    #[unsafe(link_section = ".preinit_array")]
    pub(super) static CHECK: extern "C" fn() = check;
}

#[cfg(any(test, all(target_os = "linux", target_env = "gnu")))]
mod container;

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod init {
    use std::ffi::{CStr, c_char, c_int};

    use super::{
        LIMIT_VAR, LIMITED_OPTIONS, THP_OPTION, huge_pages_in_args, is_generous, limit_in_args,
        parse_size,
    };

    unsafe extern "C" {
        fn getenv(name: *const c_char) -> *const c_char;
        fn mallopt(param: c_int, value: c_int) -> c_int;
        fn prctl(option: c_int, ...) -> c_int;
    }

    /// Clears the process's `PR_SET_THP_DISABLE`, which a parent (such as a
    /// `krishiv` process with huge pages off) passes on across `exec`;
    /// mimalloc only ever sets it. A kernel that refuses leaves it as it is.
    pub(super) fn allow_huge_pages() {
        const PR_SET_THP_DISABLE: c_int = 41;
        let off: std::ffi::c_ulong = 0;
        // SAFETY: this `prctl` option takes four integer arguments, reads no
        // memory and only changes a flag of this process.
        unsafe { prctl(PR_SET_THP_DISABLE, off, off, off, off) };
    }

    /// Reads `path` into `buf` with plain system calls through `rustix`
    /// (no allocation: a `&CStr` path is passed as it is, and the file is
    /// closed when its descriptor drops): the bytes read, `None` if it
    /// cannot be opened or read.
    fn read_file(path: &CStr, buf: &mut [u8]) -> Option<usize> {
        use rustix::fs::{Mode, OFlags, open};
        let fd = open(path, OFlags::RDONLY | OFlags::CLOEXEC, Mode::empty()).ok()?;
        let mut n = 0;
        while n < buf.len() {
            match rustix::io::read(&fd, &mut buf[n..]) {
                Ok(0) => break,
                Ok(k) => n += k,
                Err(rustix::io::Errno::INTR) => {}
                Err(_) => return None,
            }
        }
        Some(n)
    }

    /// Applies [`super::GLIBC_OPTIONS`] unless the environment already sets
    /// glibc's malloc: its `MALLOC_*_` variable, or any `glibc.malloc.`
    /// tunable in `GLIBC_TUNABLES`.
    ///
    /// The decision is taken once, at process start, from the limit the
    /// process starts with. A tighter limit set later (a session setting)
    /// does not undo it: freed C memory up to the trim threshold (64 MiB) can
    /// then stay with each glibc arena, outside the memory pools' accounting.
    fn keep_freed_c_memory() {
        let tuned = with_var(c"GLIBC_TUNABLES", |v| {
            v.is_some_and(|v| v.windows(13).any(|w| w == b"glibc.malloc."))
        });
        if tuned {
            return;
        }
        for &(var, param, value) in &super::GLIBC_OPTIONS {
            if !is_set(var) {
                // SAFETY: `mallopt` takes glibc's arena lock and only stores
                // the value in its malloc parameters (it initialises malloc
                // first if needed, and may run `malloc_consolidate` on the
                // main arena, which only merges free chunks); it may run on
                // any thread. Its result is
                // ignored: both values are within glibc's bounds (the mmap
                // threshold's cap is 32 MiB on 64-bit targets).
                unsafe { mallopt(param, value) };
            }
        }
    }

    /// Calls `f` with the value of `var` if it is set to anything
    /// non-empty, else with `None`.
    fn with_var<R>(var: &CStr, f: impl FnOnce(Option<&[u8]>) -> R) -> R {
        // SAFETY: `var` is NUL-terminated, and a non-null `getenv` result is
        // a NUL-terminated string; constructors run before any other thread,
        // so nothing modifies the environment concurrently.
        let value = unsafe {
            let value = getenv(var.as_ptr());
            (!value.is_null()).then(|| CStr::from_ptr(value))
        };
        f(value.map(CStr::to_bytes).filter(|v| !v.is_empty()))
    }

    /// Whether `var` is set (to anything non-empty).
    fn is_set(var: &CStr) -> bool {
        with_var(var, |v| v.is_some())
    }

    /// The constructor; allocates nothing (the options must be set before
    /// the first allocation).
    extern "C" fn init(argc: c_int, argv: *const *const c_char, _envp: *const *const c_char) {
        let count = if argv.is_null() {
            0
        } else {
            usize::try_from(argc).unwrap_or(0)
        };
        let args = || {
            // SAFETY: glibc (and only glibc, hence the `cfg`) calls
            // `.init_array` functions with the program's `argc`, `argv` and
            // `envp`: `argv` holds `argc` pointers to NUL-terminated strings
            // that live for the whole process.
            (0..count).filter_map(|i| unsafe {
                let p = *argv.add(i);
                (!p.is_null()).then(|| CStr::from_ptr(p).to_bytes())
            })
        };
        // A variable that is not a size counts as 0, as in `limit_in_args`.
        let from_var = with_var(LIMIT_VAR, |v| v.map(|v| parse_size(v).unwrap_or(0)));
        let given = match (from_var, limit_in_args(args())) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        // The decision follows the limit the pool will have
        // (`krishiv_memory::explicit_limit`). With no limit given, or one
        // above the container's that the pool does not honour, that is the
        // default `krishiv.memory.limit`, a share of the container's memory,
        // read here without allocating (QA2-12: in a 2 GiB cgroup mimalloc's
        // defaults held the process 250-300 MiB above what these options do,
        // and filled the cgroup). Where the container's memory cannot be
        // read, a given limit is honoured and the default is the 2 GiB
        // fallback, which is not generous.
        let effective = || super::container::effective_limit(&mut read_file);
        let generous = match given {
            Some(limit) if !is_generous(limit) => false,
            Some(limit) => {
                effective().is_none_or(|e| limit <= e || super::container::default_is_generous(e))
            }
            None => effective().is_some_and(super::container::default_is_generous),
        };
        // Huge pages, for mimalloc's memory and the mapped blocks of
        // `remap` alike: the user's `MIMALLOC_ALLOW_THP` when set, else the
        // `krishiv.memory.hugePages` argument, else off.
        let (var, option) = THP_OPTION;
        let user = with_var(var, |v| v.and_then(super::thp_choice));
        let huge = user.or_else(|| huge_pages_in_args(args()));
        let huge = huge.unwrap_or(false);
        super::HUGE_MAPPINGS.store(huge, std::sync::atomic::Ordering::Relaxed);
        if huge {
            allow_huge_pages();
        }
        if user.is_none() {
            // SAFETY: only stores the value in mimalloc's option table;
            // no other thread exists yet.
            unsafe { libmimalloc_sys::mi_option_set(option, huge.into()) };
        }
        if generous {
            return keep_freed_c_memory();
        }
        super::BOUNDED.store(true, std::sync::atomic::Ordering::Relaxed);
        for &(var, option, value) in &LIMITED_OPTIONS {
            if !is_set(var) {
                // SAFETY: only stores the value in mimalloc's option table;
                // no other thread exists yet.
                unsafe { libmimalloc_sys::mi_option_set(option, value) };
            }
        }
    }

    /// Runs [`init`] before the Rust runtime's first allocation (a reference
    /// from [`super::install`] keeps it linked).
    #[used]
    #[unsafe(link_section = ".init_array")]
    pub(super) static INIT: extern "C" fn(c_int, *const *const c_char, *const *const c_char) = init;

    #[cfg(test)]
    mod tests {
        /// `read_file` reads a whole file, stops at a full buffer, and
        /// answers `None` for a file it cannot open.
        #[test]
        fn read_file_reads_a_file_into_the_buffer() {
            let dir = std::env::temp_dir().join(format!("krishiv-alloc-{}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join("memory.max");
            std::fs::write(&path, b"1073741824\n").unwrap();
            let c = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
            let mut buf = [0_u8; 64];
            assert_eq!(super::read_file(&c, &mut buf), Some(11));
            assert_eq!(&buf[..11], b"1073741824\n");
            let mut short = [0_u8; 4];
            assert_eq!(super::read_file(&c, &mut short), Some(4));
            assert_eq!(&short, b"1073");
            let missing = std::ffi::CString::new(dir.join("none").to_str().unwrap()).unwrap();
            assert_eq!(super::read_file(&missing, &mut buf), None);
            std::fs::remove_dir_all(&dir).unwrap();
        }

        /// Without arguments (a null `argv`) and without the variables, the
        /// constructor only turns huge pages off and does not read `argv`.
        #[test]
        fn a_null_argv_only_turns_huge_pages_off() {
            // (The test process has no `KRISHIV_MEMORY_LIMIT`, as the other
            // tests that read mimalloc's defaults assume.) In a container
            // under about 5 GiB the constructor would set the options from
            // the container's limit, and change them for the other tests.
            if super::super::tests::container_is_tight() {
                return;
            }
            super::init(0, std::ptr::null(), std::ptr::null());
            // SAFETY: plain getters.
            let got = unsafe {
                (
                    libmimalloc_sys::mi_option_get(15),
                    libmimalloc_sys::mi_option_get(43),
                    libmimalloc_sys::mi_option_get(44),
                )
            };
            assert_eq!(got, (1000, 0, 0));
            assert!(
                !super::super::bounded(),
                "no limit: the memory-bound policy is off"
            );
        }
    }
}

/// Set by the constructor when it applied [`LIMITED_OPTIONS`].
static BOUNDED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether the process started under a limit below [`GENEROUS_MIN`], so
/// mimalloc runs with [`LIMITED_OPTIONS`] and returns freed memory within
/// milliseconds, and the resident set tracks the memory pools closely. The
/// bench runner installs the resident-set guard's probe
/// (`krishiv_memory::set_resident_probe`) only then; the `krishiv` CLI
/// installs it at every limit, since with mimalloc's defaults (a generous
/// limit) freed memory stays resident for a second and the guard then cuts
/// for memory about to be returned, which costs spills, not a kill.
pub fn bounded() -> bool {
    BOUNDED.load(std::sync::atomic::Ordering::Relaxed)
}

/// Set by the constructor: whether `remap`'s mapped blocks are offered huge
/// pages. Off, also where no constructor runs, unless `MIMALLOC_ALLOW_THP`
/// or [`HUGE_PAGES_KEY`] turns them on.
static HUGE_MAPPINGS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether blocks the global allocator maps itself (`remap`) are offered huge
/// pages: `MIMALLOC_ALLOW_THP` when the user set it, else
/// [`HUGE_PAGES_KEY`], else not.
pub fn huge_mappings() -> bool {
    HUGE_MAPPINGS.load(std::sync::atomic::Ordering::Relaxed)
}

/// A `MIMALLOC_ALLOW_THP` value as mimalloc reads a boolean option: `1`,
/// `true`, `on`, `yes` (any case) or a non-zero number is on; `0`, `false`,
/// `off`, `no` or zero is off; anything else is ignored (`None`), as mimalloc
/// ignores it.
pub fn thp_choice(value: &[u8]) -> Option<bool> {
    let is = |w: &[u8]| value.eq_ignore_ascii_case(w);
    if is(b"true") || is(b"on") || is(b"yes") {
        return Some(true);
    }
    if is(b"false") || is(b"off") || is(b"no") {
        return Some(false);
    }
    let text = std::str::from_utf8(value).ok()?;
    text.trim_start().parse::<i64>().ok().map(|n| n != 0)
}

/// Returns the calling thread's freed memory to the OS: the pressure
/// release hook.
pub fn release() {
    // SAFETY: `mi_collect` has no preconditions; it only touches mimalloc's
    // state for the calling thread and the arenas.
    unsafe { libmimalloc_sys::mi_collect(true) };
}

/// The binary's half of the policy, called first thing in `main`: keeps
/// the constructors linked and returns [`release`], the hook to install with
/// `krishiv_memory::set_release_hook`.
pub fn install() -> fn() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    std::hint::black_box(&init::INIT);
    #[cfg(all(target_os = "linux", target_env = "gnu", target_arch = "x86_64"))]
    std::hint::black_box(&cpu_check::CHECK);
    release
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The entry stays linked and the loader runs it: QEMU in `binaries.yml` shows
    /// what it does on an old CPU, but runs only on changes to these files.
    #[cfg(all(target_os = "linux", target_env = "gnu", target_arch = "x86_64"))]
    #[test]
    fn the_cpu_check_ran_before_main() {
        let _ = install();
        assert!(cpu_check::RAN.load(std::sync::atomic::Ordering::Relaxed));
    }

    #[test]
    fn a_limit_comes_from_the_flag_or_the_conf_key() {
        let limit = |a: &[&str]| limit_in_args(a.iter().map(|s| s.as_bytes()));
        assert_eq!(
            limit(&["runner", "--data", "d", "--memory-limit", "2g"]),
            Some(2 << 30)
        );
        assert_eq!(limit(&["runner", "--memory-limit=512m"]), Some(512 << 20));
        assert_eq!(
            limit(&["krishiv", "sql", "--conf", "krishiv.memory.limit=24g"]),
            Some(24 << 30)
        );
        assert_eq!(
            limit(&["krishiv", "sql", "--conf=krishiv.memory.limit=1t"]),
            Some(1 << 40)
        );
        assert_eq!(limit(&["runner", "--data", "d", "--threads", "4"]), None);
        assert_eq!(
            limit(&["krishiv", "sql", "--conf", "krishiv.io.prefetchBytes=1m"]),
            None
        );
        assert_eq!(limit(&["krishiv", "sql", "--memory-limits"]), None);
        // Several: the smallest. Not a size, or no value: 0.
        assert_eq!(
            limit(&["--memory-limit", "24g", "--conf", "krishiv.memory.limit=2g"]),
            Some(2 << 30)
        );
        assert_eq!(limit(&["--memory-limit", "lots"]), Some(0));
        assert_eq!(limit(&["--memory-limit"]), Some(0));
        assert_eq!(limit(&["--memory-limit="]), Some(0));
        assert_eq!(limit(&["--memory-limit", "24g", "--memory-limit"]), Some(0));
    }

    #[test]
    fn sizes_parse_as_the_memory_limit_setting_does() {
        let size = |v: &str| parse_size(v.as_bytes());
        assert_eq!(size("1048576"), Some(1 << 20));
        assert_eq!(size("100b"), Some(100));
        assert_eq!(size("64k"), Some(64 << 10));
        assert_eq!(size("64KB"), Some(64 << 10));
        assert_eq!(size("200m"), Some(200 << 20));
        assert_eq!(size("512Mb"), Some(512 << 20));
        assert_eq!(size(" 2g "), Some(2 << 30));
        assert_eq!(size("\u{2003}4g\u{2003}"), Some(4 << 30));
        assert_eq!(size("24GB"), Some(24 << 30));
        assert_eq!(size("3t"), Some(3 << 40));
        assert_eq!(size("1tb"), Some(1 << 40));
        assert_eq!(size("1p"), Some(1 << 50));
        assert_eq!(size("2PB"), Some(2 << 50));
        assert_eq!(size("0"), Some(0));
        for bad in [
            "", "g", "lots", "2x", "2gbb", "2bb", "2 g", "-1g", "1.5g", "16384p",
        ] {
            assert_eq!(size(bad), None, "{bad:?}");
        }
        assert_eq!(size("18446744073709551616"), None);
    }

    #[test]
    fn a_limit_is_generous_from_4_gib() {
        assert!(!is_generous(2 << 30));
        assert!(!is_generous(GENEROUS_MIN - 1));
        assert!(is_generous(GENEROUS_MIN));
        assert!(is_generous(24 << 30));
        assert!(is_generous(u64::MAX));
    }

    /// The option numbers belong to the linked mimalloc (version 3); this
    /// test process has no limit, so mimalloc's defaults are in force, or,
    /// in a container under about 5 GiB, the options the constructor read
    /// the container's limit for (`MemoryMax=1G` runs this case).
    #[test]
    fn the_option_numbers_are_the_linked_mimalloc_s() {
        let want = if container_is_tight() {
            (10, 0, 64)
        } else {
            (1000, 0, 0)
        };
        assert_eq!(read(), want);
        // SAFETY: plain getter.
        let version = unsafe { libmimalloc_sys::mi_version() };
        // `major * 10000 + minor * 100 + patch` (3.3.2 is 30302).
        assert!((30_000..40_000).contains(&version), "mimalloc {version}");
        assert_eq!(install() as usize, release as fn() as usize);
        release();
    }

    /// Whether this test process's container is small enough (under about
    /// 5 GiB) that, with no limit given, the constructor applies the options.
    pub(super) fn container_is_tight() -> bool {
        !container_memory().is_some_and(container::default_is_generous)
    }

    /// This test process's container memory, as the constructor reads it.
    fn container_memory() -> Option<u64> {
        let mut read = |p: &CStr, buf: &mut [u8]| {
            let text = std::fs::read(p.to_str().ok()?).ok()?;
            let n = text.len().min(buf.len());
            buf[..n].copy_from_slice(&text[..n]);
            Some(n)
        };
        container::effective_limit(&mut read)
    }

    /// Whether a given generous `limit` keeps mimalloc's defaults in this
    /// test process's container: it does when the pool honours it (it fits
    /// the container, or the container cannot be read), else the default
    /// share decides.
    fn given_keeps_defaults(limit: u64) -> bool {
        container_memory().is_none_or(|e| limit <= e || container::default_is_generous(e))
    }

    /// `(purge_delay, allow_thp, minimal_purge_size)` in force.
    fn read() -> (c_long, c_long, c_long) {
        // SAFETY: plain getters.
        unsafe {
            (
                libmimalloc_sys::mi_option_get(15),
                libmimalloc_sys::mi_option_get(43),
                libmimalloc_sys::mi_option_get(44),
            )
        }
    }

    /// In a child of this test binary: the options the constructor set.
    #[test]
    fn child_reports_options() {
        if std::env::var_os("KRISHIV_ALLOC_CHILD").is_some() {
            // Whether huge pages are off for the process: mimalloc calls
            // `PR_SET_THP_DISABLE` at its own initialisation, so this shows
            // the constructor ran before it (not only that the option is set).
            println!("OPTIONS {:?} THP {}", read(), thp_enabled());
            println!("MAPPED {}", a_mib_is_mapped());
            println!("HUGEMAP {}", huge_mappings());
        }
    }

    /// glibc's `struct mallinfo2` (glibc 2.33 and later; tests only).
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[repr(C)]
    struct MallInfo2 {
        arena: usize,
        ordblks: usize,
        smblks: usize,
        hblks: usize,
        hblkhd: usize,
        usmblks: usize,
        fsmblks: usize,
        uordblks: usize,
        fordblks: usize,
        keepcost: usize,
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    unsafe extern "C" {
        fn mallinfo2() -> MallInfo2;
        fn malloc(size: usize) -> *mut std::ffi::c_void;
        fn free(ptr: *mut std::ffi::c_void);
    }

    /// Whether glibc maps a fresh 1 MiB C block on its own (glibc's default
    /// mmap threshold is 128 KiB) rather than taking it from its heap.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn a_mib_is_mapped() -> bool {
        // SAFETY: plain libc calls; the block is freed once.
        unsafe {
            let before = mallinfo2().hblkhd;
            let p = malloc(1 << 20);
            assert!(!p.is_null());
            let during = mallinfo2().hblkhd;
            free(p);
            during != before
        }
    }

    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    fn a_mib_is_mapped() -> bool {
        false
    }

    /// `THP_enabled` of this process (`?` if the kernel does not report it).
    fn thp_enabled() -> String {
        let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        status
            .lines()
            .find_map(|l| l.strip_prefix("THP_enabled:"))
            .map_or("?", str::trim)
            .to_owned()
    }

    /// Runs `child_reports_options` in a child process with `arg` and `env`.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn child(arg: Option<&str>, env: &[(&str, &str)]) -> String {
        report(arg, env, "OPTIONS ")
    }

    /// The `prefix` line of `child_reports_options` in a child process.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn report(arg: Option<&str>, env: &[(&str, &str)], prefix: &str) -> String {
        report_in(None, arg, env, prefix)
    }

    /// [`report`], in a transient systemd scope with `memory_max` when given.
    fn report_in(
        memory_max: Option<&str>,
        arg: Option<&str>,
        env: &[(&str, &str)],
        prefix: &str,
    ) -> String {
        report_from(false, memory_max, arg, env, prefix)
    }

    /// [`report_in`]. This test process has huge pages off (its constructor
    /// ran), which a child inherits: unless `inherit` is set, the child
    /// starts with them allowed, so its report shows its own constructor's
    /// choice.
    fn report_from(
        inherit: bool,
        memory_max: Option<&str>,
        arg: Option<&str>,
        env: &[(&str, &str)],
        prefix: &str,
    ) -> String {
        let exe = std::env::current_exe().unwrap();
        let mut c = match memory_max {
            Some(max) => {
                let mut c = std::process::Command::new("systemd-run");
                c.args(["--user", "--scope", "-q", "-p"])
                    .arg(format!("MemoryMax={max}"))
                    .arg(&exe);
                c
            }
            None => std::process::Command::new(&exe),
        };
        c.args(["tests::child_reports_options", "--exact", "--nocapture"])
            .env("KRISHIV_ALLOC_CHILD", "1")
            .env_remove("KRISHIV_MEMORY_LIMIT")
            .env_remove(THP_OPTION.0.to_str().unwrap());
        for (k, ..) in LIMITED_OPTIONS {
            c.env_remove(k.to_str().unwrap());
        }
        for (k, ..) in GLIBC_OPTIONS {
            c.env_remove(k.to_str().unwrap());
        }
        c.env_remove("GLIBC_TUNABLES");
        // A second filter: libtest runs tests matching either; the
        // constructor sees it in `argv`.
        c.args(arg);
        c.envs(env.iter().copied());
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        if !inherit {
            use std::os::unix::process::CommandExt;
            // SAFETY: between `fork` and `exec` the closure only makes one
            // system call, which is async-signal-safe and does not allocate.
            unsafe {
                c.pre_exec(|| {
                    super::init::allow_huge_pages();
                    Ok(())
                });
            }
        }
        let out = c.output().unwrap();
        assert!(out.status.success(), "{out:?}");
        let text = String::from_utf8(out.stdout).unwrap();
        text.lines()
            .find_map(|l| l.strip_prefix(prefix))
            .unwrap()
            .to_owned()
    }

    /// The constructor applies the options exactly when the process starts
    /// with a limit (argument or environment), and the user's variables win.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn a_limit_at_start_applies_the_options() {
        // Huge pages are off for the process with or without a limit.
        let none = if container_is_tight() {
            "(10, 0, 64) THP 0"
        } else {
            "(1000, 0, 0) THP 0"
        };
        assert_eq!(child(None, &[]), none);
        assert_eq!(
            child(Some("krishiv.memory.limit=1g"), &[]),
            "(10, 0, 64) THP 0"
        );
        assert_eq!(
            child(None, &[("KRISHIV_MEMORY_LIMIT", "1g")]),
            "(10, 0, 64) THP 0"
        );
        assert_eq!(
            child(
                None,
                &[
                    ("KRISHIV_MEMORY_LIMIT", "1g"),
                    ("MIMALLOC_PURGE_DELAY", "50")
                ]
            ),
            "(50, 0, 64) THP 0"
        );
        assert_eq!(child(None, &[("KRISHIV_MEMORY_LIMIT", "")]), none);
        // The smaller of the variable and the arguments decides.
        assert_eq!(
            child(
                Some("krishiv.memory.limit=1g"),
                &[("KRISHIV_MEMORY_LIMIT", "1p")]
            ),
            "(10, 0, 64) THP 0"
        );
    }

    /// Huge pages are off unless `MIMALLOC_ALLOW_THP` or the
    /// `krishiv.memory.hugePages` argument turns them on, under a tight limit
    /// and a generous one alike; the variable wins over the argument.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn huge_pages_are_off_unless_turned_on() {
        let hugemap = |arg: Option<&str>, env: &[(&str, &str)]| report(arg, env, "HUGEMAP ");
        let tight = Some("krishiv.memory.limit=1g");
        // Scenario A: huge pages off, no limit or a generous one.
        assert_eq!(hugemap(None, &[("MIMALLOC_ALLOW_THP", "0")]), "false");
        assert_eq!(
            hugemap(
                Some("krishiv.memory.limit=24g"),
                &[("MIMALLOC_ALLOW_THP", "off")]
            ),
            "false"
        );
        // Scenario B: huge pages on under a tight limit.
        assert_eq!(hugemap(tight, &[("MIMALLOC_ALLOW_THP", "1")]), "true");
        assert_eq!(hugemap(tight, &[("MIMALLOC_ALLOW_THP", "Yes")]), "true");
        // Not set, or a value mimalloc ignores: off.
        assert_eq!(hugemap(tight, &[]), "false");
        assert_eq!(hugemap(tight, &[("MIMALLOC_ALLOW_THP", "maybe")]), "false");
        assert_eq!(hugemap(None, &[]), "false");
        assert_eq!(hugemap(Some("krishiv.memory.limit=24g"), &[]), "false");
        // The startup setting: the option and the mapped blocks follow it.
        let key = Some("krishiv.memory.hugePages=true");
        assert_eq!(hugemap(key, &[]), "true");
        let on = if std::path::Path::new("/sys/kernel/mm/transparent_hugepage").exists() {
            "THP 1"
        } else {
            "THP 0"
        };
        let with_key = child(key, &[]);
        assert!(with_key.contains(", 1, "), "{with_key}");
        assert!(with_key.ends_with(on), "{with_key}");
        assert!(child(None, &[("MIMALLOC_ALLOW_THP", "1")]).ends_with(on));
        assert!(child(None, &[]).ends_with("THP 0"));
        // A parent that turned them off does not stop the key.
        let inherited = report_from(true, None, key, &[], "OPTIONS ");
        assert!(inherited.ends_with(on), "{inherited}");
        let inherited = report_from(true, None, None, &[], "OPTIONS ");
        assert!(inherited.ends_with("THP 0"), "{inherited}");
        assert_eq!(hugemap(key, &[("MIMALLOC_ALLOW_THP", "0")]), "false");
        assert_eq!(hugemap(key, &[("MIMALLOC_ALLOW_THP", "maybe")]), "true");
    }

    #[test]
    fn the_huge_pages_key_is_read_from_the_arguments() {
        let huge = |a: &[&str]| huge_pages_in_args(a.iter().map(|s| s.as_bytes()));
        assert_eq!(huge(&["krishiv", "sql"]), None);
        assert_eq!(
            huge(&["--conf", "krishiv.memory.hugePages=true"]),
            Some(true)
        );
        assert_eq!(huge(&["--conf=krishiv.memory.hugePages=TRUE"]), Some(true));
        assert_eq!(huge(&["krishiv.memory.hugePages=false"]), Some(false));
        assert_eq!(huge(&["krishiv.memory.hugePages=1"]), Some(false));
        assert_eq!(huge(&["krishiv.memory.hugePagesX=true"]), None);
        assert_eq!(huge(&["SET krishiv.memory.hugePages=true"]), None);
        assert_eq!(
            huge(&[
                "krishiv.memory.hugePages=false",
                "krishiv.memory.hugePages=true"
            ]),
            Some(false)
        );
    }

    #[test]
    fn thp_values_parse_as_mimalloc_reads_them() {
        for on in ["1", "TRUE", "true", "On", "yes", "2", " 7", "+1"] {
            assert_eq!(thp_choice(on.as_bytes()), Some(true), "{on}");
        }
        for off in ["0", "FALSE", "off", "No", "00", "-0"] {
            assert_eq!(thp_choice(off.as_bytes()), Some(false), "{off}");
        }
        assert_eq!(thp_choice(b"\xff"), None);
        for bad in ["maybe", "1 ", "1x"] {
            assert_eq!(thp_choice(bad.as_bytes()), None, "{bad}");
        }
    }

    /// A generous limit leaves mimalloc's purge defaults, whatever the
    /// machine's memory.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn a_generous_limit_leaves_the_defaults() {
        let unlimited = "(1000, 0, 0) THP 0".to_owned();
        let limited = "(10, 0, 64) THP 0".to_owned();
        // A generous limit above this container's memory gets the default
        // share instead, which decides (it is not generous under 5 GiB).
        let expect = |limit: u64| {
            if given_keeps_defaults(limit) {
                unlimited.clone()
            } else {
                limited.clone()
            }
        };
        assert_eq!(child(Some("krishiv.memory.limit=4g"), &[]), expect(4 << 30));
        assert_eq!(
            child(None, &[("KRISHIV_MEMORY_LIMIT", "4096m")]),
            expect(4 << 30)
        );
        assert_eq!(
            child(None, &[("KRISHIV_MEMORY_LIMIT", "1p")]),
            expect(1 << 50)
        );
        assert_eq!(
            child(Some("krishiv.memory.limit=24g"), &[]),
            expect(24 << 30)
        );
        // Just below the threshold: the options apply.
        assert_eq!(child(None, &[("KRISHIV_MEMORY_LIMIT", "4095m")]), limited);
        // A limit that is not a size counts as 0.
        assert_eq!(child(None, &[("KRISHIV_MEMORY_LIMIT", "lots")]), limited);
    }

    /// With no limit or a generous one, glibc keeps a freed 1 MiB C block in
    /// its heap; under a tight limit, or when the environment sets glibc's
    /// malloc itself, its defaults stay (the block is mapped).
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn glibc_keeps_c_blocks_unless_bounded_or_configured() {
        let mapped = |arg, env| report(arg, env, "MAPPED ");
        let none = if container_is_tight() {
            "true"
        } else {
            "false"
        };
        assert_eq!(mapped(None, &[]), none);
        let big = if given_keeps_defaults(24 << 30) {
            "false"
        } else {
            "true"
        };
        assert_eq!(mapped(Some("krishiv.memory.limit=24g"), &[]), big);
        assert_eq!(mapped(Some("krishiv.memory.limit=1g"), &[]), "true");
        assert_eq!(
            mapped(None, &[("MALLOC_MMAP_THRESHOLD_", "131072")]),
            "true"
        );
        assert_eq!(
            mapped(
                None,
                &[("GLIBC_TUNABLES", "glibc.malloc.trim_threshold=131072")]
            ),
            "true"
        );
        // A tunable of another glibc part leaves the policy on.
        assert_eq!(
            mapped(
                None,
                &[("GLIBC_TUNABLES", "glibc.rtld.optional_static_tls=512")]
            ),
            none
        );
    }

    /// With no limit given, a container under about 5 GiB applies the
    /// options (its default limit is not generous) and a larger one does
    /// not (QA2-12); a given limit above the container's counts as the
    /// default, one that fits decides. Needs a user systemd instance that limits a scope's
    /// memory (the memory controller delegated); skipped without one.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn a_small_container_applies_the_options_without_a_limit() {
        let max = std::process::Command::new("systemd-run")
            .args(["--user", "--scope", "-q", "-p", "MemoryMax=2G", "sh", "-c"])
            .arg("cat /sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup | tail -n1)/memory.max")
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned());
        if max.as_deref() != Some("2147483648") {
            eprintln!("no user systemd scope with a memory limit ({max:?}): skipped");
            return;
        }
        let limited = "(10, 0, 64) THP 0";
        assert_eq!(report_in(Some("2G"), None, &[], "OPTIONS "), limited);
        // A given limit above the container's is not honoured: the pool
        // gets the default share, so the options apply (review of 7150ebb7e).
        let over = report_in(Some("2G"), Some("krishiv.memory.limit=8g"), &[], "OPTIONS ");
        assert_eq!(over, limited);
        if !container_is_tight() {
            let big = report_in(Some("64G"), None, &[], "OPTIONS ");
            assert!(big.starts_with("(1000, 0, 0)"), "{big}");
            // A generous given limit that fits keeps the defaults.
            let fits = report_in(
                Some("64G"),
                Some("krishiv.memory.limit=8g"),
                &[],
                "OPTIONS ",
            );
            assert!(fits.starts_with("(1000, 0, 0)"), "{fits}");
        }
    }
}
