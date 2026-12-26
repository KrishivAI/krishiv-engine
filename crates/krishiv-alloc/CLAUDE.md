# krishiv-alloc

**Layer:** L0 (may depend only on crates in L0 or lower; `cargo xtask layering`). Linked only by binaries
(`krishiv-cli` under the `mimalloc` feature, `krishiv-bench-runner`); libraries never depend on it.

## Purpose
mimalloc policy for the Krishiv binaries: under a configured memory limit it sets allocator options before the first
arena is reserved, and it provides the pressure release hook (`mi_collect`) for `krishiv-memory`.

## Key files
Paths are relative to this crate.
- `src/lib.rs` the allocator policy (about 600 lines, with its tests):
- `LIMITED_OPTIONS` the three `MIMALLOC_*` options (purge delay, THP off, minimal purge size) and their mimalloc option numbers
- `GLIBC_OPTIONS` glibc malloc's mmap and trim thresholds (4 MiB, 64 MiB), set by `init` with no limit or a generous one, unless the environment sets glibc's malloc: the C libraries (zstd's per-column-chunk decompression contexts) allocate with glibc, whose defaults mapped and trimmed those blocks per chunk
- `limit_in_args` detects `--memory-limit` or `krishiv.memory.limit=` in program arguments
- `LIMIT_VAR` the `KRISHIV_MEMORY_LIMIT` environment variable
- `init` (glibc only, inside the `.init_array` constructor) applies `LIMITED_OPTIONS` when the pool's limit at process start is not generous: a given limit that fits the container, else (none given, or one above the container's, which the pool does not honour) the default share of the container (under about 5 GiB, or the 2 GiB fallback when the container's memory cannot be read)
- `src/container.rs` the container's effective memory limit (cgroup v2/v1 walk, `MemTotal`), read without allocating for the constructor; the same rule as `krishiv_memory::effective_memory_limit`
- `release` the pressure release hook (`mi_collect(true)`)
- `install` links the constructor and returns `release` for `krishiv_memory::set_release_hook`
- `src/heap.rs` (feature `heap-stats`) `Counting<A>`, a global-allocator wrapper that counts live and peak heap bytes for memory measurements; `tests/heap_stats.rs` covers it
- `src/remap.rs` (Linux) `Remap<A, const T>`, the binaries' global allocator on Linux glibc only (musl has no constructor, so `bounded()` and the THP policy are unknown there; musl binaries keep plain mimalloc, which honours `MIMALLOC_ALLOW_THP=0`) (`Binary<A>` = `Remap<A, THRESHOLD>`, 8 MiB): blocks of at least T bytes and alignment at most a page are their own anonymous mappings, grown by `mremap(MAYMOVE)` with no copy; others go to `A` (mimalloc). Huge pages are offered from 2 MiB when `huge_mappings()`: the user's `MIMALLOC_ALLOW_THP` when set (parsed by `thp_choice` as mimalloc reads it), else unless `bounded()` (perf gate L5 C3, `design/perf-c3-remap-realloc.md` in krishiv-internal)
- `cpu_check` (x86-64 glibc, `.preinit_array`) runs `krishiv_common::cpu::check_cpuid_or_exit` before `init`, which is compiled for the build's CPU level
- `src/thp_watch.rs` (Linux glibc) `tick`, called when `remap` maps or grows a block: reads `compact_stall` in `/proc/vmstat` at most every 250 ms, sets `PR_SET_THP_DISABLE` for 10 s when it rises by more than 500 a second (`design/0.4-cb-agg-high-cardinality.md` lever E in krishiv-internal). The limit is an estimate until B-CBAGG measures it
- `Cargo.toml` depends on `libmimalloc-sys` (`extended`) and `krishiv-common`, and on Linux glibc on `rustix` (the constructor's file reads)

## Extension points
- A new glibc malloc parameter: add a row to `GLIBC_OPTIONS` (its `mallopt` number from glibc's `malloc.h`) and a case to `glibc_keeps_c_blocks_unless_bounded_or_configured`.
- A new allocator option: add a row to `LIMITED_OPTIONS` with its mimalloc `mi_option_e` number and pin the number in a test.
- A new way to signal a limit at process start: extend `limit_in_args` (or `LIMIT_VAR`) and its test.
- A host that embeds the engine owns its allocator; it calls `krishiv_memory::set_release_hook` itself rather than using this crate.

## Tests
`systemd-run --user --scope -q -p MemoryMax=12G -p MemorySwapMax=0 -- cargo nextest run -p krishiv-alloc --no-tests=pass` ·
`cargo clippy -p krishiv-alloc --all-targets -- -D warnings`. Unit tests in `src/lib.rs` (`mod tests`) pin the option
numbers to the linked mimalloc and check the argument detection and the null-`argv` case.
Fuzz target `fuzz/fuzz_targets/remap_alloc.rs` (`Remap<System, 64 KiB>`: alloc, alloc_zeroed, realloc and free
across T and alignments up to 16 pages, contents checked after every resize); run it after any change to `remap.rs`:
`cargo +nightly fuzz run remap_alloc -- -max_len=4096 -max_total_time=300`.

## Invariants
- The options must be in force before mimalloc reserves its first arena, so they are applied by the constructor, not from `main`.
- They apply only when the pool's limit at process start (a given limit above the container's counts as the default) is not generous and the user has not set the `MIMALLOC_*` variable; with no limit given, the default limit is a share of the container's memory, so a container under about 5 GiB gets them and a larger one (or a host without a limit) keeps mimalloc's defaults. The constructor reads `/proc` and `/sys` with `rustix` `open`/`read` (safe, no allocation for a `&CStr` path; ADR 0028) into stack buffers: nothing may allocate before the options are set.
- With no limit or a generous one the constructor sets `GLIBC_OPTIONS` (glibc's mmap and trim thresholds) unless the user set the `MALLOC_*_` variable or a `glibc.malloc.` tunable; a tight limit keeps glibc's defaults. The test reads `mallinfo2` (glibc 2.33 and later; tests only).
- A limit from a configuration file or a runtime `SET` is enforced by the memory pools and uses `release`, without the options.
- `remap`: whether a block is mapped depends only on its (size, align), which `GlobalAlloc` passes back at `dealloc`/`realloc`, so T is a `const` for the whole process; never make it a runtime setting.
- A `MIMALLOC_*` variable the user set wins over the policy for `remap`'s mapped blocks too: `init` stores `HUGE_MAPPINGS` from `MIMALLOC_ALLOW_THP` (else `!bounded`) in both the generous and the tight branch.
- `thp_watch` runs only when `init` starts it: a generous limit, no `MIMALLOC_ALLOW_THP`, and huge pages not already disabled for the process. It runs inside the global allocator, so nothing in it may allocate or wait for a lock. A child started while huge pages are off inherits the switch.
- Its `unsafe` blocks (the constructor, the mimalloc calls) each carry a `// SAFETY:` comment.
