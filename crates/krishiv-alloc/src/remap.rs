// SPDX-License-Identifier: Apache-2.0
//! Large blocks in their own mappings, grown with `mremap` (Linux): a
//! global-allocator wrapper that serves every block of at least `T` bytes
//! (and alignment at most a page) with an anonymous `mmap`, and reallocates
//! such a block with `mremap(MREMAP_MAYMOVE)`, which moves page-table
//! entries instead of copying bytes. Smaller blocks go to `A`.
//!
//! **Why.** A doubling `Vec` (row-table pages, accumulator arrays) grown
//! through mimalloc copies its whole old contents at every doubling and
//! faults in the new block's pages, while the old half is freed: mimalloc
//! has no remap (its `realloc` is allocate, copy, free). glibc takes the
//! same route for its mmapped chunks (`mremap_chunk`).
//!
//! **Invariant.** A block is mapped exactly when its size is at least `T`
//! and its alignment at most [`PAGE`]. `GlobalAlloc` passes the block's
//! current layout to `dealloc` and `realloc`, so the decision made from a
//! size at allocation is made again, identically, when the block is freed
//! or resized; a resize across `T` moves the block between the two worlds
//! (with one copy of the smaller size).

use std::alloc::{GlobalAlloc, Layout};
use std::ffi::c_void;
use std::ptr;

use rustix::mm::{Advice, MapFlags, MremapFlags, ProtFlags};

/// The alignment a mapping always meets (the smallest page size of the
/// supported Linux targets).
pub const PAGE: usize = 4096;

/// Blocks of 2 MiB and more are offered transparent huge pages
/// (`MADV_HUGEPAGE`), as mimalloc backs its arenas with them.
const HUGE: usize = 2 << 20;

/// The threshold the Krishiv binaries use: blocks of 8 MiB and more are
/// mappings. Below 4 MiB the page faults and the mmap lock cost more than
/// the copies saved (perf gate L5 C3 sweep: at 1-2 MiB wall time rose
/// 19-33% on ClickBench q17 q18 q32-q34); at 32 MiB most of the saving is
/// gone. 8 MiB keeps a margin from that cliff.
pub const THRESHOLD: usize = 8 << 20;

/// The Krishiv binaries' global allocator over `A` (mimalloc).
pub type Binary<A> = Remap<A, THRESHOLD>;

/// `A` for blocks below `T` bytes, anonymous mappings grown by `mremap`
/// from `T` on (see the module docs).
#[derive(Debug, Default)]
pub struct Remap<A, const T: usize>(pub A);

impl<A, const T: usize> Remap<A, T> {
    #[inline]
    const fn mapped(size: usize, align: usize) -> bool {
        size >= T && align <= PAGE
    }
}

impl<A: GlobalAlloc, const T: usize> Remap<A, T> {
    /// [`GlobalAlloc::realloc`] when the old or the new size is mapped (out
    /// of line, see [`map`]).
    ///
    /// # Safety
    /// [`GlobalAlloc::realloc`]'s contract, for a block this allocator made.
    #[cold]
    #[inline(never)]
    unsafe fn realloc_mapped(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let align = layout.align();
        let old_size = layout.size();
        match (Self::mapped(old_size, align), Self::mapped(new_size, align)) {
            (false, false) => {
                // SAFETY: forwarded unchanged (see the impl).
                unsafe { self.0.realloc(ptr, layout, new_size) }
            }
            (true, true) => {
                // SAFETY: `ptr` is a mapping of `old_size` bytes owned here;
                // MAYMOVE lets the kernel move it, and on failure the old
                // mapping is left intact (the caller keeps it).
                match unsafe {
                    rustix::mm::mremap(ptr.cast(), old_size, new_size, MremapFlags::MAYMOVE)
                } {
                    Ok(p) => {
                        // The advice stays with the block across an in-place
                        // extension and a move; only a block that crosses
                        // the huge-page size needs it now.
                        if old_size < HUGE && new_size >= HUGE {
                            advise(p, new_size);
                        }
                        p.cast()
                    }
                    Err(_) => ptr::null_mut(),
                }
            }
            (false, true) => {
                let p = map(new_size);
                if !p.is_null() {
                    // SAFETY: `ptr` holds `old_size` initialised-or-not bytes
                    // of the caller's block, `p` is a fresh disjoint mapping
                    // of `new_size > old_size` bytes; then the old block is
                    // returned to `A` with its own layout.
                    unsafe {
                        ptr::copy_nonoverlapping(ptr, p, old_size);
                        self.0.dealloc(ptr, layout);
                    }
                }
                p
            }
            (true, false) => {
                // SAFETY: `new_size` with the block's alignment was a valid
                // layout for the caller (GlobalAlloc::realloc's contract).
                let new = unsafe { Layout::from_size_align_unchecked(new_size, align) };
                // SAFETY: forwarded to `A` with a valid non-zero layout
                // (`new_size > 0` by realloc's contract).
                let p = unsafe { self.0.alloc(new) };
                if !p.is_null() {
                    // SAFETY: the first `new_size < old_size` bytes of the
                    // mapping are copied to a fresh disjoint block, then the
                    // mapping (owned here) is released.
                    unsafe {
                        ptr::copy_nonoverlapping(ptr, p, new_size);
                        unmap(ptr, old_size);
                    }
                }
                p
            }
        }
    }
}

/// Releases a mapping of `size` bytes (out of line, see [`map`]).
///
/// # Safety
/// `ptr..ptr+size` is a whole mapping this module made, not used afterwards.
#[cold]
#[inline(never)]
unsafe fn unmap(ptr: *mut u8, size: usize) {
    // SAFETY: the caller's contract.
    let unmapped = unsafe { rustix::mm::munmap(ptr.cast(), size) };
    // It fails only with ENOMEM at `vm.max_map_count` (splitting a merged
    // VMA); the block then stays mapped (leaked), which tests should see.
    debug_assert!(unmapped.is_ok(), "munmap failed: {unmapped:?}");
}

/// A fresh anonymous mapping of `size` bytes (zeroed), or null. Out of line
/// and cold, like every mapped path here: the global allocator's methods are
/// inlined at each allocation site, so only the size check and the forward to
/// `A` may stay inline (inlined, these paths grew the `dist` binary by 5%).
#[cold]
#[inline(never)]
fn map(size: usize) -> *mut u8 {
    map_with(size, crate::huge_mappings())
}

/// [`map`] with the huge-page choice given.
fn map_with(size: usize, huge: bool) -> *mut u8 {
    // SAFETY: an anonymous private mapping at an address the kernel picks
    // touches no existing memory; the result is checked for failure.
    match unsafe {
        rustix::mm::mmap_anonymous(
            ptr::null_mut(),
            size,
            ProtFlags::READ | ProtFlags::WRITE,
            MapFlags::PRIVATE,
        )
    } {
        Ok(p) => {
            advise_if(p, size, huge);
            p.cast()
        }
        Err(_) => ptr::null_mut(),
    }
}

/// Offers huge pages for a mapping of 2 MiB and more when
/// [`crate::huge_mappings`]: the user's `MIMALLOC_ALLOW_THP` if set, else
/// not when the process runs memory-bound ([`crate::bounded`]), where
/// mimalloc's huge pages are off too (a huge page holds 2 MiB resident for
/// one touched byte).
fn advise(p: *mut c_void, size: usize) {
    advise_if(p, size, crate::huge_mappings());
}

/// [`advise`] with the huge-page choice given (tests pass both).
fn advise_if(p: *mut c_void, size: usize, huge: bool) {
    // Miri has no `madvise`, and the advice changes no memory.
    if size >= HUGE && huge && !cfg!(miri) {
        // SAFETY: `p..p+size` is a mapping this module owns; advice only
        // changes how the kernel backs it, and a failure leaves it as it was.
        let _ = unsafe { rustix::mm::madvise(p, size, Advice::LinuxHugepage) };
    }
}

// SAFETY: blocks of at least `T` bytes and alignment at most `PAGE` are
// whole mappings of exactly their size (page-aligned, so aligned for any
// `align <= PAGE`), created, resized and released only here; every other
// block is `A`'s, and its calls are forwarded with the caller's arguments.
// The invariant in the module docs keeps the two sets apart because the
// caller passes each block's current layout back.
unsafe impl<A: GlobalAlloc, const T: usize> GlobalAlloc for Remap<A, T> {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if Self::mapped(layout.size(), layout.align()) {
            return map(layout.size());
        }
        // SAFETY: forwarded unchanged (see the impl).
        unsafe { self.0.alloc(layout) }
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if Self::mapped(layout.size(), layout.align()) {
            // A fresh anonymous mapping reads as zeros.
            return map(layout.size());
        }
        // SAFETY: forwarded unchanged (see the impl).
        unsafe { self.0.alloc_zeroed(layout) }
    }

    #[inline]
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if Self::mapped(layout.size(), layout.align()) {
            // SAFETY: `ptr` is a mapping of `layout.size()` bytes made by
            // `map` or `mremap` here (the invariant), freed once by the caller.
            unsafe { unmap(ptr, layout.size()) };
            return;
        }
        // SAFETY: forwarded unchanged (see the impl).
        unsafe { self.0.dealloc(ptr, layout) }
    }

    #[inline]
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if !Self::mapped(layout.size(), layout.align()) && !Self::mapped(new_size, layout.align()) {
            // SAFETY: forwarded unchanged (see the impl).
            return unsafe { self.0.realloc(ptr, layout, new_size) };
        }
        // SAFETY: the caller's realloc contract, passed on unchanged.
        unsafe { self.realloc_mapped(ptr, layout, new_size) }
    }
}

#[cfg(test)]
mod tests {
    use std::alloc::{GlobalAlloc, Layout, System};

    use super::Remap;

    // Miri interprets every byte written and read, one at a time (at 512 KiB
    // these tests took over 30 minutes): smaller blocks, still several pages,
    // same resizes.
    const T: usize = if cfg!(miri) { 1 << 14 } else { 1 << 20 };
    static A: Remap<System, T> = Remap(System);

    fn fill(p: *mut u8, n: usize) {
        for i in 0..n {
            // SAFETY: the test owns `n` writable bytes at `p`.
            unsafe { p.add(i).write(u8::try_from(i % 251).unwrap_or(0)) };
        }
    }

    fn holds(p: *const u8, n: usize) -> bool {
        // SAFETY: the test owns `n` readable bytes at `p`.
        (0..n).all(|i| unsafe { p.add(i).read() } == u8::try_from(i % 251).unwrap_or(0))
    }

    #[test]
    fn contents_survive_every_resize_across_the_threshold() {
        let sizes = [T / 4, T / 2, T, 3 * T, 8 * T, 2 * T, T - 1, 100, 5 * T];
        let mut layout = Layout::from_size_align(64, 8).unwrap();
        // SAFETY: a valid non-zero layout.
        let mut p = unsafe { A.alloc(layout) };
        assert!(!p.is_null());
        fill(p, 64);
        for &n in &sizes {
            let keep = layout.size().min(n);
            // SAFETY: `p` was allocated by `A` with `layout`; `n > 0`.
            p = unsafe { A.realloc(p, layout, n) };
            assert!(!p.is_null());
            assert!(holds(p, keep), "{} -> {n}", layout.size());
            // A mapped size is our own mapping: page-aligned (glibc's
            // `System` returns its large blocks 16 bytes past a page start)
            // and inside a mapping the kernel lists.
            if n >= T {
                assert_eq!(p as usize % super::PAGE, 0, "{n} bytes are a mapping");
                // Miri has no `/proc`.
                assert!(
                    cfg!(miri) || vm_flags(p as usize).is_some(),
                    "{n} bytes are a mapping"
                );
            }
            fill(p, n);
            layout = Layout::from_size_align(n, 8).unwrap();
        }
        // SAFETY: `p` holds `layout` from `A`.
        unsafe { A.dealloc(p, layout) };
    }

    /// A size no mapping can have: past the address space on every
    /// overcommit setting, yet a valid layout (at most `isize::MAX`).
    const TOO_BIG: usize = isize::MAX as usize - super::PAGE;

    #[test]
    #[cfg_attr(miri, ignore = "Miri stops on a size no machine has")]
    fn a_failed_mremap_keeps_the_mapping() {
        let layout = Layout::from_size_align(2 * T, 8).unwrap();
        // SAFETY: a valid non-zero layout.
        let p = unsafe { A.alloc(layout) };
        assert!(!p.is_null());
        fill(p, 2 * T);
        // SAFETY: `p` holds `layout` from `A`; `TOO_BIG` is a valid size.
        let q = unsafe { A.realloc(p, layout, TOO_BIG) };
        assert!(q.is_null(), "no mapping of {TOO_BIG} bytes");
        assert!(holds(p, 2 * T), "the old mapping is untouched");
        // SAFETY: on failure `p` is still the caller's, with its old layout.
        unsafe { A.dealloc(p, layout) };
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri stops on a size no machine has")]
    fn a_failed_map_keeps_the_small_block() {
        let layout = Layout::from_size_align(T / 2, 8).unwrap();
        // SAFETY: a valid non-zero layout.
        let p = unsafe { A.alloc(layout) };
        assert!(!p.is_null());
        fill(p, T / 2);
        // SAFETY: `p` holds `layout` from `A`; `TOO_BIG` is a valid size.
        let q = unsafe { A.realloc(p, layout, TOO_BIG) };
        assert!(q.is_null(), "no mapping of {TOO_BIG} bytes");
        assert!(holds(p, T / 2), "the inner allocator's block is untouched");
        // SAFETY: on failure `p` is still the caller's, with its old layout.
        unsafe { A.dealloc(p, layout) };
    }

    #[test]
    fn large_zeroed_and_page_aligned() {
        let layout = Layout::from_size_align(4 * T, super::PAGE).unwrap();
        // SAFETY: a valid non-zero layout.
        let p = unsafe { A.alloc_zeroed(layout) };
        assert!(!p.is_null());
        assert_eq!(p as usize % super::PAGE, 0);
        let zero = |i: usize| {
            // SAFETY: `i < 4 * T`, readable bytes of the block.
            unsafe { p.add(i).read() == 0 }
        };
        assert!((0..layout.size()).step_by(4093).all(zero));
        // SAFETY: `p` holds `layout` from `A`.
        unsafe { A.dealloc(p, layout) };
    }

    /// The `VmFlags` of the mapping that holds `addr`, from `/proc/self/smaps`.
    fn vm_flags(addr: usize) -> Option<String> {
        let smaps = std::fs::read_to_string("/proc/self/smaps").ok()?;
        let mut inside = false;
        for line in smaps.lines() {
            let range = line.split_once(' ').map_or(line, |(r, _)| r);
            if let Some((lo, hi)) = range.split_once('-')
                && let (Ok(lo), Ok(hi)) =
                    (usize::from_str_radix(lo, 16), usize::from_str_radix(hi, 16))
            {
                inside = (lo..hi).contains(&addr);
                continue;
            }
            if inside && let Some(flags) = line.strip_prefix("VmFlags:") {
                return Some(flags.trim().to_owned());
            }
        }
        None
    }

    /// Whether the block at `p` (`4 * T` bytes, past the huge-page size) was
    /// offered huge pages.
    fn advised(p: *mut u8) -> bool {
        let flags = vm_flags(p as usize).unwrap_or_default();
        flags.split_whitespace().any(|f| f == "hg")
    }

    #[test]
    #[cfg_attr(miri, ignore = "reads /proc and needs madvise")]
    fn huge_pages_follow_the_choice() {
        const { assert!(cfg!(miri) || 4 * T >= super::HUGE) };
        let thp = std::path::Path::new("/sys/kernel/mm/transparent_hugepage").exists();
        let layout = Layout::from_size_align(4 * T, 8).unwrap();
        // SAFETY: a valid non-zero layout.
        let p = unsafe { A.alloc(layout) };
        assert!(!p.is_null());
        if thp {
            assert_eq!(advised(p), crate::huge_mappings());
        }
        // SAFETY: `p` holds `layout` from `A`.
        unsafe { A.dealloc(p, layout) };

        // Huge pages off (memory-bound, or `MIMALLOC_ALLOW_THP=0`): a fresh
        // mapping is left without the advice; on: it gets it. (The global
        // flag is the constructor's; the child tests in `lib.rs` cover it.)
        let size = 4 * T;
        for huge in [false, true] {
            let p = super::map_with(size, huge);
            assert!(!p.is_null());
            assert_eq!(advised(p), huge && thp, "huge pages {huge}");
            // SAFETY: `p` is a mapping of `size` bytes made just above.
            unsafe { rustix::mm::munmap(p.cast(), size).unwrap() };
        }
    }

    #[test]
    fn over_page_alignment_stays_with_the_inner_allocator() {
        let layout = Layout::from_size_align(2 * T, 1 << 16).unwrap();
        // SAFETY: a valid non-zero layout.
        let p = unsafe { A.alloc(layout) };
        assert!(!p.is_null());
        assert_eq!(p as usize % (1 << 16), 0);
        // SAFETY: `p` was allocated by `A` with `layout`.
        let q = unsafe { A.realloc(p, layout, 6 * T) };
        assert!(!q.is_null());
        assert_eq!(q as usize % (1 << 16), 0);
        // SAFETY: `q` holds `6 * T` bytes with the same alignment.
        unsafe { A.dealloc(q, Layout::from_size_align(6 * T, 1 << 16).unwrap()) };
    }
}
