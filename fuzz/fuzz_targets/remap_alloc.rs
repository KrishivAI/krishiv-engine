// SPDX-License-Identifier: Apache-2.0
//! The mremap allocator wrapper (`krishiv_alloc::remap`, perf gate L5 C3): any sequence of
//! `alloc`, `alloc_zeroed`, `realloc` and `dealloc` calls with sizes around the threshold
//! and alignments below, at and above a page must keep every block's contents across each
//! resize (including resizes that move a block between the mapped and the forwarded
//! world), return memory aligned as asked, hand out zeroed memory from `alloc_zeroed`, and
//! never free a block in the wrong world (a wrong `munmap` or `free` crashes or corrupts a
//! neighbour, which the content checks see). The threshold is 64 KiB here so that the
//! fuzzer crosses it often without large mappings.
//!
//! Input: a stream of 4-byte operations `[op, slot, size class, size noise]` over 16 slots.
//! The op byte's low two bits pick the operation and its high six bits the alignment of a new
//! block, so alignment and size vary independently.
#![no_main]

use std::alloc::{GlobalAlloc, Layout, System};

use krishiv_alloc::remap::{PAGE, Remap};

const T: usize = 64 << 10;
const SLOTS: usize = 16;
const ALIGNS: [usize; 6] = [1, 8, 64, PAGE, 2 * PAGE, 16 * PAGE];

static A: Remap<System, T> = Remap(System);

struct Block {
    ptr: *mut u8,
    layout: Layout,
    seed: u8,
}

/// Size for a class byte and a noise byte: below, at, just over and well over `T`.
fn size_of(class: u8, noise: u8) -> usize {
    let n = usize::from(noise);
    match class % 8 {
        0 => 1 + n,
        1 => 1 + n * 97,
        2 => T - 1 - n,
        3 => T,
        4 => T + 1 + n,
        5 => 2 * T + n * 13,
        6 => 3 * T + PAGE - 1 - n,
        _ => T / 2 + n * 1031,
    }
}

fn byte(seed: u8, i: usize) -> u8 {
    seed.wrapping_add((i as u8).wrapping_mul(31)) ^ ((i >> 8) as u8)
}

fn fill(p: *mut u8, n: usize, seed: u8) {
    // SAFETY: `p` is a live block of at least `n` bytes owned by this run.
    let s = unsafe { std::slice::from_raw_parts_mut(p, n) };
    for (i, b) in s.iter_mut().enumerate() {
        *b = byte(seed, i);
    }
}

fn check(p: *const u8, n: usize, seed: u8) {
    // SAFETY: `p` is a live block of at least `n` initialised bytes owned by this run.
    let s = unsafe { std::slice::from_raw_parts(p, n) };
    for (i, &b) in s.iter().enumerate() {
        assert_eq!(b, byte(seed, i), "byte {i} of {n} changed");
    }
}

fn free(b: Block) {
    check(b.ptr, b.layout.size(), b.seed);
    // SAFETY: `b` was allocated by `A` with `b.layout` and is freed once.
    unsafe { A.dealloc(b.ptr, b.layout) };
}

libfuzzer_sys::fuzz_target!(|data: &[u8]| {
    let mut slots: Vec<Option<Block>> = (0..SLOTS).map(|_| None).collect();
    for (step, op) in data.chunks_exact(4).enumerate() {
        let [kind, slot, class, noise] = [op[0], op[1], op[2], op[3]];
        let slot = usize::from(slot) % SLOTS;
        let seed = step as u8 ^ kind;
        match (kind % 4, slots[slot].take()) {
            (0 | 1, old) => {
                if let Some(b) = old {
                    free(b);
                }
                let align = ALIGNS[usize::from(kind >> 2) % ALIGNS.len()];
                let Ok(layout) = Layout::from_size_align(size_of(class, noise), align) else {
                    continue;
                };
                let zeroed = kind % 4 == 1;
                // SAFETY: `layout` has a non-zero size.
                let p = unsafe {
                    if zeroed {
                        A.alloc_zeroed(layout)
                    } else {
                        A.alloc(layout)
                    }
                };
                assert!(!p.is_null(), "allocation of {layout:?} failed");
                assert_eq!(p as usize % align, 0, "{layout:?} misaligned");
                if zeroed {
                    // SAFETY: a zeroed block of `layout.size()` bytes.
                    let s = unsafe { std::slice::from_raw_parts(p, layout.size()) };
                    assert!(s.iter().all(|&b| b == 0), "alloc_zeroed gave non-zero bytes");
                }
                fill(p, layout.size(), seed);
                slots[slot] = Some(Block { ptr: p, layout, seed });
            }
            (2, Some(b)) => {
                let new_size = size_of(class, noise);
                // A Layout of `new_size` with the block's alignment must be valid.
                if Layout::from_size_align(new_size, b.layout.align()).is_err() {
                    slots[slot] = Some(b);
                    continue;
                }
                // SAFETY: `b` is live, allocated by `A` with `b.layout`; `new_size` is non-zero
                // and valid with its alignment.
                let p = unsafe { A.realloc(b.ptr, b.layout, new_size) };
                assert!(!p.is_null(), "realloc to {new_size} failed");
                assert_eq!(p as usize % b.layout.align(), 0, "realloc misaligned");
                check(p, b.layout.size().min(new_size), b.seed);
                fill(p, new_size, seed);
                let layout = Layout::from_size_align(new_size, b.layout.align())
                    .unwrap_or(b.layout);
                slots[slot] = Some(Block { ptr: p, layout, seed });
            }
            (3, Some(b)) => free(b),
            (_, old) => slots[slot] = old,
        }
    }
    for b in slots.into_iter().flatten() {
        free(b);
    }
});
