// SPDX-License-Identifier: Apache-2.0
//! Deep recursion without stack overflow.
//!
//! Recursive passes over plans and syntax trees nest at most `MAX_DEPTH`
//! levels, but a level's frame can be large (debug builds especially). A
//! pass that recurses calls [`on_big_stack`] every [`STEP`] levels, so it
//! never needs more than `STEP` frames of the caller's stack.
//!
//! Starting a thread costs more than planning a small query's operator, and passes nest (the planner
//! asks for estimates, which recurse on their own). So a call made on a big-stack thread that still
//! has the whole guaranteed stack (`BIG_STACK`) left runs in place: a thread's stack is
//! `IN_PLACE` larger than what is guaranteed, and only a call deeper than that starts another.

/// Levels a recursive pass may take on one stack segment. Windows debug frames are several times
/// larger than Linux's (32 levels overflowed a 1 MiB stack in the `krishiv-plan`, `krishiv-sql` and
/// `krishiv-connect` depth tests), so a segment takes fewer levels there.
pub const STEP: usize = if cfg!(windows) { 8 } else { 32 };

/// The stack of a thread that runs whole queries: 64 MiB, or 16 MiB in release builds. Every
/// [`on_big_stack`] closure has at least this much, whether it runs on a new thread or in place.
pub const BIG_STACK: usize = if cfg!(debug_assertions) {
    64 << 20
} else {
    16 << 20
};

/// How much of a big-stack thread's stack may be used when a nested call still runs in place. A
/// quarter of [`BIG_STACK`]: two release stacks still fit glibc's 40 MiB cache of thread stacks.
const IN_PLACE: usize = BIG_STACK / 4;

type Inherited = std::sync::Arc<dyn std::any::Any + Send + Sync>;

thread_local! {
    static INHERITED: std::cell::RefCell<Option<Inherited>> = const { std::cell::RefCell::new(None) };
    /// The address of a local of this thread's first frame, on a big-stack thread.
    static BASE: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// The address of a local of this call, near the current end of the stack. (A sanitizer that keeps
/// locals off the stack gives a far address: a nested call then starts a thread, as it always may.)
#[inline(never)]
fn here() -> usize {
    let local = 0_u8;
    std::ptr::from_ref(std::hint::black_box(&local)).addr()
}

/// Whether this is a big-stack thread with [`BIG_STACK`] bytes of its stack left.
fn fits_in_place() -> bool {
    BASE.get()
        .is_some_and(|base| base.abs_diff(here()) <= IN_PLACE)
}

/// Runs `f` with `value` as this thread's inherited value, which every [`on_big_stack`] thread started
/// under it sees too (a caller's task-local state, such as a cancellation handle, does not cross to
/// the new thread by itself).
pub fn with_inherited<T>(value: Inherited, f: impl FnOnce() -> T) -> T {
    /// Puts the previous value back when the scope ends, also when `f` unwinds.
    struct Restore(Option<Inherited>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let previous = self.0.take();
            INHERITED.with(|c| *c.borrow_mut() = previous);
        }
    }
    let _restore = Restore(INHERITED.with(|c| c.replace(Some(value))));
    f()
}

/// The value [`with_inherited`] set on this thread or on the thread that started it.
#[must_use]
pub fn inherited() -> Option<Inherited> {
    INHERITED.with(|c| c.borrow().clone())
}

/// Runs `f` with at least 64 MiB of stack (16 MiB in release builds), waiting for it: in place on a
/// big-stack thread that has that much left, else on a new thread; `None` when no thread can be
/// started. A panic in `f` is resumed on the calling thread.
///
/// `f` may run on the calling thread, so a thread-local it sets must be put back.
pub fn on_big_stack<T: Send>(f: impl FnOnce() -> T + Send) -> Option<T> {
    try_on_big_stack(f).ok()
}

/// [`on_big_stack`], keeping the reason when no thread can be started.
///
/// # Errors
/// The operating system's error for the thread it refused.
pub fn try_on_big_stack<T: Send>(f: impl FnOnce() -> T + Send) -> std::io::Result<T> {
    if fits_in_place() {
        return Ok(f());
    }
    let inherited = inherited();
    std::thread::scope(|scope| {
        let handle = std::thread::Builder::new()
            .name("krishiv-deep".to_owned())
            .stack_size(BIG_STACK + IN_PLACE)
            .spawn_scoped(scope, move || {
                INHERITED.with(|c| *c.borrow_mut() = inherited);
                BASE.set(Some(here()));
                f()
            })?;
        Ok(handle
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic)))
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_big_stack_thread_inherits_the_value() {
        let seen = super::with_inherited(std::sync::Arc::new(7_u32), || {
            super::on_big_stack(|| {
                super::inherited().and_then(|v| v.downcast_ref::<u32>().copied())
            })
        });
        assert_eq!(seen, Some(Some(7)));
        assert!(super::inherited().is_none());
    }

    #[test]
    fn runs_and_returns() {
        assert_eq!(super::on_big_stack(|| 6 * 7), Some(42));
        assert_eq!(super::try_on_big_stack(|| 6 * 7).ok(), Some(42));
    }

    fn id() -> std::thread::ThreadId {
        std::thread::current().id()
    }

    #[test]
    fn a_nested_call_runs_in_place() {
        let caller = id();
        let ids = super::on_big_stack(|| (id(), super::on_big_stack(id)));
        let (outer, inner) = ids.unwrap_or((caller, None));
        assert_ne!(outer, caller);
        assert_eq!(inner, Some(outer));
    }

    /// Uses at least `bytes` of stack below `base`, then runs `f`. The use is measured, not counted:
    /// the size of a frame differs between builds.
    fn deeper<T>(base: usize, bytes: usize, f: impl FnOnce() -> T) -> T {
        let frame = std::hint::black_box([0_u8; 4 << 10]);
        let out = if base.abs_diff(super::here()) < bytes {
            deeper(base, bytes, Box::new(f) as Box<dyn FnOnce() -> T + '_>)
        } else {
            f()
        };
        std::hint::black_box(&frame);
        out
    }

    #[test]
    fn a_call_deep_in_the_stack_starts_a_thread() {
        // Past what a nested call may have used: it could not have the guaranteed stack.
        let ids = super::on_big_stack(|| {
            let nested = || super::on_big_stack(id);
            (id(), deeper(super::here(), super::IN_PLACE + 1, nested))
        });
        assert!(ids.is_some_and(|(outer, inner)| inner.is_some_and(|i| i != outer)));
    }

    #[test]
    fn a_nested_call_has_the_guaranteed_stack() {
        // Nested just inside the limit, and then all but 1 MiB of the guarantee is used.
        let before = super::IN_PLACE * 3 / 4;
        let after = super::BIG_STACK - (1 << 20);
        let ran = super::on_big_stack(|| {
            let outer = id();
            deeper(super::here(), before, || {
                super::on_big_stack(|| deeper(super::here(), after, || id() == outer))
            })
        });
        assert_eq!(ran, Some(Some(true)));
    }

    #[test]
    fn a_panic_in_place_reaches_the_caller() {
        let caught = std::panic::catch_unwind(|| {
            super::on_big_stack(|| super::on_big_stack(|| std::panic::panic_any(7_u32)))
        });
        assert_eq!(
            caught.err().and_then(|p| p.downcast_ref::<u32>().copied()),
            Some(7)
        );
    }
}
