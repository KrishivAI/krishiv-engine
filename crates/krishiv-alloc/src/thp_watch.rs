// SPDX-License-Identifier: Apache-2.0
//! Turns huge pages off for a while when the kernel has none free.
//!
//! **Why.** With `enabled=madvise` and `defrag=madvise` (the usual settings)
//! the first touch of an advised region without a free huge page compacts
//! memory in the faulting thread. Where free ones are short the default lost
//! 1.5-2.3x on ClickBench q32-q34 (counted from 0); where they are plentiful
//! it won 1.3-1.4x on two of them. Neither fixed choice is right, so this
//! follows the kernel's count of such stalls (`compact_stall`).
//!
//! **How.** [`tick`] runs when `remap` maps or grows a block. At most every
//! [`SAMPLE`] it reads the counter; above [`STALLS_PER_SEC`] it sets
//! `PR_SET_THP_DISABLE`, and the first tick after [`PAUSE`] clears it, so a
//! long-lived process tries again. The switch covers memory that is already
//! advised, which mimalloc's `allow_thp` option would not: mimalloc reads
//! that when it reserves an arena, and the arena keeps the advice.
//!
//! **Limits.** The counter is the machine's, so another process's stalls
//! count too. A process that maps no large block after a pause stays paused.
//! A child started during a pause inherits the switch, across `execve` too.
//! Nothing here runs when the user set `MIMALLOC_ALLOW_THP`, under a tight
//! memory limit, or when the process started with huge pages disabled.

use std::ffi::{c_int, c_ulong};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// The shortest time between two reads of the counter (a read took 0.3 ms
/// on a loaded server).
const SAMPLE: Duration = Duration::from_millis(250);

/// Stalls a second above which huge pages go off. The slow laptop runs had
/// about 860-1,640 a second; a loaded server's background had up to about 50.
const STALLS_PER_SEC: u128 = 500;

/// How long huge pages stay off before they are tried again.
const PAUSE: Duration = Duration::from_secs(10);

/// Set by the constructor when the choice is the policy's, not the user's.
static WATCHING: AtomicBool = AtomicBool::new(false);

static WATCH: Mutex<Watch> = Mutex::new(Watch::Start);

/// Lets [`tick`] act; called by the constructor, allocates nothing.
pub(crate) fn start() {
    WATCHING.store(true, Ordering::Relaxed);
}

/// Samples the counter if it is due and switches huge pages. Allocates
/// nothing: it runs inside the global allocator. A thread that finds another
/// one here goes on without waiting.
pub(crate) fn tick() {
    if !WATCHING.load(Ordering::Relaxed) {
        return;
    }
    let Ok(mut watch) = WATCH.try_lock() else {
        return;
    };
    if matches!(*watch, Watch::Start) && disabled() {
        // Someone else's choice (a parent, the service manager): keep it.
        WATCHING.store(false, Ordering::Relaxed);
        return;
    }
    match watch.step(Instant::now(), compact_stalls) {
        Step::Keep => {}
        Step::Off => set_disabled(true),
        Step::On => set_disabled(false),
        Step::GiveUp => WATCHING.store(false, Ordering::Relaxed),
    }
}

/// What a [`Watch::step`] asks for.
#[derive(Debug, PartialEq, Eq)]
enum Step {
    Keep,
    Off,
    On,
    /// The counter cannot be read (a container without `/proc/vmstat`).
    GiveUp,
}

enum Watch {
    Start,
    /// Huge pages are on; the counter read `stalls` at `at`.
    On {
        at: Instant,
        stalls: u64,
    },
    /// Huge pages are off since `at`.
    Off {
        at: Instant,
    },
}

impl Watch {
    fn step(&mut self, now: Instant, read: impl FnOnce() -> Option<u64>) -> Step {
        let before = match *self {
            Watch::Start => None,
            Watch::On { at, .. } if now.saturating_duration_since(at) < SAMPLE => {
                return Step::Keep;
            }
            Watch::On { at, stalls } => Some((at, stalls)),
            Watch::Off { at } if now.saturating_duration_since(at) < PAUSE => return Step::Keep,
            Watch::Off { .. } => {
                // The next tick takes the first reading with huge pages on.
                *self = Watch::Start;
                return Step::On;
            }
        };
        let Some(stalls) = read() else {
            return Step::GiveUp;
        };
        if let Some((at, old)) = before {
            let ms = now.saturating_duration_since(at).as_millis();
            if u128::from(stalls.saturating_sub(old)) * 1000 > STALLS_PER_SEC * ms {
                *self = Watch::Off { at: now };
                return Step::Off;
            }
        }
        *self = Watch::On { at: now, stalls };
        Step::Keep
    }
}

/// The machine's `compact_stall` count since boot.
fn compact_stalls() -> Option<u64> {
    // The file is about 4.6 KB on Linux 7.0.
    let mut buf = [0_u8; 8192];
    let n = super::init::read_file(c"/proc/vmstat", &mut buf)?;
    parse_stalls(&buf[..n])
}

/// The value of the `compact_stall` line of `/proc/vmstat`.
fn parse_stalls(vmstat: &[u8]) -> Option<u64> {
    let value = vmstat
        .split(|&b| b == b'\n')
        .find_map(|line| line.strip_prefix(b"compact_stall "))?;
    std::str::from_utf8(value).ok()?.trim().parse().ok()
}

const PR_SET_THP_DISABLE: c_int = 41;
const PR_GET_THP_DISABLE: c_int = 42;

unsafe extern "C" {
    // `rustix` has no call for these two options.
    fn prctl(option: c_int, ...) -> c_int;
}

/// Whether huge pages are disabled for this process.
fn disabled() -> bool {
    let zero: c_ulong = 0;
    // SAFETY: this option takes four zero arguments and only returns a flag.
    unsafe { prctl(PR_GET_THP_DISABLE, zero, zero, zero, zero) > 0 }
}

/// Disables or re-enables huge pages for this process. A failure leaves them
/// as they were, which is only slower.
fn set_disabled(off: bool) {
    let zero: c_ulong = 0;
    // SAFETY: this option takes a flag and three zeros; it changes how later
    // page faults are backed, never the contents or validity of memory.
    unsafe { prctl(PR_SET_THP_DISABLE, c_ulong::from(off), zero, zero, zero) };
}

#[cfg(test)]
mod tests {
    use super::*;

    const RATE: u64 = 500;

    #[test]
    fn a_fast_rise_turns_huge_pages_off_until_the_pause_ends() {
        let t = Instant::now();
        let mut w = Watch::Start;
        assert_eq!(w.step(t, || Some(1_000)), Step::Keep, "the first reading");
        let unread = || -> Option<u64> { panic!("not due, so not read") };
        assert_eq!(w.step(t + SAMPLE / 2, unread), Step::Keep);
        let off = t + Duration::from_secs(1);
        assert_eq!(w.step(off, || Some(1_001 + RATE)), Step::Off);
        assert_eq!(w.step(off + PAUSE / 2, unread), Step::Keep);
        assert_eq!(w.step(off + PAUSE, unread), Step::On);
        // Stalls during the pause are not held against the next try.
        let again = off + PAUSE + SAMPLE;
        assert_eq!(w.step(again, || Some(1_000_000)), Step::Keep);
        let later = again + Duration::from_secs(1);
        assert_eq!(w.step(later, || Some(1_000_001 + RATE)), Step::Off);
    }

    #[test]
    fn a_slow_rise_keeps_huge_pages() {
        let mut t = Instant::now();
        let mut stalls = 7;
        let mut w = Watch::Start;
        for _ in 0..20 {
            assert_eq!(w.step(t, || Some(stalls)), Step::Keep);
            t += Duration::from_secs(1);
            stalls += RATE;
        }
        // A counter that went back is no rise.
        assert_eq!(w.step(t, || Some(0)), Step::Keep);
    }

    #[test]
    fn an_unreadable_counter_ends_the_watch() {
        assert_eq!(Watch::Start.step(Instant::now(), || None), Step::GiveUp);
    }

    #[test]
    fn the_stall_line_is_found_by_its_whole_name() {
        let text = b"compact_stall_x 1\nxcompact_stall 2\ncompact_stall 91564510\ncompact_fail 3\n";
        assert_eq!(parse_stalls(text), Some(91_564_510));
        assert_eq!(parse_stalls(b"compact_fail 3\n"), None);
        assert_eq!(parse_stalls(b"compact_stall many\n"), None);
    }

    #[test]
    fn the_process_switch_goes_off_and_on() {
        let before = disabled();
        set_disabled(true);
        assert!(disabled());
        set_disabled(false);
        assert!(!disabled());
        set_disabled(before);
    }
}
