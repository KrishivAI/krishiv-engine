// SPDX-License-Identifier: Apache-2.0
//! Which disk-phase tasks may run beside each other, by the memory their
//! input is expected to need.
//!
//! A task reserves only as it merges, so free memory alone does not tell
//! whether one more fits: several started together can each stall
//! half-merged, holding the memory the others need, and then one is split
//! (its groups and input rewritten) although it would have fitted alone. How
//! much a task will hold depends on the aggregates: a sum holds one row a
//! group whatever it read, a `collect_list` all of its input. So the phase
//! measures it: each task that ends, done or refused memory, tells what it
//! held for the input it read, and the next ones are admitted by that.

/// What the running tasks are expected to hold, and what is known of it.
#[derive(Debug, Default)]
pub(super) struct Admission {
    /// Input bytes of the tasks running now.
    running: u64,
    /// The best observation so far.
    seen: Option<Seen>,
}

/// A task that held `held` bytes after it read `read` bytes of its input.
#[derive(Debug, Clone, Copy)]
struct Seen {
    /// Whether it had merged all of its input.
    merged: bool,
    read: u64,
    held: usize,
}

impl Admission {
    /// A task of `input` bytes starts.
    pub(super) fn start(&mut self, input: u64) {
        self.running = self.running.saturating_add(input);
    }

    /// A task of `input` bytes ended, holding `held` bytes for the `read`
    /// bytes it read. A task that `merged` all its input says more than one
    /// refused memory on the way (an aggregate that shrinks its input holds
    /// the most for each byte at the start), and more input says more than
    /// less.
    pub(super) fn end(&mut self, input: u64, read: u64, held: usize, merged: bool) {
        self.running = self.running.saturating_sub(input);
        let better = self
            .seen
            .is_none_or(|s| (merged, read) >= (s.merged, s.read));
        if read > 0 && better {
            self.seen = Some(Seen { merged, read, held });
        }
    }

    /// Whether a task of `input` bytes is expected to fit beside the running
    /// ones in `room` bytes (what the phase holds now included). Nothing is
    /// known before the first task ended: it fits.
    pub(super) fn fits(&self, input: u64, room: usize) -> bool {
        self.seen.is_none_or(|s| {
            let bytes = u128::from(self.running) + u128::from(input);
            bytes.saturating_mul(s.held as u128) <= (room as u128).saturating_mul(s.read.into())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::Admission;

    #[test]
    fn every_task_fits_until_one_ended() {
        let mut a = Admission::default();
        a.start(1 << 40);
        assert!(a.fits(1 << 40, 1));
        // One that read nothing says nothing.
        a.end(1 << 40, 0, 1 << 20, false);
        assert!(a.fits(1 << 40, 1));
    }

    #[test]
    fn tasks_are_admitted_by_what_their_input_is_expected_to_need() {
        let mut a = Admission::default();
        a.start(100);
        // Two bytes held for each one read.
        a.end(100, 50, 100, false);
        assert!(a.fits(100, 200));
        assert!(!a.fits(101, 200));
        a.start(60);
        assert!(a.fits(40, 200));
        assert!(!a.fits(41, 200));
    }

    #[test]
    fn a_merged_task_and_more_input_say_more() {
        let mut a = Admission::default();
        a.end(100, 50, 100, false);
        // Less input of another refused one: kept as it was.
        a.end(100, 10, 100, false);
        assert!(a.fits(100, 200));
        // A merged one held a tenth of its input.
        a.end(100, 20, 2, true);
        assert!(a.fits(2_000, 200));
        assert!(!a.fits(2_001, 200));
        // A refused one, however much it read, does not replace it.
        a.end(1_000, 900, 9_000, false);
        assert!(a.fits(2_000, 200));
    }
}
