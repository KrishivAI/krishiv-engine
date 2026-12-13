// SPDX-License-Identifier: Apache-2.0
//! [`in_order`]: many requests at once, their answers in the order asked.

use std::future::Future;

use futures::{StreamExt as _, TryStreamExt as _, stream};

/// Pending items of [`in_order`], in multiples of its width: enough to keep
/// that many requests in flight across most of a chunk.
const CHUNK: usize = 4;

/// Runs `start(item)` for every item, at most `width` at a time, and
/// hands each result to `each` in item order; the first error in that
/// order is the one returned. Items go in chunks of `width * CHUNK`: no more
/// futures than that exist at once. A chunk's futures are built before its
/// stream, which keeps the caller's future `Send`.
pub(crate) async fn in_order<'a, T, O, E, F>(
    items: &'a [T],
    width: usize,
    start: impl Fn(&'a T) -> F,
    mut each: impl FnMut(O),
) -> std::result::Result<(), E>
where
    F: Future<Output = std::result::Result<O, E>>,
{
    for chunk in items.chunks(width.saturating_mul(CHUNK)) {
        let futures: Vec<F> = chunk.iter().map(&start).collect();
        let mut results = stream::iter(futures).buffered(width);
        while let Some(o) = results.try_next().await? {
            each(o);
        }
    }
    Ok(())
}

#[cfg(test)]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing; never runs on a compute worker"
)]
mod tests {
    use std::sync::Arc;

    use super::*;

    /// Counts live futures: one more while a [`Live`] exists.
    struct Live(Arc<std::sync::Mutex<(usize, usize)>>);

    impl Live {
        fn new(c: &Arc<std::sync::Mutex<(usize, usize)>>) -> Self {
            let mut g = c.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            g.0 += 1;
            g.1 = g.1.max(g.0);
            Self(Arc::clone(c))
        }
    }

    impl Drop for Live {
        fn drop(&mut self) {
            let mut g = self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.0 -= 1;
        }
    }

    #[test]
    fn reads_hold_a_bounded_number_of_futures_in_order() {
        let counts = Arc::new(std::sync::Mutex::new((0, 0)));
        let items: Vec<usize> = (0..301).collect();
        let mut seen = Vec::new();
        let run = in_order(
            &items,
            3,
            |i| {
                // Counted from creation, not from the first poll.
                let live = Live::new(&counts);
                async move {
                    // Later items finish first within a window.
                    for _ in 0..(301 - *i) % 4 {
                        tokio::task::yield_now().await;
                    }
                    drop(live);
                    Ok::<_, ()>(*i)
                }
            },
            |i| seen.push(i),
        );
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap_or_else(|e| unreachable!("{e}"));
        rt.block_on(run)
            .unwrap_or_else(|()| unreachable!("no error"));
        assert_eq!(seen, items, "in item order");
        let (live, peak) = *counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert_eq!(live, 0);
        assert_eq!(peak, 3 * CHUNK, "at most a chunk of futures");
        // An error stops the reads and comes back.
        let failing = in_order(
            &items,
            3,
            |i| async move { if *i == 7 { Err(*i) } else { Ok(*i) } },
            |_| {},
        );
        assert_eq!(rt.block_on(failing), Err(7));
    }
}
