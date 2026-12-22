// SPDX-License-Identifier: Apache-2.0
//! Drives one partition of a text format's schema inference: CPU work on the
//! blocking pool, reads on the caller's task.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;

use crate::error::{FormatError, FormatResult, internal};
use crate::io::{FileRef, IoContext};

/// A partition whose type inference runs from the bytes it holds until it
/// needs more.
pub(crate) trait InferPartition: Send + Sized + 'static {
    /// What every partition reads, owned so it can cross threads.
    type Shared: Send + Sync + 'static;

    /// Infers until the reader needs bytes or memory, or the partition is
    /// done.
    fn run(&mut self, shared: &Self::Shared) -> FormatResult<Run>;

    /// The bytes of `range`, which the last [`Self::run`] asked for.
    fn push(&mut self, range: &Range<u64>, bytes: &Bytes) -> FormatResult<()>;

    /// Bytes the split's reader holds (a chunk, or what one compressed chunk
    /// inflated to), with the room reserved for a line.
    fn buffered_bytes(&self) -> usize;
}

/// Where a partition's inference stopped.
#[derive(Debug)]
pub(crate) enum Run {
    /// It needs the bytes of this range of the file, which
    /// [`InferPartition::push`] hands over.
    Read(FileRef, Range<u64>),
    /// It holds a line whose text needs more memory than is reserved:
    /// [`InferPartition::buffered_bytes`] is reserved, then it runs again.
    Reserve,
    /// The partition is inferred.
    Done,
}

/// Runs `part` to its end. The records are inferred on the blocking pool of
/// the caller's runtime (statements run on the compute runtime, whose pool is
/// sized to the cores), one hop per chunk read, so partitions infer in
/// parallel; never on the I/O runtime, whose bounded blocking threads serve
/// every query's local reads. A hop also pushes the chunk, because a
/// compressed chunk is inflated as it is pushed. Without a runtime it runs on
/// the caller's task. The bytes the reader holds after a push are reserved
/// from the query's pool, waiting for memory, so partitions in flight stay
/// within the limit once they are reserved. The reservation follows the push
/// (the inflated size is known only after it), so each partition in flight can
/// hold one chunk's inflated bytes that the pool has not yet admitted; with
/// partitions inferred together the unreserved overshoot is at most one chunk
/// per lane (a lane per core), an accepted bound that is not checked up front. A
/// dropped future leaves at most the chunk being inferred to finish. A line's
/// text is reserved before it is built ([`Run::Reserve`]).
pub(crate) async fn infer_partition<P: InferPartition>(
    io: &IoContext,
    shared: &Arc<P::Shared>,
    mut part: P,
) -> FormatResult<P> {
    let rt = tokio::runtime::Handle::try_current().ok();
    let mut held = io.reservation();
    let mut chunk = None;
    loop {
        let (peak, next) = match &rt {
            Some(rt) => {
                let shared = Arc::clone(shared);
                let (back, stepped) = rt
                    .spawn_blocking(move || {
                        let stepped = step(&mut part, &shared, chunk);
                        (part, stepped)
                    })
                    .await
                    .map_err(|e| {
                        FormatError::Other(internal(format!("schema inference failed: {e}")))
                    })?;
                part = back;
                stepped?
            }
            None => step(&mut part, shared, chunk)?,
        };
        if let Some(bytes) = peak {
            io.resize_reservation(&mut held, bytes).await?;
        }
        let (file, need) = match next {
            Run::Done => return Ok(part),
            Run::Reserve => {
                chunk = None;
                continue;
            }
            Run::Read(file, need) => (file, need),
        };
        let got = io.get_ranges(&file, std::slice::from_ref(&need)).await?;
        let bytes = got
            .into_iter()
            .next()
            .ok_or_else(|| FormatError::Other(internal("no bytes for a range")))?;
        chunk = Some((need, bytes));
    }
}

/// What the reader holds after a chunk was pushed or when it asks for
/// memory (`None` otherwise), and where the run stopped.
type Stepped = (Option<usize>, Run);

/// Pushes `chunk`, if one was read, and infers up to the next read.
fn step<P: InferPartition>(
    part: &mut P,
    shared: &P::Shared,
    chunk: Option<(Range<u64>, Bytes)>,
) -> FormatResult<Stepped> {
    let pushed = match chunk {
        Some((range, bytes)) => {
            part.push(&range, &bytes)?;
            true
        }
        None => false,
    };
    let run = part.run(shared)?;
    let peak = (pushed || matches!(run, Run::Reserve)).then(|| part.buffered_bytes());
    Ok((peak, run))
}
