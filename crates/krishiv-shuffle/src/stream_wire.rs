// SPDX-License-Identifier: Apache-2.0
//! The wire form of a stream channel's messages (0.4 S0 §1.4): the bytes
//! the distributed [`StreamChannel`](krishiv_exec::exchange::stream::StreamChannel)
//! moves over any transport (turmoil TCP in krishiv-sim, Arrow Flight
//! `DoExchange` in a cluster). Internal: no stability promise (ADR 0026).
//!
//! A message is a short `meta` (Flight's `app_metadata`) and a `body` (Flight's
//! data body), empty for every kind but `Data`. `meta` starts with
//! `[frame_version: u8, kind: u8]`, then the kind's fields, little-endian:
//!
//! | Kind | Direction | Fields after the two bytes | Body |
//! |---|---|---|---|
//! | 1 `Data` | forward | weights `u8` (0 constant, 1 column); constant weight `i64` (0 for a column); CRC32C `u32` of the body; credit charged `u64`; excess `u64` (an oversized row's bytes past the credit) | Arrow IPC stream of one batch; a weight column is its last column, [`WEIGHT_COLUMN`] |
//! | 2 `Barrier` | forward | epoch `u64`, kind `u8` (0 epoch only, 1 checkpoint) | empty |
//! | 3 `Watermark` | forward | event time `i64` (µs), state `u8` (0 active, 1 paused, 2 idle) | empty |
//! | 4 `EpochStart` | forward | epoch `u64`, batch timestamp `i64`, late-events watermark `i64`, eviction watermark `i64` | empty |
//! | 5 `End` | forward | none | empty |
//! | 16 `Credit` | reverse | granted bytes `u64`; frames of the sender seen `u64`; empty `u8` (1: the input's queue was empty and the input unblocked, so an oversized row may follow if the sender sent no frame past those seen) | empty |
//! | 32 `Hello` | both | none (`frame_version` is the side's highest) | empty |
//!
//! Each side opens with `Hello`; both then use [`negotiate`]'s version (the
//! min of the two highest). An unknown kind or a version this side cannot
//! read fails the epoch. A batch's scan split is not sent: rows that cross
//! an exchange no longer belong to one split (as after `Batch::concat`).
//!
//! When unaligned checkpoints (T014) store in-flight frames this becomes an
//! on-disk format (N reads N−1, ADR 0026).

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema};
use krishiv_exec::exchange::stream::{
    BarrierFrame, BarrierKind, FRAME_VERSION, InputState, StreamFrame, WatermarkFrame,
};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochContext, EpochId, WatermarkView};

use crate::frame::{FrameError, batch_body, body_batch, crc32c};

/// The name of the weight column appended to a weighted `Data` body.
pub const WEIGHT_COLUMN: &str = "__krishiv_weight";

const KIND_DATA: u8 = 1;
const KIND_BARRIER: u8 = 2;
const KIND_WATERMARK: u8 = 3;
const KIND_EPOCH_START: u8 = 4;
const KIND_END: u8 = 5;
const KIND_CREDIT: u8 = 16;
const KIND_HELLO: u8 = 32;

/// One message of a stream channel, as sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireMessage {
    /// `[frame_version, kind, fields...]` (Flight `app_metadata`).
    pub meta: Vec<u8>,
    /// The `Data` body; empty for every other kind.
    pub body: Vec<u8>,
}

/// A decoded message.
#[derive(Debug, Clone)]
pub enum WireEvent {
    /// A `Data` frame and the credit its sender charged for it.
    Data {
        /// The rows.
        batch: Batch,
        /// Credit bytes spent.
        charge: u64,
        /// Bytes past the credit (an oversized row sent alone); 0 otherwise.
        excess: u64,
    },
    /// A control frame (every kind but `Data`), sender to receiver.
    Frame(StreamFrame),
    /// A grant, receiver to sender.
    Credit {
        /// New credit in bytes.
        bytes: u64,
        /// Frames of the sender the receiver had queued.
        seen: u64,
        /// The queue was empty and the input unblocked.
        empty: bool,
    },
    /// The peer's highest frame version.
    Hello(u8),
}

/// The version both sides use: the min of the two highest, or
/// [`FrameError::Version`] when it is one this side cannot read.
///
/// # Errors
/// See above.
pub fn negotiate(peer_highest: u8) -> Result<u8, FrameError> {
    let v = peer_highest.min(FRAME_VERSION);
    if v == FRAME_VERSION {
        Ok(v)
    } else {
        Err(FrameError::Version(u16::from(peer_highest)))
    }
}

/// This side's `Hello`.
#[must_use]
pub fn hello() -> WireMessage {
    control(vec![FRAME_VERSION, KIND_HELLO])
}

/// A grant of `bytes` of credit made after `seen` frames of the sender,
/// `empty` when the input's queue was empty and the input unblocked.
#[must_use]
pub fn credit(bytes: u64, seen: u64, empty: bool) -> WireMessage {
    let mut meta = vec![FRAME_VERSION, KIND_CREDIT];
    meta.extend_from_slice(&bytes.to_le_bytes());
    meta.extend_from_slice(&seen.to_le_bytes());
    meta.push(u8::from(empty));
    control(meta)
}

fn control(meta: Vec<u8>) -> WireMessage {
    WireMessage {
        meta,
        body: Vec::new(),
    }
}

/// `frame` as a message; a `Data` frame charged nothing (a remote sender
/// uses [`encode_data`]).
///
/// # Errors
/// [`FrameError::Body`] when Arrow IPC cannot encode a `Data` batch.
pub fn encode(frame: &StreamFrame) -> Result<WireMessage, FrameError> {
    Ok(match frame {
        StreamFrame::Data(batch) => encode_data(batch, 0, 0)?,
        StreamFrame::Barrier(b) => {
            let mut meta = vec![FRAME_VERSION, KIND_BARRIER];
            meta.extend_from_slice(&b.epoch.0.to_le_bytes());
            meta.push(match b.kind {
                BarrierKind::EpochOnly => 0,
                BarrierKind::Checkpoint => 1,
            });
            control(meta)
        }
        StreamFrame::Watermark(w) => {
            let mut meta = vec![FRAME_VERSION, KIND_WATERMARK];
            meta.extend_from_slice(&w.event_time_us.to_le_bytes());
            meta.push(match w.state {
                InputState::Active => 0,
                InputState::Paused => 1,
                InputState::Idle => 2,
            });
            control(meta)
        }
        StreamFrame::EpochStart(ctx) => {
            let mut meta = vec![FRAME_VERSION, KIND_EPOCH_START];
            meta.extend_from_slice(&ctx.epoch.0.to_le_bytes());
            for v in [
                ctx.batch_timestamp_us,
                ctx.watermark.for_late_events_us,
                ctx.watermark.for_eviction_us,
            ] {
                meta.extend_from_slice(&v.to_le_bytes());
            }
            control(meta)
        }
        StreamFrame::End => control(vec![FRAME_VERSION, KIND_END]),
    })
}

/// A `Data` message of `batch` charged `charge` bytes of credit and `excess`
/// bytes past it.
///
/// # Errors
/// [`FrameError::Body`] when Arrow IPC cannot encode the batch.
pub fn encode_data(batch: &Batch, charge: u64, excess: u64) -> Result<WireMessage, FrameError> {
    Ok(DataBody::new(batch)?.charged(charge, excess))
}

/// The encoded body of a `Data` message before its charge is set: a remote
/// sender charges a frame the length of its body.
#[derive(Debug)]
pub struct DataBody {
    flag: u8,
    constant: i64,
    body: Vec<u8>,
}

impl DataBody {
    /// `batch` encoded.
    ///
    /// # Errors
    /// [`FrameError::Body`] when Arrow IPC cannot encode the batch.
    pub fn new(batch: &Batch) -> Result<Self, FrameError> {
        let data = batch.data();
        let (flag, constant, rb) = match batch.weights() {
            Weights::Const(w) => (0_u8, *w, data.clone()),
            Weights::Column(col) => {
                let mut fields: Vec<_> = data.schema().fields().iter().cloned().collect();
                fields.push(Arc::new(Field::new(WEIGHT_COLUMN, DataType::Int64, false)));
                let mut columns: Vec<ArrayRef> = data.columns().to_vec();
                columns.push(Arc::new(col.clone()));
                let schema = Arc::new(Schema::new_with_metadata(
                    fields,
                    data.schema().metadata().clone(),
                ));
                let opts = RecordBatchOptions::new().with_row_count(Some(data.num_rows()));
                let rb = RecordBatch::try_new_with_options(schema, columns, &opts)
                    .map_err(|e| FrameError::Body(e.to_string()))?;
                (1, 0, rb)
            }
        };
        Ok(Self {
            flag,
            constant,
            body: batch_body(&rb)?,
        })
    }

    /// The body's length in bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.body.len()
    }

    /// Whether the body is empty (it never is: Arrow IPC writes a schema).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.body.is_empty()
    }

    /// The message, charged `charge` bytes of credit and `excess` past it.
    #[must_use]
    pub fn charged(self, charge: u64, excess: u64) -> WireMessage {
        let mut meta = vec![FRAME_VERSION, KIND_DATA, self.flag];
        meta.extend_from_slice(&self.constant.to_le_bytes());
        meta.extend_from_slice(&crc32c(&self.body).to_le_bytes());
        meta.extend_from_slice(&charge.to_le_bytes());
        meta.extend_from_slice(&excess.to_le_bytes());
        WireMessage {
            meta,
            body: self.body,
        }
    }
}

/// The event of a message sent at frame version `version` (from [`negotiate`];
/// a `Hello` is read at any version).
///
/// # Errors
/// [`FrameError::Version`] for another version, [`FrameError::Kind`] for an
/// unknown kind, [`FrameError::Truncated`] / [`FrameError::Body`] for
/// malformed fields or body, [`FrameError::Checksum`] for a damaged body.
pub fn decode(version: u8, msg: &WireMessage) -> Result<WireEvent, FrameError> {
    let mut r = Fields::new(&msg.meta);
    let v = r.u8()?;
    let kind = r.u8()?;
    if kind == KIND_HELLO {
        r.done(&msg.body)?;
        return Ok(WireEvent::Hello(v));
    }
    if v != version {
        return Err(FrameError::Version(u16::from(v)));
    }
    let event = match kind {
        KIND_DATA => {
            let flag = r.u8()?;
            let constant = r.i64()?;
            let crc = r.u32()?;
            let charge = r.u64()?;
            let excess = r.u64()?;
            r.end()?;
            if crc32c(&msg.body) != crc {
                return Err(FrameError::Checksum);
            }
            WireEvent::Data {
                batch: decode_data(flag, constant, &msg.body)?,
                charge,
                excess,
            }
        }
        KIND_BARRIER => {
            let epoch = EpochId(r.u64()?);
            let kind = match r.u8()? {
                0 => BarrierKind::EpochOnly,
                1 => BarrierKind::Checkpoint,
                k => return Err(FrameError::Body(format!("barrier kind {k}"))),
            };
            r.done(&msg.body)?;
            WireEvent::Frame(StreamFrame::Barrier(BarrierFrame { epoch, kind }))
        }
        KIND_WATERMARK => {
            let event_time_us = r.i64()?;
            let state = match r.u8()? {
                0 => InputState::Active,
                1 => InputState::Paused,
                2 => InputState::Idle,
                s => return Err(FrameError::Body(format!("input state {s}"))),
            };
            r.done(&msg.body)?;
            WireEvent::Frame(StreamFrame::Watermark(WatermarkFrame {
                event_time_us,
                state,
            }))
        }
        KIND_EPOCH_START => {
            let epoch = EpochId(r.u64()?);
            let batch_timestamp_us = r.i64()?;
            let for_late_events_us = r.i64()?;
            let for_eviction_us = r.i64()?;
            r.done(&msg.body)?;
            WireEvent::Frame(StreamFrame::EpochStart(Arc::new(EpochContext {
                epoch,
                batch_timestamp_us,
                watermark: WatermarkView {
                    for_late_events_us,
                    for_eviction_us,
                },
            })))
        }
        KIND_END => {
            r.done(&msg.body)?;
            WireEvent::Frame(StreamFrame::End)
        }
        KIND_CREDIT => {
            let bytes = r.u64()?;
            let seen = r.u64()?;
            let empty = match r.u8()? {
                0 => false,
                1 => true,
                e => return Err(FrameError::Body(format!("credit empty flag {e}"))),
            };
            r.done(&msg.body)?;
            WireEvent::Credit { bytes, seen, empty }
        }
        k => return Err(FrameError::Kind(k)),
    };
    Ok(event)
}

fn decode_data(flag: u8, constant: i64, body: &[u8]) -> Result<Batch, FrameError> {
    let rb = body_batch(body)?;
    let (data, weights) = match flag {
        0 => (rb, Weights::Const(constant)),
        1 => {
            let last = rb
                .num_columns()
                .checked_sub(1)
                .filter(|&i| rb.schema().field(i).name() == WEIGHT_COLUMN)
                .ok_or_else(|| FrameError::Body("no weight column".to_owned()))?;
            let weights = rb
                .column(last)
                .as_any()
                .downcast_ref::<Int64Array>()
                .filter(|a| a.null_count() == 0)
                .cloned()
                .ok_or_else(|| {
                    FrameError::Body("the weight column is not BIGINT NOT NULL".to_owned())
                })?;
            let keep: Vec<usize> = (0..last).collect();
            let data = rb
                .project(&keep)
                .map_err(|e| FrameError::Body(e.to_string()))?;
            (data, Weights::Column(weights))
        }
        f => return Err(FrameError::Body(format!("weights flag {f}"))),
    };
    Batch::with_weights(data, weights).map_err(|e| FrameError::Body(e.to_string()))
}

/// A little-endian reader over a message's `meta`.
struct Fields<'a> {
    buf: &'a [u8],
    at: usize,
}

impl<'a> Fields<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, at: 0 }
    }

    fn take<const N: usize>(&mut self) -> Result<[u8; N], FrameError> {
        let bytes = self
            .buf
            .get(self.at..self.at + N)
            .ok_or(FrameError::Truncated(self.buf.len()))?;
        self.at += N;
        let mut out = [0_u8; N];
        out.copy_from_slice(bytes);
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, FrameError> {
        Ok(self.take::<1>()?[0])
    }

    fn u32(&mut self) -> Result<u32, FrameError> {
        Ok(u32::from_le_bytes(self.take()?))
    }

    fn u64(&mut self) -> Result<u64, FrameError> {
        Ok(u64::from_le_bytes(self.take()?))
    }

    fn i64(&mut self) -> Result<i64, FrameError> {
        Ok(i64::from_le_bytes(self.take()?))
    }

    /// No bytes left in `meta`.
    fn end(&self) -> Result<(), FrameError> {
        if self.at == self.buf.len() {
            Ok(())
        } else {
            Err(FrameError::Body(format!(
                "{} bytes after the fields",
                self.buf.len() - self.at
            )))
        }
    }

    /// No bytes left in `meta` and an empty body (every kind but `Data`).
    fn done(&self, body: &[u8]) -> Result<(), FrameError> {
        self.end()?;
        if body.is_empty() {
            Ok(())
        } else {
            Err(FrameError::Body(format!(
                "a body of {} bytes on a control message",
                body.len()
            )))
        }
    }
}

#[cfg(test)]
mod tests;
