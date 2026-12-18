// SPDX-License-Identifier: Apache-2.0
//! Round trips and refusals of the stream wire form.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, RecordBatchOptions, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_exec::exchange::stream::{
    BarrierFrame, BarrierKind, FRAME_VERSION, InputState, StreamFrame, WatermarkFrame,
};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochContext, EpochId, WatermarkView};

use super::{WireEvent, WireMessage, credit, decode, encode, encode_data, hello, negotiate};
use crate::frame::FrameError;

fn rows() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
        ],
    )
    .unwrap()
}

fn frame_of(msg: &WireMessage) -> StreamFrame {
    match decode(FRAME_VERSION, msg).unwrap() {
        WireEvent::Frame(f) => f,
        WireEvent::Data { batch, .. } => StreamFrame::Data(batch),
        other => panic!("not a frame: {other:?}"),
    }
}

fn round_trip(frame: &StreamFrame) -> StreamFrame {
    frame_of(&encode(frame).unwrap())
}

#[test]
fn data_round_trips_with_each_weight_form() {
    for batch in [
        Batch::new(rows()),
        Batch::with_weights(rows(), Weights::Const(-1)).unwrap(),
        Batch::with_weights(rows(), Weights::Column(Int64Array::from(vec![1, -1, 2]))).unwrap(),
    ] {
        let StreamFrame::Data(got) = round_trip(&StreamFrame::Data(batch.clone())) else {
            panic!("not data");
        };
        assert_eq!(got, batch);
        assert_eq!(
            got.schema(),
            batch.schema(),
            "the weight column is stripped"
        );
    }
}

#[test]
fn a_batch_with_no_columns_keeps_its_rows_and_weights() {
    let opts = RecordBatchOptions::new().with_row_count(Some(2));
    let empty =
        RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &opts).unwrap();
    let batch = Batch::with_weights(empty, Weights::Column(Int64Array::from(vec![3, -3]))).unwrap();
    let StreamFrame::Data(got) = round_trip(&StreamFrame::Data(batch.clone())) else {
        panic!("not data");
    };
    assert_eq!(got.num_rows(), 2);
    assert_eq!(got, batch);
}

#[test]
fn the_split_is_not_sent() {
    let batch = Batch::new(rows()).with_split(Some(7));
    let StreamFrame::Data(got) = round_trip(&StreamFrame::Data(batch)) else {
        panic!("not data");
    };
    assert_eq!(got.split(), None);
}

#[test]
fn control_frames_round_trip() {
    for kind in [BarrierKind::EpochOnly, BarrierKind::Checkpoint] {
        let b = BarrierFrame {
            epoch: EpochId(u64::MAX - 1),
            kind,
        };
        assert!(
            matches!(round_trip(&StreamFrame::Barrier(b)), StreamFrame::Barrier(got) if got == b)
        );
    }
    for state in [InputState::Active, InputState::Paused, InputState::Idle] {
        let w = WatermarkFrame {
            event_time_us: -1_000,
            state,
        };
        assert!(
            matches!(round_trip(&StreamFrame::Watermark(w)), StreamFrame::Watermark(got) if got == w)
        );
    }
    let ctx = EpochContext {
        epoch: EpochId(9),
        batch_timestamp_us: 1_700_000_000_000_000,
        watermark: WatermarkView {
            for_late_events_us: -5_000,
            for_eviction_us: 4_000,
        },
    };
    let StreamFrame::EpochStart(got) = round_trip(&StreamFrame::EpochStart(Arc::new(ctx.clone())))
    else {
        panic!("not epoch start");
    };
    assert_eq!(*got, ctx);
    assert!(matches!(round_trip(&StreamFrame::End), StreamFrame::End));
    for msg in [encode(&StreamFrame::End).unwrap(), credit(1, 0, false)] {
        assert!(msg.body.is_empty());
    }
}

#[test]
fn credit_and_hello() {
    assert!(matches!(
        decode(FRAME_VERSION, &credit(u64::MAX, 7, true)).unwrap(),
        WireEvent::Credit {
            bytes: u64::MAX,
            seen: 7,
            empty: true
        }
    ));
    assert!(matches!(
        decode(FRAME_VERSION, &credit(5, 0, false)).unwrap(),
        WireEvent::Credit {
            bytes: 5,
            seen: 0,
            empty: false
        }
    ));
    let mut bad = credit(5, 0, false);
    *bad.meta.last_mut().unwrap() = 2;
    assert!(decode(FRAME_VERSION, &bad).is_err());
    assert!(matches!(
        decode(FRAME_VERSION, &hello()).unwrap(),
        WireEvent::Hello(FRAME_VERSION)
    ));
    // A Hello from a newer peer still decodes; the version is then negotiated down.
    let newer = WireMessage {
        meta: vec![FRAME_VERSION + 1, 32],
        body: vec![],
    };
    assert!(
        matches!(decode(FRAME_VERSION, &newer).unwrap(), WireEvent::Hello(v) if v == FRAME_VERSION + 1)
    );
    assert_eq!(negotiate(FRAME_VERSION + 1), Ok(FRAME_VERSION));
    assert_eq!(negotiate(FRAME_VERSION), Ok(FRAME_VERSION));
    assert_eq!(negotiate(0), Err(FrameError::Version(0)));
}

#[test]
fn malformed_messages_are_refused() {
    let mut other_version = encode(&StreamFrame::End).unwrap();
    other_version.meta[0] = FRAME_VERSION + 1;
    assert_eq!(
        decode(FRAME_VERSION, &other_version).unwrap_err(),
        FrameError::Version(u16::from(FRAME_VERSION + 1))
    );

    let unknown = WireMessage {
        meta: vec![FRAME_VERSION, 99],
        body: vec![],
    };
    assert_eq!(
        decode(FRAME_VERSION, &unknown).unwrap_err(),
        FrameError::Kind(99)
    );

    for meta in [vec![], vec![FRAME_VERSION], vec![FRAME_VERSION, 2, 0, 0]] {
        let msg = WireMessage { meta, body: vec![] };
        assert!(matches!(
            decode(FRAME_VERSION, &msg).unwrap_err(),
            FrameError::Truncated(_)
        ));
    }

    let mut trailing = encode(&StreamFrame::End).unwrap();
    trailing.meta.push(0);
    assert!(matches!(
        decode(FRAME_VERSION, &trailing).unwrap_err(),
        FrameError::Body(_)
    ));

    let mut body_on_control = encode(&StreamFrame::End).unwrap();
    body_on_control.body.push(1);
    assert!(matches!(
        decode(FRAME_VERSION, &body_on_control).unwrap_err(),
        FrameError::Body(_)
    ));

    let mut bad_barrier = encode(&StreamFrame::Barrier(BarrierFrame {
        epoch: EpochId(1),
        kind: BarrierKind::EpochOnly,
    }))
    .unwrap();
    *bad_barrier.meta.last_mut().unwrap() = 7;
    assert!(matches!(
        decode(FRAME_VERSION, &bad_barrier).unwrap_err(),
        FrameError::Body(_)
    ));

    let mut bad_state = encode(&StreamFrame::Watermark(WatermarkFrame {
        event_time_us: 0,
        state: InputState::Idle,
    }))
    .unwrap();
    *bad_state.meta.last_mut().unwrap() = 3;
    assert!(matches!(
        decode(FRAME_VERSION, &bad_state).unwrap_err(),
        FrameError::Body(_)
    ));
}

#[test]
fn damaged_data_is_refused() {
    let msg = encode(&StreamFrame::Data(Batch::new(rows()))).unwrap();

    let mut flipped = msg.clone();
    let mid = flipped.body.len() / 2;
    flipped.body[mid] ^= 0xff;
    assert_eq!(
        decode(FRAME_VERSION, &flipped).unwrap_err(),
        FrameError::Checksum
    );

    let mut bad_flag = msg.clone();
    bad_flag.meta[2] = 2;
    assert!(matches!(
        decode(FRAME_VERSION, &bad_flag).unwrap_err(),
        FrameError::Body(_)
    ));

    // A column-weights flag over a body with no weight column.
    let mut no_weights = msg;
    no_weights.meta[2] = 1;
    assert!(matches!(
        decode(FRAME_VERSION, &no_weights).unwrap_err(),
        FrameError::Body(_)
    ));
}

#[test]
fn a_nullable_or_mistyped_weight_column_is_refused() {
    use crate::frame::{batch_body, crc32c};
    for weights in [
        Arc::new(Int64Array::from(vec![Some(1), None, Some(1)])) as arrow_array::ArrayRef,
        Arc::new(StringArray::from(vec!["1", "1", "1"])),
    ] {
        let mut fields: Vec<_> = rows().schema().fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new(
            super::WEIGHT_COLUMN,
            weights.data_type().clone(),
            true,
        )));
        let mut cols = rows().columns().to_vec();
        cols.push(weights);
        let rb = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
        let body = batch_body(&rb).unwrap();
        let mut meta = vec![FRAME_VERSION, 1, 1];
        meta.extend_from_slice(&0_i64.to_le_bytes());
        meta.extend_from_slice(&crc32c(&body).to_le_bytes());
        meta.extend_from_slice(&[0; 16]);
        let err = decode(FRAME_VERSION, &WireMessage { meta, body }).unwrap_err();
        assert!(matches!(err, FrameError::Body(_)), "{err:?}");
    }
}

#[test]
fn data_carries_its_charge() {
    let msg = encode_data(&Batch::new(rows()), 300, 7).unwrap();
    match decode(FRAME_VERSION, &msg).unwrap() {
        WireEvent::Data {
            batch,
            charge,
            excess,
        } => {
            assert_eq!((charge, excess), (300, 7));
            assert_eq!(batch.data(), &rows());
        }
        other => panic!("not data: {other:?}"),
    }
    // A data message cut short of its charge fields.
    let mut short = msg;
    short.meta.truncate(short.meta.len() - 8);
    assert!(matches!(
        decode(FRAME_VERSION, &short).unwrap_err(),
        FrameError::Truncated(_)
    ));
}
