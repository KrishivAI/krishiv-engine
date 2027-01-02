// SPDX-License-Identifier: Apache-2.0
//! The frames that wait in a batch task, over an operator whose caller does nothing.

use arrow_array::builder::{ListBuilder, MapBuilder, StringViewBuilder};
use arrow_array::{ArrayRef, Int64Array, StringArray};
use arrow_schema::DataType as ArrowType;
use krishiv_stream::stateful::{Call, CallStep, KeyedStateServer};

use super::*;

/// A caller that is never asked for more than the start.
struct Idle;

impl ProcessorCaller for Idle {
    fn open<'a>(
        &'a mut self,
        _: &'a ProcessorSpec,
        _: &'a mut KeyedStateServer,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn start(&mut self, _: Call) -> Result<()> {
        Ok(())
    }

    fn step<'a>(&'a mut self, _: &'a mut KeyedStateServer) -> BoxFuture<'a, Result<CallStep>> {
        Box::pin(async { Ok(CallStep::Done) })
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", ArrowType::Int64, true),
        Field::new("v", ArrowType::Utf8, true),
    ]))
}

/// An epoch whose query may use `limit` bytes.
fn epoch(limit: usize) -> Epoch {
    let types = vec![DataType::Long];
    let state = StatefulOperator::state_name(&types).unwrap();
    let layout = OperatorLayout::assign([state.as_str()], &BTreeMap::new(), &mut 0).unwrap();
    let operator = StatefulOperator::new(StatefulOperatorSpec {
        operator: StateOperatorId(0),
        layout,
        processor: ProcessorSpec {
            kind: ProcessorKind::TransformWithState(TimeMode::None),
            event_time_ttl: false,
            output_mode: OutputMode::Append,
            key_fields: vec![Field::new("k", ArrowType::Int64, true)].into(),
            input_schema: schema(),
            output_schema: schema(),
            initial_state_schema: None,
        },
        initial_state_key_ordinals: Vec::new(),
        key_ordinals: vec![0],
        key_types: types,
        event_time: None,
        backend: Arc::new(MemoryBackend::new()),
        restore: None,
        callers: Arc::new(|| Ok(Box::new(Idle) as Box<dyn ProcessorCaller>)),
        max_rows_per_call: MAX_ROWS_PER_CALL,
    })
    .unwrap();
    let exec = krishiv_exec::testing::limited_task_context(limit).unwrap();
    Epoch {
        operator,
        input: schema(),
        initial: None,
        keys: 1,
        now: 0,
        held: exec.consumer().reservation(),
        exec,
        local: None,
        waiting: [Waiting::default(), Waiting::default()],
    }
}

/// One row with a text of `len` bytes.
fn frame(len: usize) -> RecordBatch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1])),
        Arc::new(StringArray::from(vec!["x".repeat(len)])),
    ];
    RecordBatch::try_new(schema(), columns).unwrap()
}

#[tokio::test]
async fn a_waiting_frame_is_charged_until_the_operator_takes_it() {
    let mut epoch = epoch(64 << 20);
    epoch.take(0, frame(1_000)).await.unwrap();
    epoch.take(0, frame(1_000)).await.unwrap();
    let held = epoch.held.size();
    assert!((2_000..4_000).contains(&held), "{held}");
    assert_eq!(held, epoch.waiting(0).bytes);
    epoch.flush(0).unwrap();
    assert_eq!(epoch.held.size(), 0);
    assert_eq!(epoch.waiting(0).bytes, 0);
}

#[tokio::test]
async fn many_bytes_end_the_wait_before_many_rows_do() {
    let mut epoch = epoch(256 << 20);
    epoch.take(0, frame(JOINED_BYTES / 2)).await.unwrap();
    assert_eq!(epoch.waiting(0).rows, 1);
    epoch.take(0, frame(JOINED_BYTES / 2)).await.unwrap();
    assert_eq!(epoch.waiting(0).rows, 0);
    assert_eq!(epoch.held.size(), 0);
}

#[tokio::test]
async fn frames_that_wait_cannot_pass_the_querys_memory() {
    let mut epoch = epoch(4 << 20);
    let mut taken = 0;
    let error = loop {
        // Far fewer than the rows or bytes at which the frames are joined.
        assert!(taken < 12, "{taken} MiB wait in 4 MiB");
        match epoch.take(0, frame(1 << 20)).await {
            Ok(()) => taken += 1,
            Err(error) => break error,
        }
    };
    assert_eq!(
        error.error_class(),
        krishiv_common::error::ErrorClass::UnableToAcquireMemory,
        "{error}"
    );
}

/// A frame is a slice of its input batch. One row of each of many large batches must not keep them all.
#[tokio::test]
async fn a_small_slice_does_not_keep_its_batch() {
    let mut epoch = epoch(4 << 20);
    for _ in 0..64 {
        let rows = 1 << 17;
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1; rows])),
            Arc::new(StringArray::from(vec!["x"; rows])),
        ];
        let batch = RecordBatch::try_new(schema(), columns).unwrap();
        epoch.take(0, batch.slice(7, 1)).await.unwrap();
    }
    assert_eq!(epoch.waiting(0).rows, 64);
    let kept: usize = epoch
        .waiting(0)
        .frames
        .iter()
        .map(RecordBatch::get_array_memory_size)
        .sum();
    assert!(kept < 1 << 20, "{kept} bytes wait");
    assert_eq!(epoch.held.size(), kept);
}

/// A slice is charged before it is copied, with all that the copy takes: twice its rows and an index of them. A query
/// with room for the rows alone is refused.
#[tokio::test]
async fn a_slice_is_charged_before_it_is_copied() {
    let rows = 1 << 12;
    let text = "x".repeat(101);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1; rows])),
        Arc::new(StringArray::from(vec![text.as_str(); rows])),
    ];
    let slice = (RecordBatch::try_new(schema(), columns).unwrap()).slice(7, 1001);
    let peak = 2 * frame_bytes(&slice) + 4 * 1001;

    let mut roomy = epoch(2 * peak);
    roomy.take(0, slice.clone()).await.unwrap();
    assert_eq!(roomy.held.size(), roomy.waiting(0).bytes);
    assert!(roomy.held.size() < peak, "only the copy stays charged");

    let mut epoch = epoch(peak * 3 / 4);
    let error = epoch.take(0, slice).await.unwrap_err();
    assert_eq!(
        error.error_class(),
        krishiv_common::error::ErrorClass::UnableToAcquireMemory,
        "{error}"
    );
    assert!(
        error.to_string().contains(&peak.to_string()),
        "{peak}: {error}"
    );
    assert_eq!(epoch.held.size(), 0);
}

/// A row of a batch whose lists and maps are large takes the bytes of its own values, so it fits a query that has no
/// room for the whole columns.
#[tokio::test]
async fn a_slice_is_charged_its_own_list_and_map_values() {
    let rows = 1 << 12;
    let text = "x".repeat(100);
    let mut lists = ListBuilder::new(StringViewBuilder::new());
    let mut maps = MapBuilder::new(None, StringViewBuilder::new(), StringViewBuilder::new());
    for _ in 0..rows {
        lists.append_value([Some(text.as_str()); 4]);
        maps.keys().append_value("key");
        maps.values().append_value(&text);
        maps.append(true).unwrap();
    }
    let columns: [(&str, ArrayRef); 2] = [
        ("list", Arc::new(lists.finish())),
        ("map", Arc::new(maps.finish())),
    ];
    let whole = RecordBatch::try_from_iter(columns).unwrap();
    let slice = whole.slice(7, 2);
    assert!(frame_bytes(&whole) > 1 << 20);
    assert!((1_000..2_000).contains(&frame_bytes(&slice)));

    let mut epoch = epoch(256 << 10);
    epoch.take(0, slice).await.unwrap();
    assert_eq!(epoch.waiting(0).rows, 2);
    assert!(epoch.held.size() < 16 << 10, "{}", epoch.held.size());
}

#[test]
fn rows_without_a_column_keep_their_count() {
    let none: SchemaRef = Arc::new(Schema::empty());
    let options = RecordBatchOptions::new().with_row_count(Some(3));
    let frame = RecordBatch::try_new_with_options(Arc::clone(&none), vec![], &options).unwrap();
    for frames in [vec![frame.clone()], vec![frame.clone(), frame]] {
        let rows = joined_frames(&frames).unwrap();
        let rows = stored(&rows, &none, 0).unwrap();
        assert_eq!(rows.num_rows(), 3 * frames.len());
    }
}
