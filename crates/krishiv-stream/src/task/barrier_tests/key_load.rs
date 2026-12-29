// SPDX-License-Identifier: Apache-2.0
//! Hot and wide keys reach the ack of the barrier that closed their epoch, once.

use super::*;
use crate::key_load::KeyLoad;
use crate::operator::PrefetchStep;

/// Counts rows; its report is ready only once `emit` ran for the barrier.
struct Counting;

#[derive(Default)]
struct State {
    rows: u64,
    ready: Vec<KeyLoad>,
}

impl StreamStateOp for Counting {
    fn schema(&self) -> arrow_schema::SchemaRef {
        schema()
    }

    fn local_state<'a>(&'a self, _ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async { Ok(Box::new(State::default()) as LocalState) })
    }

    fn prefetch<'a>(
        &'a self,
        _input: u32,
        _batch: &'a Batch,
        _budget: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        Box::pin(async { Ok(PrefetchStep::Ready) })
    }

    fn process(
        &self,
        _input: u32,
        batch: &Batch,
        local: &mut LocalState,
    ) -> Result<OperatorOutput> {
        local.downcast_mut::<State>().unwrap().rows += values(batch).len() as u64;
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        Box::pin(async move {
            let state = local.downcast_mut::<State>().unwrap();
            if matches!(trigger, EmitTrigger::Barrier(_)) && state.rows > 0 {
                state.ready.push(load(std::mem::take(&mut state.rows)));
            }
            Ok(EmitStep::Done(None))
        })
    }

    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }

    fn take_key_load(&self, local: &mut LocalState) -> Vec<KeyLoad> {
        std::mem::take(&mut local.downcast_mut::<State>().unwrap().ready)
    }
}

fn load(rows: u64) -> KeyLoad {
    KeyLoad {
        operator: 7,
        rows,
        hot: Vec::new(),
        wide: Vec::new(),
    }
}

async fn reported_once(kind: BarrierKind) {
    let mut s = step(
        vec![Stage::Stateful(Arc::new(Counting))],
        WatermarkFrom::Record,
    );
    feed(&mut s, start(1, 0, 0)).await.unwrap();
    let sent = batch(5);
    let rows = values(&sent).len() as u64;
    feed(&mut s, StreamFrame::Data(sent)).await.unwrap();
    // A watermark makes the operator emit too, but closes no epoch.
    feed(&mut s, watermark(3)).await.unwrap();
    feed(&mut s, barrier(1, kind)).await.unwrap();
    assert_eq!(s.take_ack().unwrap().key_load, vec![load(rows)]);

    feed(&mut s, start(2, 0, 0)).await.unwrap();
    feed(&mut s, barrier(2, kind)).await.unwrap();
    assert_eq!(s.take_ack().unwrap().key_load, vec![]);
}

#[tokio::test]
async fn a_checkpoint_barrier_acks_the_load_once() {
    reported_once(BarrierKind::Checkpoint).await;
}

#[tokio::test]
async fn an_epoch_only_barrier_acks_the_load_once() {
    reported_once(BarrierKind::EpochOnly).await;
}
