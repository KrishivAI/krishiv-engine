// SPDX-License-Identifier: Apache-2.0
//! The hash exchange between the tasks of a query in this process: what a task reads and where its
//! rows go, the checks on the edges the tasks name, and each task's end of them over one
//! [`LocalStreamChannel`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::stream::{
    AlignmentSpan, LocalStreamChannel, StreamExchangeReader, StreamExchangeWriter, StreamFrame,
};
use krishiv_exec::physical::StreamExchangePlan;
use krishiv_memory::Clock;
use krishiv_types::stream::{EdgeId, SourceId, TaskId};

use super::{ControlQueue, LocalTask, SinkOutput, internal};
use crate::context::StreamTaskContext;
use crate::task::{
    ContinuousSourceInput, EpochSourceInput, FrameInput, FrameOutput, SourceCut, TaskAligner,
};

/// What a task reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalInput {
    /// The splits the coordinator gives it, all of this source.
    Source(SourceId),
    /// The rows sent to it over these exchange edges; an operator sees an edge's position here as
    /// its input index. The task gets no control message, so it is one of
    /// [`LoopConfig::aligned_tasks`](crate::coordinator::run::LoopConfig::aligned_tasks).
    Edges(Vec<EdgeId>),
}

/// Where a task's rows go.
#[derive(Debug, Clone)]
pub enum LocalOutput {
    /// The query's sink.
    Sink,
    /// The tasks that read the plan's edge, each row to the owner of its key group.
    Exchange(Arc<StreamExchangePlan>),
}

/// The tasks at one end of an edge: all of one fragment, partitions `0..n`.
#[derive(Debug, Default)]
struct End(BTreeSet<TaskId>);

impl End {
    /// The fragment and its number of tasks; `None` unless the partitions are `0..n` of one.
    fn stage(&self) -> Option<(u32, u32)> {
        let fragment = self.0.first()?.fragment;
        let count = u32::try_from(self.0.len()).ok()?;
        let whole = (self.0.iter())
            .zip(0..)
            .all(|(task, partition)| (task.fragment, task.partition) == (fragment, partition));
        whole.then_some((fragment, count))
    }
}

/// How many tasks write and read each edge.
#[derive(Debug)]
pub(super) struct Edges(BTreeMap<EdgeId, (u32, u32)>);

impl Edges {
    /// The edges `tasks` name.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a task without input or with an edge twice, no task that writes to the
    /// sink, writers of an edge that route differently, or an edge whose ends are not each all
    /// tasks of one fragment, the reading fragment numbered after the writing one (so there is no
    /// cycle, which would wait for itself).
    pub(super) fn of(tasks: &[LocalTask]) -> Result<Self, KrishivError> {
        let mut ends: BTreeMap<EdgeId, (End, End)> = BTreeMap::new();
        let mut plans: BTreeMap<EdgeId, &StreamExchangePlan> = BTreeMap::new();
        let mut to_sink = false;
        for task in tasks {
            let id = task.ctx.task;
            if let LocalInput::Edges(edges) = &task.input {
                if edges.is_empty() {
                    return Err(internal(format!("streaming task {id:?} has no input")));
                }
                for edge in edges {
                    if !ends.entry(*edge).or_default().1.0.insert(id) {
                        return Err(internal(format!(
                            "streaming task {id:?} reads edge {} twice",
                            edge.0
                        )));
                    }
                }
            }
            match &task.output {
                LocalOutput::Sink => to_sink = true,
                LocalOutput::Exchange(plan) => {
                    ends.entry(plan.edge).or_default().0.0.insert(id);
                    let first = plans.entry(plan.edge).or_insert(plan);
                    if first.keys != plan.keys || first.schema != plan.schema {
                        return Err(internal(format!(
                            "the writers of edge {} route their rows differently",
                            plan.edge.0
                        )));
                    }
                }
            }
        }
        if !to_sink {
            return Err(internal("no streaming task writes to the sink".to_owned()));
        }
        ends.into_iter()
            .map(|(edge, (writers, readers))| match (writers.stage(), readers.stage()) {
                (Some((from, writers)), Some((to, readers))) if from < to => {
                    Ok((edge, (writers, readers)))
                }
                _ => Err(internal(format!(
                    "edge {} does not go from all tasks of a stage to all tasks of a later one: \
                     written by {:?}, read by {:?}",
                    edge.0, writers.0, readers.0
                ))),
            })
            .collect::<Result<_, _>>()
            .map(Self)
    }

    fn get(&self, edge: EdgeId) -> Result<(u32, u32), KrishivError> {
        (self.0.get(&edge).copied())
            .ok_or_else(|| internal(format!("the query has no edge {}", edge.0)))
    }

    /// The input of the task `ctx` over `edges`; what waits in it is charged to the task.
    pub(super) fn reader(
        &self,
        channel: &LocalStreamChannel,
        ctx: &StreamTaskContext,
        edges: &[EdgeId],
    ) -> Result<TaskInput, KrishivError> {
        let mut readers = Vec::with_capacity(edges.len());
        for edge in edges {
            let (writers, _) = self.get(*edge)?;
            let memory = ctx.exec.consumer().reservation();
            let to = ctx.task.partition;
            let reader = StreamExchangeReader::open(channel, *edge, to, 0..writers, memory)?;
            readers.push(Box::new(reader) as Box<dyn FrameInput>);
        }
        // The aligner is for two edges or more.
        Ok(match readers.pop() {
            Some(only) if readers.is_empty() => TaskInput::Edges(only),
            last => {
                readers.extend(last);
                TaskInput::Edges(Box::new(TaskAligner::new(readers)?))
            }
        })
    }

    /// The output of the task `ctx` into `plan`'s edge.
    pub(super) fn writer(
        &self,
        channel: &LocalStreamChannel,
        ctx: &StreamTaskContext,
        plan: &StreamExchangePlan,
    ) -> Result<TaskOutput, KrishivError> {
        let (_, readers) = self.get(plan.edge)?;
        let from = ctx.task.partition;
        let writer = StreamExchangeWriter::open(channel, plan, from, readers)?;
        Ok(TaskOutput::Exchange(writer))
    }
}

/// The open input of a task.
pub(super) enum TaskInput {
    Source(Box<EpochSourceInput<ControlQueue>>),
    Continuous(Box<ContinuousSourceInput<ControlQueue>>),
    Edges(Box<dyn FrameInput>),
}

impl FrameInput for TaskInput {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        match self {
            Self::Source(source) => source.next(),
            Self::Continuous(source) => source.next(),
            Self::Edges(edges) => edges.next(),
        }
    }

    fn barrier_cut(&mut self) -> SourceCut {
        match self {
            Self::Source(source) => source.barrier_cut(),
            Self::Continuous(source) => source.barrier_cut(),
            Self::Edges(edges) => edges.barrier_cut(),
        }
    }

    fn set_clock(&mut self, clock: &Arc<dyn Clock>) {
        match self {
            Self::Source(source) => source.set_clock(clock),
            Self::Continuous(source) => source.set_clock(clock),
            Self::Edges(edges) => edges.set_clock(clock),
        }
    }

    fn take_alignment(&mut self) -> Option<AlignmentSpan> {
        match self {
            Self::Source(source) => source.take_alignment(),
            Self::Continuous(source) => source.take_alignment(),
            Self::Edges(edges) => edges.take_alignment(),
        }
    }
}

/// The open output of a task.
pub(super) enum TaskOutput {
    Sink(SinkOutput),
    Exchange(StreamExchangeWriter),
}

impl FrameOutput for TaskOutput {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        match self {
            Self::Sink(sink) => sink.send(frame),
            Self::Exchange(writer) => FrameOutput::send(writer, frame),
        }
    }
}
