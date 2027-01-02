// SPDX-License-Identifier: Apache-2.0
//! Where a process of the kill test dies, and how it stops there.

use std::io::Write as _;

/// A step of the checkpoint protocol at which the process is killed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Point {
    /// After the start chose its generation and its manifest, before the restored output is committed.
    AfterStart,
    /// Around the first object the process writes for its state: a new query creates its store there, a restart
    /// restores the checkpoint's.
    BeforeFirstStatePut,
    AfterFirstStatePut,
    /// Around the file of rows a compaction writes, and around the manifest that puts it in the place of the files it
    /// was made from.
    BeforeCompactedPut,
    AfterCompactedPut,
    BeforeCompactedSwap,
    AfterCompactedSwap,
    /// Half of the epoch's partitions have written their state.
    MidEpoch,
    /// Before the first or the second object the epoch's state commit writes.
    BeforeStatePut1,
    BeforeStatePut2,
    /// After it, before the state backend sees the answer.
    AfterStatePut1,
    AfterStatePut2,
    BeforeManifest,
    AfterManifest,
    /// Around the removal of what earlier generations staged (S0 §5.4 step 5).
    BeforeRecover,
    AfterRecover,
    /// Inside the sink's commit, live or restored.
    BeforeRename,
    BetweenRenames,
    AfterRenames,
    /// The sink's own mark is written, the engine's commit marker is not.
    AfterMark,
    BeforeMarker,
    AfterMarker,
}

impl Point {
    /// Every point that a short query passes. A compaction needs more epochs than that.
    pub(crate) const ALL: [Self; 18] = [
        Self::AfterStart,
        Self::BeforeFirstStatePut,
        Self::AfterFirstStatePut,
        Self::MidEpoch,
        Self::BeforeStatePut1,
        Self::BeforeStatePut2,
        Self::AfterStatePut1,
        Self::AfterStatePut2,
        Self::BeforeManifest,
        Self::AfterManifest,
        Self::BeforeRecover,
        Self::AfterRecover,
        Self::BeforeRename,
        Self::BetweenRenames,
        Self::AfterRenames,
        Self::AfterMark,
        Self::BeforeMarker,
        Self::AfterMarker,
    ];

    pub(crate) const COMPACTION: [Self; 4] = [
        Self::BeforeCompactedPut,
        Self::AfterCompactedPut,
        Self::BeforeCompactedSwap,
        Self::AfterCompactedSwap,
    ];

    /// Whether a process passes it once, in no particular epoch.
    pub(crate) fn once(self) -> bool {
        matches!(
            self,
            Self::AfterStart
                | Self::BeforeFirstStatePut
                | Self::AfterFirstStatePut
                | Self::BeforeCompactedPut
                | Self::AfterCompactedPut
                | Self::BeforeCompactedSwap
                | Self::AfterCompactedSwap
                | Self::BeforeRecover
                | Self::AfterRecover
        )
    }
}

/// One kill: a point, and the epoch it is passed in (0 for a point passed once).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Kill {
    pub(crate) point: Point,
    pub(crate) epoch: u64,
}

impl Kill {
    pub(crate) fn encode(self) -> String {
        format!("{:?}@{}", self.point, self.epoch)
    }

    pub(crate) fn decode(text: &str) -> Self {
        let (name, epoch) = text.split_once('@').unwrap();
        let point = Point::ALL
            .into_iter()
            .chain(Point::COMPACTION)
            .find(|p| format!("{p:?}") == name)
            .unwrap();
        Self {
            point,
            epoch: epoch.parse().unwrap(),
        }
    }
}

/// The kill a process waits for, if any.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Trap(pub(crate) Option<Kill>);

impl Trap {
    /// Stops the process here if this is where it is killed. The runtime has one thread, so nothing else of the
    /// process goes on either, except file operations that are already with the operating system.
    pub(crate) fn at(self, point: Point, epoch: u64) {
        let epoch = if point.once() { 0 } else { epoch };
        if self.0 == Some(Kill { point, epoch }) {
            say(PARKED);
            loop {
                std::thread::park();
            }
        }
    }
}

/// The process reached its kill point and waits for SIGKILL.
pub(crate) const PARKED: &str = "@PARKED";
/// The process ran to its last epoch.
pub(crate) const FINISHED: &str = "@FINISHED";

pub(crate) fn say(line: &str) {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{line}").unwrap();
    out.flush().unwrap();
}
