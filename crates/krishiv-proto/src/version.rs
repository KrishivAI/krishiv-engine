// SPDX-License-Identifier: Apache-2.0
//! The versions of a cluster in the middle of an upgrade. A process has its own version, `N`, and reads what `N` and
//! `N - 1` write. It writes at the active version, which the leader's flag sets and its workers follow: while
//! processes of both versions run, that is `N - 1`; the upgrade ends when a leader starts with `N`. An answer is
//! never of a higher version than the question.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Mutex, PoisonError};

use serde_json::json;
use tonic::Status;

use crate::events::emit;
use crate::{Result, internal};

/// The class of a refusal because of a message's, a stream's or a record's version.
pub const MISMATCH: &str = "KRISHIV_VERSION_MISMATCH";
/// The class of a refusal because of a feature that the receiver does not know.
pub const FEATURE: &str = "KRISHIV_FEATURE_UNKNOWN";
/// The class of a refusal because a newer leader is known.
pub const STALE_TERM: &str = "KRISHIV_STALE_TERM";

/// 0 until [`start`] sets them.
static OWN: AtomicU32 = AtomicU32::new(0);
static ACTIVE: AtomicU32 = AtomicU32::new(0);

/// The versions a process runs with.
#[derive(Debug, Clone, Copy, Default, clap::Args)]
pub struct VersionArgs {
    /// This process's own version instead of the build's: it acts as an older or a newer one.
    #[arg(long, global = true, env = "KRISHIV_PROTO_WIRE_VERSION")]
    pub wire_version: Option<u32>,
    /// The version it writes, its own or the one before. For a leader this is the version of the whole cluster; a
    /// worker follows its leader.
    #[arg(long, global = true, env = "KRISHIV_PROTO_ACTIVE_VERSION")]
    pub active_version: Option<u32>,
}

/// Sets the versions once, before anything is sent. A process that `follows` a leader begins with the oldest version
/// it knows, which that leader can read whichever of the two versions it is.
///
/// # Errors
/// The active version is neither the process's own nor the one before.
pub fn start(args: VersionArgs, follows: bool) -> Result<()> {
    let own = args.wire_version.unwrap_or_else(build);
    let active = args
        .active_version
        .unwrap_or(if follows { oldest(own) } else { own });
    if own == 0 || active < oldest(own) || active > own {
        return Err(internal(format!(
            "{MISMATCH}: version {own} cannot write version {active}"
        )));
    }
    OWN.store(own, Ordering::Release);
    ACTIVE.store(active, Ordering::Release);
    emit("version", json!({ "own": own, "active": active }));
    Ok(())
}

/// The version of this build (`KRISHIV_PROTO_PROTOCOL` at build time).
fn build() -> u32 {
    option_env!("KRISHIV_PROTO_PROTOCOL")
        .and_then(|v| v.parse().ok())
        .unwrap_or(2)
}

/// The oldest version that `own` reads.
fn oldest(own: u32) -> u32 {
    own.saturating_sub(1).max(1)
}

/// This process's version.
#[must_use]
pub fn own() -> u32 {
    match OWN.load(Ordering::Acquire) {
        0 => build(),
        own => own,
    }
}

/// The version this process writes.
#[must_use]
pub fn active() -> u32 {
    match ACTIVE.load(Ordering::Acquire) {
        0 => own(),
        active => active,
    }
}

/// Writes at `version` from now on, as far as this process can.
pub fn follow(version: u32) {
    let version = version.clamp(oldest(own()), own());
    if ACTIVE.swap(version, Ordering::AcqRel) != version {
        emit("version", json!({ "own": own(), "active": version }));
    }
}

/// The version of an answer to something of `version`.
#[must_use]
pub fn answer(version: u32) -> u32 {
    active().min(version.max(1))
}

/// Checks the version of `what`. 0 is a sender from before the field and means 1.
///
/// # Errors
/// This process does not read it; the text begins with [`MISMATCH`].
pub fn readable(what: &str, version: u32) -> std::result::Result<u32, String> {
    let version = version.max(1);
    let own = own();
    if (oldest(own)..=own).contains(&version) {
        return Ok(version);
    }
    Err(refused(
        MISMATCH,
        &format!(
            "{what} has version {version}, this process reads {} to {own}",
            oldest(own)
        ),
    ))
}

/// The text of a refusal, which is also an event. The same one again, as from a peer that keeps trying, is one event.
pub fn refused(class: &str, why: &str) -> String {
    static LAST: Mutex<String> = Mutex::new(String::new());
    let text = format!("{class}: {why}");
    let mut last = LAST.lock().unwrap_or_else(PoisonError::into_inner);
    if *last != text {
        emit("refused", json!({ "class": class, "error": why }));
        last.clone_from(&text);
    }
    text
}

/// Whether `status` is another process's refusal of this one's version.
#[must_use]
pub fn is_mismatch(status: &Status) -> bool {
    status.code() == tonic::Code::FailedPrecondition && status.message().contains(MISMATCH)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Each test is a process of its own under nextest; under `cargo test` they would share the versions, so one test
    // holds all that sets them.
    #[test]
    fn a_process_reads_two_versions_and_writes_one() {
        let args = |own, active| VersionArgs {
            wire_version: Some(own),
            active_version: active,
        };
        assert!(start(args(3, Some(1)), false).is_err());
        assert!(start(args(3, Some(4)), false).is_err());
        assert!(start(args(0, None), false).is_err());

        start(args(3, None), true).unwrap();
        assert_eq!((own(), active()), (3, 2));
        assert_eq!(readable("it", 2), Ok(2));
        assert_eq!(readable("it", 3), Ok(3));
        for wrong in [0, 1, 4] {
            let why = readable("it", wrong).unwrap_err();
            assert!(why.starts_with(MISMATCH), "{why}");
        }
        follow(3);
        assert_eq!((active(), answer(2), answer(3)), (3, 2, 3));
        follow(9);
        assert_eq!(active(), 3);

        start(args(1, None), true).unwrap();
        assert_eq!((active(), readable("it", 0)), (1, Ok(1)));
    }
}
