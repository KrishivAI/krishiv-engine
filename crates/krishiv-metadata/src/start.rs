// SPDX-License-Identifier: Apache-2.0
//! What a start does with what it finds in the coordinator's folder.
//!
//! [`decide`] is a function of the files' bytes. It changes nothing, so all
//! checks are over before the first write.
//!
//! | State | Result |
//! |---|---|
//! | Nothing but `lock` | First start |
//! | `volume-id` only, or an unfinished first start | First start, same volume id |
//! | `raft` without `mark` that is something else | Refuse: the mark is lost |
//! | `mark`, but another file is missing or unreadable | Refuse |
//! | Volume ids differ | Refuse |
//! | The log ends before `last`, or a frame up to it does not check | Refuse |
//! | The log goes further than `last` | Write `last`, go on |
//! | A frame after `last` does not check | Cut the log before it, go on |
//! | A frame after `last` checks but is out of order | Refuse |
//! | A segment after `last` with a short or bad header | Remove it and all later ones |
//! | A gap between indexes, or a first segment not at 0 | Refuse |
//! | A vote or member other than node 1 | Refuse: a newer release |
//! | A newer version, kind or feature | Refuse, name it |

use std::path::Path;

use krishiv_plan_codec::task::Supported;

use crate::entry::{Entry, Frame, Payload, read_frame};
use crate::log::{
    Bad, FileFormat, Files, LAST_SLOTS, Last, Mark, Names, SEGMENT_HEADER_LEN, Segment,
    SegmentHeader, SlotState, VolumeId, Vote, last_slot,
};
use crate::state::{Rejected, State};
use crate::{LogError, NODE_ID};

/// The longest log that a first start writes: the segment's header, the
/// membership (57 bytes), the campaign (45) and the batch (at most 155).
///
/// The first campaign of a second start adds at least 45 bytes to a log of
/// at least 270, so the two cannot be mixed up: every field of a first start
/// has a fixed size, except the version of the binary, which has 1 to 32
/// bytes. `tests::the_first_start_is_shorter_than_two` computes it.
pub(crate) const FIRST_START_MAX: usize = SEGMENT_HEADER_LEN + 57 + 45 + 155;

/// What to do.
#[derive(Debug)]
pub(crate) enum Decision {
    /// Begin a new log.
    First {
        /// The volume's id, if the volume has one.
        volume_id: Option<[u8; 16]>,
    },
    /// Go on with the log.
    Later(Box<Checked>),
}

/// A log that passed every check.
#[derive(Debug)]
pub(crate) struct Checked {
    pub mark: Mark,
    pub vote: Vote,
    /// The slots of `last`; at least one is there.
    pub slots: [Option<Last>; 2],
    /// The newer of them.
    pub last: Last,
    pub entries: Vec<Entry>,
    /// The index and term of the last entry.
    pub end: (u64, u64),
    pub state: State,
    /// The first index of the segment that holds the end.
    pub tail: u64,
    /// The bytes of that segment that are good.
    pub tail_len: u64,
    /// Whether there are bytes after them.
    pub cut: bool,
    /// Later segments, to be removed.
    pub remove: Vec<u64>,
}

/// Decides what the start does.
pub(crate) fn decide(
    files: &Files,
    names: &Names,
    supported: Supported,
) -> Result<Decision, LogError> {
    match &files.mark {
        Some(mark) => check(files, mark, names, supported).map(|c| Decision::Later(Box::new(c))),
        None => first(files, names),
    }
}

fn first(files: &Files, names: &Names) -> Result<Decision, LogError> {
    let volume_id = files
        .volume_id
        .as_deref()
        .map(|bytes| file::<VolumeId>(bytes, &names.volume_id()))
        .transpose()?
        .map(|v| v.0);
    if files.raft {
        unfinished(files, names, volume_id)?;
    } else if volume_id.is_none()
        && let Some(name) = &files.foreign
    {
        return Err(LogError::NotEmpty {
            dir: names.dir.clone(),
            name: name.clone(),
        });
    }
    Ok(Decision::First { volume_id })
}

/// Whether `raft` without `mark` can be what a crash of a first start left.
/// Nobody has seen that cluster's id, so the folder may be deleted. The
/// error says why not.
fn unfinished(files: &Files, names: &Names, volume_id: Option<[u8; 16]>) -> Result<(), LogError> {
    no_newer(files, names)?;
    let lost = |what: String| {
        Err(LogError::MarkLost {
            dir: names.dir.clone(),
            what,
        })
    };
    let Some(volume_id) = volume_id else {
        return lost("there is no `volume-id` either".to_owned());
    };
    if let Some(name) = &files.unknown {
        return lost(format!("`raft` holds `{name}`"));
    }
    match files.segments.as_slice() {
        [] => {}
        [only] => {
            if only.first_index != 0 {
                return lost(format!("the log begins at index {}", only.first_index));
            }
            if only.bytes.len() > FIRST_START_MAX {
                return lost("the log is longer than one start".to_owned());
            }
            match SegmentHeader::decode(&only.bytes) {
                Ok(h) if h.volume_id != volume_id => {
                    return lost("the log is of another volume".to_owned());
                }
                Ok(_) | Err(_) => {}
            }
            // The bytes from the first frame that does not check are not
            // entries. The length above is what stops a log of many starts
            // with a damaged beginning.
            let mut rest = only.bytes.get(SEGMENT_HEADER_LEN..).unwrap_or_default();
            while let Some(frame) = read_frame(rest) {
                if frame.index > 2 || frame.term > 1 {
                    return lost(format!(
                        "it has entry {} of term {}",
                        frame.index, frame.term
                    ));
                }
                rest = rest.get(frame.size()..).unwrap_or_default();
            }
        }
        _ => return lost("it has more than one segment".to_owned()),
    }
    if let Some(bytes) = &files.vote {
        let first = Vote {
            volume_id,
            term: 1,
            node_id: NODE_ID,
            committed: true,
        };
        if Vote::decode_file(bytes) != Ok(first) {
            return lost("its vote is not that of a first start".to_owned());
        }
    }
    if let Some(bytes) = &files.last {
        let [one, two] = LAST_SLOTS.map(|offset| last_slot(bytes, offset));
        if two != SlotState::Absent {
            return lost(format!("{} was written twice", names.last().display()));
        }
        match one {
            SlotState::Good(last)
                if last.index > 2 || last.term > 1 || last.volume_id != volume_id =>
            {
                return lost("its last entry is not that of a first start".to_owned());
            }
            _ => {}
        }
    }
    Ok(())
}

/// A file of a newer version is named as such, whatever else is wrong: the
/// release that wrote it can say what the folder is.
fn no_newer(files: &Files, names: &Names) -> Result<(), LogError> {
    let newer = |bad: Option<Bad>, path: &Path| match bad {
        Some(bad @ Bad::Newer(_)) => Err(refusal(&bad, path)),
        _ => Ok(()),
    };
    for segment in &files.segments {
        newer(
            SegmentHeader::decode(&segment.bytes).err(),
            &names.segment(segment.first_index),
        )?;
    }
    if let Some(bytes) = &files.vote {
        newer(Vote::decode_file(bytes).err(), &names.vote())?;
    }
    if let Some(bytes) = &files.last {
        for offset in LAST_SLOTS {
            if let SlotState::Bad(bad) = last_slot(bytes, offset) {
                newer(Some(bad), &names.last())?;
            }
        }
    }
    Ok(())
}

/// Reads a file that is there.
fn file<F: FileFormat>(bytes: &[u8], path: &Path) -> Result<F, LogError> {
    F::decode_file(bytes).map_err(|bad| refusal(&bad, path))
}

fn refusal(bad: &Bad, path: &Path) -> LogError {
    match *bad {
        Bad::Damaged(what) => LogError::damaged(path, what),
        Bad::Newer(version) => LogError::newer(path, format!("it has format version {version}")),
    }
}

fn check(
    files: &Files,
    mark: &[u8],
    names: &Names,
    supported: Supported,
) -> Result<Checked, LogError> {
    // First of all: 0.5 changes the version of `mark` at its first open, so
    // that this release stops here and not at something it half knows.
    let mark: Mark = file(mark, &names.mark())?;
    if let Some(name) = &files.unknown {
        return Err(LogError::newer(
            names.raft.join(name),
            "this release has no such file",
        ));
    }
    let present = |bytes: &Option<Vec<u8>>, path: &Path| {
        bytes
            .clone()
            .ok_or_else(|| LogError::damaged(path, "it is missing"))
    };
    let volume: VolumeId = file(
        &present(&files.volume_id, &names.volume_id())?,
        &names.volume_id(),
    )?;
    let vote: Vote = file(&present(&files.vote, &names.vote())?, &names.vote())?;
    let (slots, last) = read_last(&present(&files.last, &names.last())?, &names.last())?;
    let same = |id: [u8; 16], path: &Path| {
        if id == mark.volume_id {
            Ok(())
        } else {
            Err(LogError::damaged(
                path,
                "it has the id of another volume than `mark`",
            ))
        }
    };
    same(volume.0, &names.volume_id())?;
    same(vote.volume_id, &names.vote())?;
    for slot in slots.iter().flatten() {
        same(slot.volume_id, &names.last())?;
    }
    if vote.node_id != NODE_ID || !vote.committed {
        return Err(LogError::newer(
            names.vote(),
            format!("a vote for node {} that is open", vote.node_id),
        ));
    }

    let scan = Scan::run(&files.segments, names, &mark, last, supported)?;
    let origin = scan.state.origin.map(|(cluster_id, _)| cluster_id);
    if origin != Some(mark.cluster_id) {
        return Err(LogError::damaged(
            names.mark(),
            "it has another cluster id than the log",
        ));
    }
    Ok(Checked {
        mark,
        vote,
        slots,
        last,
        entries: scan.entries,
        end: scan.end,
        state: scan.state,
        tail: scan.tail,
        tail_len: scan.tail_len,
        cut: scan.cut,
        remove: scan.remove,
    })
}

type Slots = [Option<Last>; 2];

fn read_last(bytes: &[u8], path: &Path) -> Result<(Slots, Last), LogError> {
    let mut slots: Slots = [None; 2];
    for (slot, offset) in slots.iter_mut().zip(LAST_SLOTS) {
        match last_slot(bytes, offset) {
            SlotState::Good(last) => *slot = Some(last),
            SlotState::Bad(Bad::Newer(version)) => return Err(refusal(&Bad::Newer(version), path)),
            // One good slot is enough: a crash can tear the other.
            SlotState::Bad(Bad::Damaged(_)) | SlotState::Absent => {}
        }
    }
    match slots {
        [Some(a), Some(b)] if a.counter == b.counter => Err(LogError::damaged(
            path,
            "both of its slots have the same number",
        )),
        [Some(a), Some(b)] => Ok((slots, if a.counter > b.counter { a } else { b })),
        [Some(only), None] | [None, Some(only)] => Ok((slots, only)),
        [None, None] => Err(LogError::damaged(path, "neither of its slots checks")),
    }
}

/// The entries of all segments, as far as they are good.
struct Scan {
    entries: Vec<Entry>,
    end: (u64, u64),
    state: State,
    tail: u64,
    tail_len: u64,
    cut: bool,
    remove: Vec<u64>,
}

impl Scan {
    fn run(
        segments: &[Segment],
        names: &Names,
        mark: &Mark,
        last: Last,
        supported: Supported,
    ) -> Result<Self, LogError> {
        let mut entries: Vec<Entry> = Vec::new();
        let mut state: Option<State> = None;
        // The segment that holds the end, and its good bytes.
        let mut tail = (0, 0_usize);
        let mut cut = false;
        let mut remove = Vec::new();

        for (position, segment) in segments.iter().enumerate() {
            let path = names.segment(segment.first_index);
            let next = next_index(&entries);
            let header = match SegmentHeader::decode(&segment.bytes) {
                Ok(header) => header,
                Err(Bad::Damaged(_)) if next > last.index && segment.first_index > last.index => {
                    remove = segments
                        .iter()
                        .skip(position)
                        .map(|s| s.first_index)
                        .collect();
                    break;
                }
                Err(bad) => return Err(refusal(&bad, &path)),
            };
            if header.volume_id != mark.volume_id {
                return Err(LogError::damaged(
                    path,
                    "it has the id of another volume than `mark`",
                ));
            }
            if header.first_index != segment.first_index || header.first_index != next {
                return Err(LogError::damaged(
                    path,
                    format!(
                        "it begins with entry {}, but entry {next} is next",
                        header.first_index
                    ),
                ));
            }
            let mut at = SEGMENT_HEADER_LEN;
            loop {
                let rest = segment.bytes.get(at..).unwrap_or_default();
                if rest.is_empty() {
                    break;
                }
                let next = next_index(&entries);
                let Some(frame) = read_frame(rest) else {
                    if next <= last.index {
                        return Err(LogError::damaged(
                            path,
                            format!(
                                "entry {next} does not check, but entry {} was durable",
                                last.index
                            ),
                        ));
                    }
                    cut = true;
                    break;
                };
                let entry = accept(frame, next, &entries, &mut state, supported).map_err(|r| {
                    let named = |what| format!("entry {next}: {what}");
                    match r {
                        Rejected::Damaged(what) => LogError::damaged(&path, named(what)),
                        Rejected::Newer(what) => LogError::newer(&path, named(what)),
                    }
                })?;
                at += frame.size();
                entries.push(entry);
            }
            tail = (segment.first_index, at);
            if cut {
                remove = segments
                    .iter()
                    .skip(position + 1)
                    .map(|s| s.first_index)
                    .collect();
                break;
            }
        }

        let durable = entries.iter().find(|e| e.index == last.index);
        if durable.map(|e| e.term) != Some(last.term) {
            return Err(LogError::damaged(
                &names.raft,
                format!(
                    "entry {} of term {} was durable and is not in the log",
                    last.index, last.term
                ),
            ));
        }
        let (Some(state), Some(end)) = (state, entries.last().map(|e| (e.index, e.term))) else {
            return Err(LogError::damaged(&names.raft, "the log has no entries"));
        };
        if state.volume_id != mark.volume_id {
            return Err(LogError::damaged(
                names.segment(0),
                "node 1 has the id of another volume than `mark`",
            ));
        }
        Ok(Self {
            entries,
            end,
            state,
            tail: tail.0,
            tail_len: u64::try_from(tail.1).unwrap_or(u64::MAX),
            cut,
            remove,
        })
    }
}

fn next_index(entries: &[Entry]) -> u64 {
    entries.last().map_or(0, |e| e.index.saturating_add(1))
}

/// Checks a frame against the entries before it and applies it.
fn accept(
    frame: Frame<'_>,
    next: u64,
    entries: &[Entry],
    state: &mut Option<State>,
    supported: Supported,
) -> Result<Entry, Rejected> {
    if frame.index != next {
        return Err(Rejected::Damaged(format!(
            "it says that it is entry {}",
            frame.index
        )));
    }
    if entries.last().is_some_and(|e| frame.term < e.term) {
        return Err(Rejected::Damaged(format!(
            "its term {} is lower than the one before",
            frame.term
        )));
    }
    let entry = Entry {
        index: frame.index,
        term: frame.term,
        payload: Payload::decode(frame.payload)?,
    };
    match state {
        None => *state = Some(State::first(&entry)?),
        Some(state) => state.apply(&entry, supported)?,
    }
    Ok(entry)
}

#[cfg(test)]
mod tests {
    use krishiv_plan_codec::task::{MAX_BINARY_VERSION, PROTOCOL, Record, encode_record};

    use super::*;
    use crate::entry::{Batch, Campaign, FRAME, MemberId, Membership, Node, encode_frame};

    fn size(term: u64, payload: Payload) -> usize {
        let entry = Entry {
            index: 0,
            term,
            payload,
        };
        encode_frame(&entry).unwrap().len()
    }

    /// The sizes of the campaign and the batch of a start.
    fn start_of(member: MemberId, term: u64, at: u64, version: &str, first: bool) -> [usize; 2] {
        let mut records = vec![Record::TermStart {
            member,
            binary_version: version.to_owned(),
        }];
        if first {
            records.push(Record::ClusterVersion { protocol: PROTOCOL });
            records.push(Record::ClusterOrigin {
                cluster_id: [0xFF; 16],
                incarnation: 1,
            });
        }
        let records = records
            .iter()
            .map(|r| encode_record(r, PROTOCOL, term).unwrap())
            .collect();
        [
            size(
                term,
                Payload::Campaign(Campaign {
                    member,
                    term,
                    next_at: at,
                }),
            ),
            size(
                term,
                Payload::Batch(Batch {
                    term,
                    at,
                    id: [0xFF; 16],
                    records,
                }),
            ),
        ]
    }

    #[test]
    fn the_first_start_is_shorter_than_two() {
        let member = |process_start| MemberId {
            node_id: NODE_ID,
            process_start,
        };
        let membership = size(
            0,
            Payload::Membership(Membership {
                configs: vec![vec![NODE_ID]],
                nodes: vec![Node {
                    id: NODE_ID,
                    volume_id: [0xFF; 16],
                    address: String::new(),
                }],
            }),
        );
        let long = "x".repeat(MAX_BINARY_VERSION);
        let head = SEGMENT_HEADER_LEN + membership;
        let longest = head
            + start_of(member(u64::MAX), 1, 1, &long, true)
                .iter()
                .sum::<usize>();
        let shortest = head + start_of(member(1), 1, 1, "x", true).iter().sum::<usize>();
        assert_eq!(longest, FIRST_START_MAX);
        // A second start writes its campaign and batch at once, and its vote
        // before both. The campaign alone makes the log longer.
        let [campaign, _] = start_of(member(1), 2, 2, "x", false);
        assert!(campaign > FRAME);
        assert!(shortest + campaign > FIRST_START_MAX);
    }
}
