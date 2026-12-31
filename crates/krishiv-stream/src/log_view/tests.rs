// SPDX-License-Identifier: Apache-2.0
//! Tests of what a start reads from a listing of the log.

use super::*;
use crate::checkpoint_file::WriterId;
use crate::checkpoint_level::CHECKPOINT_LEVEL;
use crate::log_entry::{OperatorBody, StartBody, encode_entry};
use crate::manifest::tests::sample;

const W: WriterId = WriterId([7; 16]);

/// A log written entry by entry, as runs write it.
#[derive(Default)]
struct Log {
    files: Vec<(u64, Vec<u8>)>,
    head: Option<EntryHeader>,
}

impl Log {
    fn add(&mut self, header: EntryHeader, body: &EntryBody) -> u64 {
        let slot = self.files.last().map_or(0, |(s, _)| s + 1);
        self.files
            .push((slot, encode_entry(&header, body, W).unwrap()));
        self.head = Some(header);
        slot
    }

    fn start(&mut self, generation: u32) -> u64 {
        let header = EntryHeader::start(self.head.as_ref(), None, generation);
        let body = StartBody {
            update_id: None,
            expected_checkpoint: None,
            checkpoint_level: CHECKPOINT_LEVEL,
        };
        self.add(header, &EntryBody::Start(body))
    }

    fn checkpoint(&mut self, epoch: u64) -> u64 {
        let prev = self.head.clone().unwrap();
        let mut m = sample();
        m.epoch = EpochId(epoch);
        m.generation = prev.max_generation.unwrap();
        let header = EntryHeader::checkpoint(&prev, None, m.generation, m.epoch);
        self.add(header, &EntryBody::Checkpoint(Box::new(m)))
    }

    fn file(&mut self, slot: u64) -> &mut Vec<u8> {
        &mut self.files.iter_mut().find(|(s, _)| *s == slot).unwrap().1
    }

    fn damage_header(&mut self, slot: u64) {
        self.file(slot)[3] ^= 1;
    }

    fn damage_body(&mut self, slot: u64) {
        let file = self.file(slot);
        let at = file.len() - 2;
        file[at] ^= 1;
    }

    fn slots(&self) -> Vec<u64> {
        self.files.iter().map(|(s, _)| *s).collect()
    }

    fn read(&self, view: &mut LogView, entries: usize) {
        for _ in 0..entries {
            let slot = view.next_unread().unwrap();
            let file = self.files.iter().find(|(s, _)| *s == slot).unwrap();
            view.push(&file.1);
        }
    }

    /// The whole log, listed out of order and read to its end.
    fn view(&self) -> LogView {
        let mut slots = self.slots();
        slots.reverse();
        let mut view = LogView::new(slots, None);
        self.read(&mut view, self.files.len());
        assert_eq!(view.next_unread(), None);
        view
    }
}

fn epochs(view: &LogView) -> Vec<(u64, Option<u64>, bool)> {
    view.candidates()
        .map(|c| (c.slot, c.header.and_then(|h| h.epoch), c.manifest.is_ok()))
        .collect()
}

#[test]
fn an_empty_log_starts_at_zero() {
    let mut view = LogView::new(Vec::new(), None);
    view.push(b"not an entry");
    assert_eq!(view.head(), Ok(None));
    assert_eq!(view.next_start(), Ok((0, 0)));
    assert_eq!(view.highest_epoch(), Ok(None));
    assert_eq!(view.candidates().count(), 0);
    assert!(!view.needs_whole_log());
}

#[test]
fn the_head_gives_the_next_numbers_and_only_checkpoints_are_candidates() {
    let mut log = Log::default();
    log.start(0);
    log.checkpoint(4);
    log.start(1);
    log.checkpoint(9);
    // Two starts that made no checkpoint.
    log.start(2);
    log.start(3);
    let view = log.view();
    assert_eq!(view.next_start(), Ok((6, 4)));
    assert_eq!(view.highest_epoch(), Ok(Some(EpochId(9))));
    assert_eq!(epochs(&view), [(3, Some(9), true), (1, Some(4), true)]);
}

/// Entries the listing missed take their place among those read, whatever the order.
#[test]
fn an_entry_the_listing_missed_takes_its_place() {
    let mut log = Log::default();
    log.start(0);
    for epoch in 1..=4 {
        log.checkpoint(epoch);
    }
    let mut view = LogView::new(vec![0, 2, 4], None);
    log.read(&mut view, 1);
    view.push_unlisted(1, &log.files[1].1);
    assert!(!view.lists(1), "2 was not read yet");
    log.read(&mut view, 2);
    for slot in [1_usize, 3] {
        view.push_unlisted(slot as u64, &log.files[slot].1);
        view.push_unlisted(slot as u64, b"again");
    }
    let whole = log.view();
    assert_eq!(epochs(&view), epochs(&whole));
    assert_eq!((view.next_unread(), view.entries().count()), (None, 5));
}

#[test]
fn entries_are_read_newest_first_and_only_on_demand() {
    let mut log = Log::default();
    log.start(0);
    log.checkpoint(1);
    log.checkpoint(2);
    let mut view = LogView::new(log.slots(), None);
    assert_eq!(view.head(), Ok(None));
    assert_eq!(view.next_unread(), Some(2));
    log.read(&mut view, 1);
    assert_eq!(epochs(&view), [(2, Some(2), true)]);
    assert_eq!(view.next_unread(), Some(1));
}

#[test]
fn a_head_that_does_not_read_or_is_closed_is_refused_by_name() {
    let mut log = Log::default();
    log.start(0);
    let slot = log.checkpoint(1);
    log.damage_header(slot);
    let view = log.view();
    let Err(LogHeadError::Unreadable { path, source }) = view.head() else {
        panic!("{:?}", view.head());
    };
    assert_eq!(path, entry_path(slot));
    assert!(source.is_corrupt());
    assert!(view.next_start().is_err() && view.highest_epoch().is_err());

    let mut log = Log::default();
    log.start(0);
    let header = EntryHeader::operator(log.head.as_ref(), 7);
    let body = EntryBody::Sealed(OperatorBody { update_id: None });
    let slot = log.add(header, &body);
    let view = log.view();
    assert_eq!(view.head(), Err(LogHeadError::Sealed { slot }));
    assert_eq!(
        view.head_entry().unwrap().unwrap().1.kind,
        EntryKind::Sealed
    );
}

#[test]
fn a_start_follows_a_fence_and_carries_its_token() {
    let mut log = Log::default();
    log.start(0);
    log.checkpoint(1);
    let header = EntryHeader::operator(log.head.as_ref(), 7);
    log.add(header, &EntryBody::Fence(OperatorBody { update_id: None }));
    let view = log.view();
    assert_eq!(view.next_start(), Ok((3, 1)));
    let head = view.head().unwrap().unwrap();
    assert_eq!((head.max_token, head.max_epoch), (Some(7), Some(1)));
}

#[test]
fn a_head_with_a_damaged_body_still_counts() {
    let mut log = Log::default();
    log.start(0);
    log.checkpoint(1);
    let slot = log.checkpoint(2);
    log.damage_body(slot);
    let view = log.view();
    assert_eq!(view.next_start(), Ok((3, 1)));
    assert_eq!(view.highest_epoch(), Ok(Some(EpochId(2))));
    assert_eq!(epochs(&view), [(2, Some(2), false), (1, Some(1), true)]);
}

#[test]
fn the_last_numbers_are_not_passed() {
    let mut log = Log::default();
    log.start(u32::MAX);
    let path = entry_path(0);
    assert_eq!(
        log.view().next_start(),
        Err(LogHeadError::Exhausted { path })
    );
    let mut log = Log::default();
    log.start(0);
    log.files[0].0 = u64::MAX;
    assert!(matches!(
        log.view().next_start(),
        Err(LogHeadError::Exhausted { .. })
    ));
}

#[test]
fn checkpoints_between_the_restored_one_and_the_newest_are_found() {
    let mut log = Log::default();
    log.start(0);
    let a = log.checkpoint(1);
    let b = log.checkpoint(2);
    let c = log.checkpoint(3);
    log.start(1);
    log.damage_body(c);
    let view = log.view();
    assert_eq!(view.checkpoint_between(b), Ok(false));
    assert_eq!(view.checkpoint_between(a), Ok(true));

    // The newest checkpoint's own header is bad: it stands for itself.
    log.damage_header(c);
    let view = log.view();
    assert_eq!(epochs(&view)[0], (c, None, false));
    assert_eq!(view.highest_epoch(), Ok(Some(EpochId(3))));
    assert_eq!(view.checkpoint_between(b), Ok(false));
    assert_eq!(view.checkpoint_between(a), Ok(true));

    // One of two bad headers is the newest checkpoint, the other counts as one between.
    log.damage_header(b);
    assert_eq!(log.view().checkpoint_between(a), Ok(true));
}

#[test]
fn a_bad_header_beside_a_known_newest_checkpoint_counts() {
    let mut log = Log::default();
    log.start(0);
    let a = log.checkpoint(1);
    let start = log.start(1);
    let c = log.checkpoint(3);
    log.start(2);
    log.damage_header(start);
    log.damage_body(c);
    assert_eq!(log.view().checkpoint_between(a), Ok(true));
}

#[test]
fn a_rebuilt_bound_belongs_to_no_entry() {
    let mut log = Log::default();
    log.start(0);
    let a = log.checkpoint(1);
    let b = log.checkpoint(2);
    log.damage_header(b);
    // As a fence in the slot after the damaged head would carry it.
    log.head = log.head.map(|h| h.with_rebuilt(b + 1, Some(8)));
    log.start(1);
    let view = log.view();
    assert_eq!(view.highest_epoch(), Ok(Some(EpochId(8))));
    assert_eq!(view.checkpoint_between(a), Ok(true));
}

#[test]
fn a_listing_from_a_hint_is_widened_when_it_cannot_decide() {
    let mut log = Log::default();
    log.start(0);
    let a = log.checkpoint(1);
    let b = log.checkpoint(2);
    log.start(1);
    let from = |hint: u64, log: &Log| {
        let slots = log.slots().into_iter().filter(|s| *s >= hint).collect();
        LogView::new(slots, Some(hint))
    };

    let mut good = from(b, &log);
    log.read(&mut good, 1);
    assert!(!good.needs_whole_log(), "the hint's entry is not read yet");
    log.read(&mut good, 1);
    assert!(!good.needs_whole_log());

    // The hint's entry is not listed, or nothing is.
    assert!(LogView::new(vec![3], Some(b)).needs_whole_log());
    assert!(LogView::new(Vec::new(), Some(b)).needs_whole_log());

    // It holds no checkpoint although the log had one.
    let mut late = from(3, &log);
    assert!(!late.needs_whole_log());
    log.read(&mut late, 1);
    assert!(late.needs_whole_log());

    // The newest checkpoint does not read; the entries already read stay.
    log.damage_body(b);
    let mut bad = from(b, &log);
    log.read(&mut bad, 2);
    assert!(bad.needs_whole_log());
    assert!(!bad.extend(vec![0, 1, 2, 3, 4]), "another head");
    assert!(bad.needs_whole_log());
    assert!(bad.extend(log.slots()));
    assert!(!bad.needs_whole_log());
    assert_eq!(bad.next_unread(), Some(a));
    log.read(&mut bad, 2);
    assert_eq!(epochs(&bad), [(b, Some(2), false), (a, Some(1), true)]);
}
