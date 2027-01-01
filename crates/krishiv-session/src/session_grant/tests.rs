// SPDX-License-Identifier: Apache-2.0
//! The grant type, its schedule and its guard, on a clock the test moves.

use std::sync::atomic::{AtomicUsize, Ordering};

use krishiv_common::principal::PrincipalKind;

use super::*;

const ID: &str = "grant-0123456789-abcdef";
const MIN: u64 = 60;
const HOUR: u64 = 60 * MIN;
/// The jitter that moves nothing.
const EVEN: f64 = 0.5;

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn grant(now: Instant) -> Arc<SessionGrant> {
    Arc::new(SessionGrant::new(ID.to_owned().into(), 600, now).unwrap())
}

const AWAY: Result<bool, GrantError> = Err(GrantError::Away);
const UNKNOWN: Result<bool, GrantError> = Err(GrantError::Denied(GrantDenial::Unknown));
const REFUSED: Result<bool, GrantError> = Err(GrantError::Denied(GrantDenial::NotAllowed));

/// The waits between the next `n` asks when each gets `answer`, in seconds.
fn waits(
    s: &mut GrantSchedule,
    mut now: Instant,
    n: usize,
    answer: Result<bool, GrantError>,
) -> Vec<u64> {
    (0..n)
        .map(|_| {
            let wait = s.next() - now;
            now = s.next();
            assert!(!matches!(s.answered(answer, now, EVEN), Next::End(_)));
            wait.as_secs()
        })
        .collect()
}

#[test]
fn a_malformed_grant_is_none() {
    let now = Instant::now();
    let new = |id: &str, secs| SessionGrant::new(id.to_owned().into(), secs, now);
    assert!(new(ID, 0).is_none(), "no lifetime");
    assert!(new(&"a".repeat(21), 600).is_none(), "short");
    assert!(new(&"a".repeat(22), 600).is_some());
    assert!(new(&"a".repeat(256), 600).is_some());
    assert!(new(&"a".repeat(257), 600).is_none(), "long");
    assert!(new("grant 0123456789 abcdef", 600).is_none(), "a space");
    assert!(new("grant-0123456789-abcdé", 600).is_none(), "not ASCII");
    assert!(
        new("grant-0123456789\nabcdef", 600).is_none(),
        "a line break"
    );
}

#[test]
fn a_lifetime_is_cut_to_fifteen_minutes() {
    let now = Instant::now();
    let g = SessionGrant::new(ID.to_owned().into(), u64::MAX, now).unwrap();
    assert!(g.is_live(now + secs(15 * MIN - 1)));
    assert!(!g.is_live(now + secs(15 * MIN)));
}

#[test]
fn debug_never_shows_the_id() {
    let now = Instant::now();
    let guard = GrantGuard::new(Some(grant(now)));
    let holder = GrantHolder::default();
    let principal = Principal::new("ada", PrincipalKind::User);
    let g = grant(now);
    let of = GrantRef {
        session: "s",
        grant: &g,
        principal: &principal,
    };
    let mut shown = format!("{g:?} {of:?} {guard:?} {:?}", guard.slot());
    holder.attach(guard, Box::new(|| ()));
    shown += &format!("{holder:?} {:?}", holder.held(now));
    assert!(shown.contains("<grant>"), "{shown}");
    assert!(!shown.contains("0123456789"), "{shown}");
}

#[test]
fn a_grant_is_renewed_every_three_minutes() {
    let now = Instant::now();
    let mut s = GrantSchedule::new(false, true, now, EVEN);
    assert_eq!(s.ask(), Ask::Renew);
    assert_eq!(waits(&mut s, now, 3, Ok(true)), [180, 180, 180]);
    for (jitter, expected) in [(0.0, 162), (1.0, 198), (7.0, 198)] {
        let s = GrantSchedule::new(false, true, now, jitter);
        let off = (s.next() - now).abs_diff(secs(expected));
        assert!(
            off < Duration::from_millis(1),
            "jitter {jitter}: off by {off:?}"
        );
    }
}

#[test]
fn an_expired_grant_is_renewed_at_23_hours_and_not_after_24() {
    let now = Instant::now();
    let mut s = GrantSchedule::new(false, true, now, EVEN);
    let late = now + secs(23 * HOUR);
    assert_eq!(s.answered(AWAY, late, EVEN), Next::GoOn);
    assert_eq!((s.ask(), s.next() - late), (Ask::Renew, secs(30)));
    let later = now + secs(24 * HOUR);
    assert_eq!(s.answered(AWAY, later, EVEN), Next::ForgetGrant);
    assert_eq!((s.ask(), s.next() - later), (Ask::Probe, secs(30)));
    // The platform is back: the session has a grant again.
    assert_eq!(s.answered(Ok(true), later + secs(30), EVEN), Next::GoOn);
    assert_eq!(s.ask(), Ask::Renew);
}

#[test]
fn a_session_without_a_grant_asks_less_often_after_ten_minutes() {
    let now = Instant::now();
    for answer in [AWAY, Ok(false)] {
        let mut s = GrantSchedule::new(false, false, now, EVEN);
        assert_eq!(s.ask(), Ask::Probe);
        let waits = waits(&mut s, now, 35, answer);
        assert_eq!(waits[..20], [30; 20], "ten minutes");
        assert_eq!(waits[20..], [300; 15], "every five minutes after");
    }
}

#[test]
fn a_refused_person_ends_the_session_whatever_was_asked() {
    let now = Instant::now();
    for has_grant in [true, false] {
        let mut s = GrantSchedule::new(false, has_grant, now, EVEN);
        let end = Next::End(EndReason::NotAllowed);
        assert_eq!(s.answered(REFUSED, s.next(), EVEN), end);
    }
}

#[test]
fn an_unknown_grant_is_dropped_and_four_unknown_probes_end_the_session() {
    let now = Instant::now();
    let mut s = GrantSchedule::new(false, true, now, EVEN);
    let mut at = s.next();
    assert_eq!(s.answered(UNKNOWN, at, EVEN), Next::ForgetGrant);
    // The renewal's own "unknown" is not one of the four, and an away platform neither counts nor resets.
    for answer in [UNKNOWN, AWAY, UNKNOWN, UNKNOWN] {
        assert_eq!(s.ask(), Ask::Probe);
        assert_eq!(s.next() - at, secs(30));
        at = s.next();
        assert_eq!(s.answered(answer, at, EVEN), Next::GoOn);
    }
    let end = Next::End(EndReason::Unknown);
    assert_eq!(s.answered(UNKNOWN, s.next(), EVEN), end);
}

#[test]
fn one_unknown_probe_and_then_an_allowed_one_starts_the_count_again() {
    let now = Instant::now();
    let mut s = GrantSchedule::new(false, false, now, EVEN);
    for _ in 0..3 {
        assert_eq!(s.answered(UNKNOWN, s.next(), EVEN), Next::GoOn);
    }
    assert_eq!(s.answered(Ok(false), s.next(), EVEN), Next::GoOn);
    for _ in 0..3 {
        assert_eq!(s.answered(UNKNOWN, s.next(), EVEN), Next::GoOn);
    }
}

#[test]
fn a_day_without_a_check_ends_a_certificate_session_only() {
    let start = Instant::now();
    for has_grant in [true, false] {
        for certificate in [true, false] {
            let mut s = GrantSchedule::new(certificate, has_grant, start, EVEN);
            let mut ended = None;
            while s.next() < start + secs(25 * HOUR) {
                let now = s.next();
                if let Next::End(why) = s.answered(AWAY, now, EVEN) {
                    ended = Some((why, (now - start).as_secs() / 60));
                    break;
                }
            }
            let expected = certificate.then_some((EndReason::Unchecked, 24 * 60));
            assert_eq!(
                ended, expected,
                "certificate {certificate}, grant {has_grant}"
            );
        }
    }
}

#[test]
fn a_dropped_guard_ends_the_grant() {
    let now = Instant::now();
    let guard = GrantGuard::new(Some(grant(now)));
    let slot = guard.slot();
    assert!(slot.current().is_some() && !slot.has_ended());
    drop(guard);
    assert!(slot.current().is_none() && slot.has_ended());
    futures::executor::block_on(slot.wait_ended());
    assert!(!slot.store(grant(now)), "a late grant is not stored");
    assert!(slot.current().is_none());
}

#[test]
fn an_ended_session_keeps_no_guard() {
    let now = Instant::now();
    let holder = GrantHolder::default();
    assert!(matches!(holder.held(now), HeldGrant::Never));
    let first = GrantGuard::new(Some(grant(now)));
    let slot = first.slot();
    holder.attach(first, Box::new(|| ()));
    assert!(matches!(holder.held(now), HeldGrant::Live(_)));
    assert!(matches!(holder.held(now + secs(600)), HeldGrant::NotNow));
    holder.end();
    assert!(slot.has_ended());
    let late = GrantGuard::new(Some(grant(now)));
    let slot = late.slot();
    holder.attach(late, Box::new(|| ()));
    assert!(slot.has_ended(), "a guard that comes after the end");
}

#[test]
fn every_way_a_session_ends_ends_its_grant() {
    type End = fn(&Session);
    let ways: [(&str, End); 4] = [
        ("release", |s| {
            s.close();
        }),
        ("idle", |s| {
            s.runtime().expire_session(s.id());
        }),
        ("operator", |s| {
            let admin = crate::CancelReason::Admin;
            s.runtime().kill_session(s.id(), admin);
        }),
        ("dropped", |_| ()),
    ];
    for (way, end) in ways {
        let session = Session::new().unwrap();
        let guard = GrantGuard::new(Some(grant(Instant::now())));
        let slot = guard.slot();
        session.attach_grant(guard);
        assert!(matches!(session.held_grant(), HeldGrant::Live(_)));
        assert!(!slot.has_ended());
        end(&session);
        drop(session);
        assert!(slot.has_ended() && slot.current().is_none(), "{way}");
    }
}

#[test]
fn a_session_made_from_another_has_no_grant() {
    let session = Session::new().unwrap();
    session.attach_grant(GrantGuard::new(Some(grant(Instant::now()))));
    let child = session.new_session();
    assert!(matches!(child.held_grant(), HeldGrant::Never));
}

#[test]
fn a_refused_person_loses_the_open_session() {
    let session = Session::new().unwrap();
    let guard = GrantGuard::new(Some(grant(Instant::now())));
    let slot = guard.slot();
    session.attach_grant(guard);
    slot.refuse();
    let e = futures::executor::block_on(session.sql("SELECT 1")).unwrap_err();
    assert_eq!(e.error_class().name(), "INVALID_HANDLE.SESSION_CLOSED");
}

#[test]
fn a_refusal_ends_the_session_once_before_or_after_it_took_the_guard() {
    let now = Instant::now();
    for before in [true, false] {
        let ends = Arc::new(AtomicUsize::new(0));
        let holder = GrantHolder::default();
        let guard = GrantGuard::new(Some(grant(now)));
        let slot = guard.slot();
        if before {
            slot.refuse();
        }
        let count = Arc::clone(&ends);
        holder.attach(
            guard,
            Box::new(move || {
                count.fetch_add(1, Ordering::Relaxed);
            }),
        );
        slot.refuse();
        slot.refuse();
        assert_eq!(ends.load(Ordering::Relaxed), 1, "before {before}");
        assert!(slot.has_ended() && slot.current().is_none());
    }
}
