// SPDX-License-Identifier: Apache-2.0
//! Tests of the HTTP sender: the state machine against a scripted transport, the production transport against a
//! loopback receiver.

use super::*;
use std::collections::VecDeque;
use std::io::{BufRead, BufReader};
use std::net::TcpListener;

/// What the scripted transport saw of one request.
#[derive(Debug, Clone)]
struct Seen {
    ring: String,
    from: String,
    to: String,
    key: String,
    body: String,
}

type Rule = Box<dyn Fn(&Seen) -> Option<Result<Reply, NoAnswer>> + Send + Sync>;

/// Answers from a queue first, then from the rule, then `200`.
#[derive(Clone, Default)]
struct Script {
    seen: Arc<Mutex<Vec<Seen>>>,
    queue: Arc<Mutex<VecDeque<Result<Reply, NoAnswer>>>>,
    rule: Arc<Mutex<Option<Rule>>>,
}

fn held<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn reply(status: u16) -> Result<Reply, NoAnswer> {
    Ok(Reply {
        status,
        retry_after: None,
    })
}

impl Script {
    fn answer(&self, r: Result<Reply, NoAnswer>) {
        self.queue.lock().unwrap().push_back(r);
    }
    fn rule(&self, f: impl Fn(&Seen) -> Option<Result<Reply, NoAnswer>> + Send + Sync + 'static) {
        *self.rule.lock().unwrap() = Some(Box::new(f));
    }
    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

impl Transport for Script {
    fn post(&self, request: &Request<'_>) -> Result<Reply, NoAnswer> {
        let seen = Seen {
            ring: request.ring.to_owned(),
            from: request.from.clone(),
            to: request.to.clone(),
            key: request.idempotency_key.clone(),
            body: String::from_utf8_lossy(request.body).into_owned(),
        };
        held(&self.seen).push(seen.clone());
        if let Some(r) = held(&self.queue).pop_front() {
            return r;
        }
        if let Some(rule) = held(&self.rule).as_ref()
            && let Some(r) = rule(&seen)
        {
            return r;
        }
        reply(200)
    }
}

struct Env {
    dir: tempfile::TempDir,
    prefix: PathBuf,
}

impl Env {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("events");
        std::fs::write(dir.path().join("token"), "secret-token\n").unwrap();
        Self { dir, prefix }
    }
    fn settings(&self, kinds: Kinds) -> Settings {
        Settings {
            endpoint: "https://receiver.invalid/ingest".to_owned(),
            token_file: self.dir.path().join("token"),
            ca_file: None,
            kinds,
            prefix: self.prefix.clone(),
        }
    }
    fn segment(&self, n: u64, text: &str) {
        std::fs::write(segment_file(&self.prefix, n), text).unwrap();
    }
    fn sender(&self, script: &Script) -> Sender<Script> {
        Sender::new(
            self.settings(Kinds::All),
            script.clone(),
            Arc::new(Counters::default()),
        )
        .unwrap()
    }
}

fn line(kind: &str, n: usize) -> String {
    format!("{{\"kind\":\"{kind}\",\"n\":{n}}}\n")
}

fn lines(kind: &str, count: usize) -> String {
    (0..count).map(|n| line(kind, n)).collect()
}

fn step_until_idle(sender: &mut Sender<Script>) {
    for _ in 0..50 {
        if sender.step() == Step::Idle {
            return;
        }
    }
    panic!("the sender never went idle");
}

#[test]
fn a_batch_is_posted_with_its_range_and_the_cursor_moves_and_is_saved() {
    let env = Env::new();
    let text = lines("finished", 3);
    env.segment(1, &text);
    let script = Script::default();
    let mut sender = env.sender(&script);
    assert_eq!(sender.step(), Step::Progress);
    let seen = script.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].from, "1:0");
    assert_eq!(seen[0].to, format!("1:{}", text.len()));
    assert_eq!(seen[0].body, text);
    assert_eq!(seen[0].key, sha256_hex(text.as_bytes()));
    assert_eq!(seen[0].ring, sender.cursor().ring);
    assert_eq!(sender.step(), Step::Idle);
    let saved = Cursor::load(&env.prefix).unwrap();
    assert_eq!(saved.offset, text.len() as u64);
    assert_eq!(saved.ring, seen[0].ring);
    assert_eq!(sender.counters.sent.load(Ordering::Relaxed), 3);
    assert!(sender.counters.last_success_ms.load(Ordering::Relaxed) > 0);
}

#[test]
fn a_receiver_that_is_down_loses_nothing() {
    let env = Env::new();
    env.segment(1, &lines("finished", 2));
    let script = Script::default();
    script.answer(Err(NoAnswer));
    script.answer(reply(503));
    let mut sender = env.sender(&script);
    assert!(matches!(sender.step(), Step::Backoff(_)));
    assert!(matches!(sender.step(), Step::Backoff(_)));
    assert_eq!(sender.cursor().offset, 0);
    assert_eq!(sender.step(), Step::Progress);
    let seen = script.seen();
    assert_eq!(seen.len(), 3);
    assert!(seen.iter().all(|s| s.from == "1:0" && s.to == seen[0].to));
}

#[test]
fn retry_after_is_honoured_up_to_ten_minutes() {
    let env = Env::new();
    env.segment(1, &lines("finished", 1));
    let script = Script::default();
    script.answer(Ok(Reply {
        status: 429,
        retry_after: Some(Duration::from_secs(7)),
    }));
    script.answer(Ok(Reply {
        status: 503,
        retry_after: Some(Duration::from_secs(86_400)),
    }));
    let mut sender = env.sender(&script);
    assert_eq!(sender.step(), Step::Backoff(Duration::from_secs(7)));
    assert_eq!(sender.step(), Step::Backoff(RETRY_AFTER_MAX));
}

#[test]
fn the_backoff_doubles_to_a_minute() {
    let env = Env::new();
    env.segment(1, &lines("finished", 1));
    let script = Script::default();
    script.rule(|_| Some(Err(NoAnswer)));
    let mut sender = env.sender(&script);
    let mut last = Duration::ZERO;
    for _ in 0..10 {
        let Step::Backoff(d) = sender.step() else {
            panic!("expected a backoff");
        };
        assert!(d >= last.min(BACKOFF_MAX), "{d:?} after {last:?}");
        assert!(d < BACKOFF_MAX + Duration::from_secs(1));
        last = d;
    }
    assert!(last >= BACKOFF_MAX);
}

#[test]
fn a_crash_between_the_answer_and_the_cursor_sends_the_batch_again_from_the_same_position() {
    let env = Env::new();
    env.segment(1, &lines("finished", 2));
    let script = Script::default();
    let mut first = env.sender(&script);
    // The cursor of a fresh sender is written only after a 2xx; drop it as a crash would.
    assert_eq!(first.step(), Step::Progress);
    drop(first);
    std::fs::remove_file(Cursor::path(&env.prefix)).unwrap();
    let mut second = env.sender(&script);
    assert_eq!(second.step(), Step::Progress);
    let seen = script.seen();
    assert_eq!(seen[0].from, seen[1].from);
    assert_eq!(seen[0].body, seen[1].body);
    // A new ring: the receiver starts over for it.
    assert_ne!(seen[0].ring, seen[1].ring);
}

#[test]
fn a_restart_with_new_lines_after_an_unanswered_batch_overlaps_the_positions() {
    let env = Env::new();
    let first = lines("finished", 2);
    env.segment(1, &first);
    let script = Script::default();
    script.answer(Err(NoAnswer));
    let mut a = env.sender(&script);
    assert!(matches!(a.step(), Step::Backoff(_)));
    drop(a);
    // The sender died with an unanswered batch (no cursor saved), and more lines arrived.
    let mut more = first.clone();
    more.push_str(&lines("finished", 2));
    env.segment(1, &more);
    let mut b = env.sender(&script);
    assert_eq!(b.step(), Step::Progress);
    let seen = script.seen();
    assert_eq!(seen[0].from, "1:0");
    assert_eq!(seen[1].from, "1:0");
    assert_eq!(seen[0].to, format!("1:{}", first.len()));
    assert_eq!(seen[1].to, format!("1:{}", more.len()));
    assert_eq!(seen[1].ring, b.cursor().ring);
}

#[test]
fn a_413_halves_the_batch_until_it_fits() {
    let env = Env::new();
    env.segment(1, &lines("finished", 8));
    let script = Script::default();
    script.rule(|s| (s.body.lines().count() > 2).then(|| reply(413)));
    let mut sender = env.sender(&script);
    step_until_idle(&mut sender);
    let sizes: Vec<usize> = script
        .seen()
        .iter()
        .map(|s| s.body.lines().count())
        .collect();
    assert_eq!(&sizes[..3], &[8, 4, 2]);
    assert_eq!(sender.counters.sent.load(Ordering::Relaxed), 8);
    assert_eq!(sender.counters.rejected.load(Ordering::Relaxed), 0);
}

#[test]
fn a_wrong_endpoint_moves_the_cursor_nowhere() {
    for status in [
        301_u16, 302, 307, 401, 403, 404, 405, 408, 410, 415, 418, 429, 500, 501, 503,
    ] {
        let env = Env::new();
        env.segment(1, &lines("finished", 3));
        let script = Script::default();
        script.rule(move |_| Some(reply(status)));
        let mut sender = env.sender(&script);
        for _ in 0..5 {
            assert!(matches!(sender.step(), Step::Backoff(_)), "status {status}");
        }
        assert_eq!(sender.cursor().offset, 0, "status {status}");
        assert_eq!(sender.counters.sent.load(Ordering::Relaxed), 0);
        assert_eq!(sender.counters.rejected.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn one_refused_line_between_good_ones_is_skipped_once_a_batch_was_accepted() {
    let env = Env::new();
    let mut text = lines("finished", 2);
    text.push_str("{\"kind\":\"finished\",\"n\":\"BAD\"}\n");
    text.push_str(&lines("finished", 2));
    env.segment(1, &text);
    let script = Script::default();
    // The first request, a one-line batch, is accepted so the receiver is known to work.
    let mut sender = env.sender(&script);
    sender.max_events = 1;
    assert_eq!(sender.step(), Step::Progress);
    sender.max_events = MAX_EVENTS;
    script.rule(|s| s.body.contains("BAD").then(|| reply(422)));
    step_until_idle(&mut sender);
    assert_eq!(sender.counters.rejected.load(Ordering::Relaxed), 1);
    assert_eq!(sender.counters.sent.load(Ordering::Relaxed), 4);
    assert_eq!(sender.cursor().offset, text.len() as u64);
}

#[test]
fn a_refused_line_is_held_while_nothing_was_ever_accepted() {
    let env = Env::new();
    env.segment(1, "{\"kind\":\"finished\",\"n\":\"BAD\"}\n");
    let script = Script::default();
    script.rule(|_| Some(reply(400)));
    let mut sender = env.sender(&script);
    for _ in 0..6 {
        assert!(matches!(sender.step(), Step::Backoff(_)));
    }
    assert_eq!(sender.cursor().offset, 0);
    assert_eq!(sender.counters.rejected.load(Ordering::Relaxed), 0);
}

#[test]
fn ten_refused_lines_stop_the_sender_at_the_fourth() {
    let env = Env::new();
    let mut text = lines("finished", 1);
    for n in 0..10 {
        text.push_str(&format!("{{\"kind\":\"finished\",\"n\":\"BAD{n}\"}}\n"));
    }
    env.segment(1, &text);
    let script = Script::default();
    let mut sender = env.sender(&script);
    sender.max_events = 1;
    assert_eq!(sender.step(), Step::Progress);
    sender.max_events = MAX_EVENTS;
    script.rule(|s| s.body.contains("BAD").then(|| reply(422)));
    let mut held = false;
    for _ in 0..40 {
        if matches!(sender.step(), Step::Backoff(_)) {
            held = true;
            break;
        }
    }
    assert!(held, "the sender never held the cursor");
    assert_eq!(sender.counters.rejected.load(Ordering::Relaxed), 3);
    // The first line and three refused ones are behind the cursor; the fourth is held.
    let held_at = sender.cursor().offset;
    let fourth = text
        .match_indices('\n')
        .nth(3)
        .map(|(i, _)| i as u64 + 1)
        .unwrap();
    assert_eq!(held_at, fourth);
    assert!(matches!(sender.step(), Step::Backoff(_)));
    assert_eq!(sender.cursor().offset, held_at);
    assert_eq!(sender.counters.rejected.load(Ordering::Relaxed), 3);
}

#[test]
fn a_segment_rotated_away_before_it_was_sent_is_counted_as_lost() {
    let env = Env::new();
    env.segment(1, &lines("finished", 1));
    let script = Script::default();
    let mut sender = env.sender(&script);
    std::fs::remove_file(segment_file(&env.prefix, 1)).unwrap();
    env.segment(3, &lines("finished", 2));
    env.segment(4, &lines("finished", 1));
    step_until_idle(&mut sender);
    assert_eq!(sender.counters.lost_segments.load(Ordering::Relaxed), 2);
    assert_eq!(sender.counters.sent.load(Ordering::Relaxed), 3);
    assert_eq!(sender.cursor().segment, 4);
}

#[test]
fn a_sent_segment_removed_before_a_restart_is_counted_as_lost() {
    let env = Env::new();
    env.segment(1, &lines("finished", 1));
    let script = Script::default();
    let mut sender = env.sender(&script);
    step_until_idle(&mut sender);
    drop(sender);
    std::fs::remove_file(segment_file(&env.prefix, 1)).unwrap();
    env.segment(2, &lines("finished", 1));
    let mut sender = env.sender(&script);
    step_until_idle(&mut sender);
    // The sender cannot know whether more was appended to segment 1 after it was read.
    assert_eq!(sender.counters.lost_segments.load(Ordering::Relaxed), 1);
    assert_eq!(sender.counters.sent.load(Ordering::Relaxed), 1);
    assert_eq!(sender.cursor().segment, 2);
}

#[test]
fn a_segment_removed_during_the_request_still_saves_its_head() {
    let env = Env::new();
    env.segment(1, &lines("finished", 1));
    let script = Script::default();
    let path = segment_file(&env.prefix, 1);
    script.rule(move |_| {
        let _ = std::fs::remove_file(&path);
        None
    });
    let mut sender = env.sender(&script);
    sender.step();
    assert!(sender.cursor().offset > 0);
    assert!(sender.cursor().head.is_some());
}

#[test]
fn an_emptied_directory_with_an_old_cursor_starts_again_with_a_new_ring() {
    let env = Env::new();
    Cursor {
        ring: "oldring".to_owned(),
        segment: 9,
        offset: 123,
        head: None,
    }
    .save(&env.prefix)
    .unwrap();
    env.segment(1, &lines("finished", 2));
    let script = Script::default();
    let mut sender = env.sender(&script);
    assert_eq!(sender.step(), Step::Progress);
    let seen = script.seen();
    assert_eq!(seen[0].from, "1:0");
    assert_ne!(seen[0].ring, "oldring");
}

#[test]
fn a_replaced_ring_starts_at_its_earliest_segment() {
    let env = Env::new();
    Cursor {
        ring: "oldring".to_owned(),
        segment: 3,
        offset: line("started", 0).len() as u64,
        head: Some(line("started", 0)),
    }
    .save(&env.prefix)
    .unwrap();
    for n in 1..=4 {
        env.segment(n, &lines("finished", 2));
    }
    let script = Script::default();
    let mut sender = env.sender(&script);
    step_until_idle(&mut sender);
    let seen = script.seen();
    let from: Vec<&str> = seen.iter().map(|s| s.from.as_str()).collect();
    assert_eq!(from, ["1:0", "2:0", "3:0", "4:0"]);
    assert_ne!(seen[0].ring, "oldring");
}

#[test]
fn a_segment_cut_back_by_a_failed_write_is_followed() {
    let env = Env::new();
    let first = lines("finished", 2);
    env.segment(1, &first);
    let script = Script::default();
    let mut sender = env.sender(&script);
    assert_eq!(sender.step(), Step::Progress);
    // The sink cut the file back and wrote other lines.
    let cut = &first[..line("finished", 0).len()];
    let mut text = cut.to_owned();
    text.push_str(&line("cancelled", 7));
    env.segment(1, &text);
    assert_eq!(sender.step(), Step::Progress);
    let seen = script.seen();
    assert_eq!(seen.len(), 2);
    assert!(seen[1].body.contains("cancelled"));
    assert_eq!(sender.cursor().offset, text.len() as u64);
}

#[test]
fn a_partial_last_line_waits_for_its_newline() {
    let env = Env::new();
    let whole = line("finished", 1);
    env.segment(1, &format!("{whole}{{\"kind\":\"fini"));
    let script = Script::default();
    let mut sender = env.sender(&script);
    assert_eq!(sender.step(), Step::Progress);
    assert_eq!(sender.step(), Step::Idle);
    assert_eq!(script.seen().len(), 1);
    assert_eq!(sender.cursor().offset, whole.len() as u64);
    env.segment(1, &format!("{whole}{{\"kind\":\"finished\"}}\n"));
    assert_eq!(sender.step(), Step::Progress);
    assert_eq!(script.seen().len(), 2);
}

#[test]
fn an_unterminated_tail_of_a_closed_segment_is_skipped_and_counted() {
    let env = Env::new();
    env.segment(1, &format!("{}{{\"kind\":\"fini", line("finished", 1)));
    env.segment(2, &line("finished", 2));
    let script = Script::default();
    let mut sender = env.sender(&script);
    step_until_idle(&mut sender);
    let seen = script.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[1].from, "2:0");
    assert_eq!(sender.cursor().segment, 2);
}

#[test]
fn usage_kinds_filter_lines_and_a_filtered_line_is_not_a_gap() {
    let env = Env::new();
    let text = format!(
        "{}{}{}{}",
        line("submitted", 0),
        line("finished", 1),
        line("started", 2),
        line("progress", 3)
    );
    env.segment(1, &text);
    let script = Script::default();
    let mut sender = Sender::new(
        env.settings(Kinds::Usage),
        script.clone(),
        Arc::new(Counters::default()),
    )
    .unwrap();
    step_until_idle(&mut sender);
    let seen = script.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].body.lines().count(), 2);
    assert_eq!(seen[0].from, "1:0");
    // The range covers the filtered lines too.
    assert_eq!(seen[0].to, format!("1:{}", text.len()));
}

#[test]
fn a_range_of_filtered_lines_only_moves_the_cursor_without_a_request() {
    let env = Env::new();
    env.segment(
        1,
        &format!("{}{}", line("submitted", 0), line("started", 1)),
    );
    let script = Script::default();
    let mut sender = Sender::new(
        env.settings(Kinds::Usage),
        script.clone(),
        Arc::new(Counters::default()),
    )
    .unwrap();
    step_until_idle(&mut sender);
    assert!(script.seen().is_empty());
    assert!(sender.cursor().offset > 0);
}

#[test]
fn a_batch_has_at_most_500_events_and_4_mib() {
    let env = Env::new();
    env.segment(1, &lines("finished", 1200));
    let script = Script::default();
    let mut sender = env.sender(&script);
    step_until_idle(&mut sender);
    let sizes: Vec<usize> = script
        .seen()
        .iter()
        .map(|s| s.body.lines().count())
        .collect();
    assert_eq!(sizes, vec![500, 500, 200]);
    // Big lines: the byte cap decides.
    let env = Env::new();
    let big = format!(
        "{{\"kind\":\"finished\",\"pad\":\"{}\"}}\n",
        "x".repeat(1 << 20)
    );
    env.segment(1, &big.repeat(6));
    let script = Script::default();
    let mut sender = env.sender(&script);
    step_until_idle(&mut sender);
    assert!(script.seen().iter().all(|s| s.body.len() <= MAX_BODY));
    assert_eq!(sender.counters.sent.load(Ordering::Relaxed), 6);
}

#[test]
fn a_second_sender_on_one_prefix_is_refused() {
    let env = Env::new();
    env.segment(1, &line("finished", 1));
    let script = Script::default();
    let first = env.sender(&script);
    let second = Sender::new(
        env.settings(Kinds::All),
        script.clone(),
        Arc::new(Counters::default()),
    );
    assert!(second.is_err());
    drop(first);
    assert!(
        Sender::new(
            env.settings(Kinds::All),
            script,
            Arc::new(Counters::default())
        )
        .is_ok()
    );
}

#[test]
fn an_unreadable_or_foreign_cursor_starts_again() {
    let env = Env::new();
    env.segment(2, &line("finished", 1));
    std::fs::write(Cursor::path(&env.prefix), "not json").unwrap();
    assert!(Cursor::load(&env.prefix).is_none());
    std::fs::write(
        Cursor::path(&env.prefix),
        r#"{"version":99,"ring":"r","segment":2,"offset":0}"#,
    )
    .unwrap();
    assert!(Cursor::load(&env.prefix).is_none());
    let script = Script::default();
    let mut sender = env.sender(&script);
    assert_eq!(sender.step(), Step::Progress);
    assert_eq!(script.seen()[0].from, "2:0");
}

#[test]
fn the_sink_thread_sends_and_a_stop_makes_a_last_attempt() {
    let env = Env::new();
    env.segment(1, &lines("finished", 2));
    let script = Script::default();
    let (posted, post) = std::sync::mpsc::channel();
    script.rule(move |_| {
        let _ = posted.send(());
        None
    });
    let sink = HttpSink::start_with(env.settings(Kinds::All), script).unwrap();
    assert!(!sink.accept(EventKindTag::Finished));
    post.recv().unwrap();
    // The count follows the reply: wait for the sender thread to record it.
    while sink.counters().sent.load(Ordering::Relaxed) < 2 {
        std::thread::yield_now();
    }
    assert_eq!(sink.counters().sent.load(Ordering::Relaxed), 2);
    // A line written just before shutdown is sent by the last attempt.
    let mut text = lines("finished", 2);
    text.push_str(&line("cancelled", 9));
    env.segment(1, &text);
    sink.flush();
    assert_eq!(sink.counters().sent.load(Ordering::Relaxed), 3);
    assert_eq!(Cursor::load(&env.prefix).unwrap().offset, text.len() as u64);
    assert!(format!("{sink:?}").contains("HttpSink"));
}

fn config(pairs: &[(&str, &str)]) -> Config {
    let (c, _) = Config::from_pairs(pairs.iter().copied()).unwrap();
    c
}

#[test]
fn the_settings_need_the_gate_the_endpoint_the_token_file_and_the_event_file() {
    let all = [
        ("krishiv.experimental.events.http", "true"),
        ("krishiv.events.http.endpoint", "https://r.example/ingest"),
        ("krishiv.events.http.tokenFile", "/run/token"),
        ("krishiv.events.file.path", "/var/events/e"),
    ];
    assert!(Settings::from_config(&config(&[])).unwrap().is_none());
    let s = Settings::from_config(&config(&all)).unwrap().unwrap();
    assert_eq!(s.kinds, Kinds::Usage);
    assert_eq!(s.prefix, PathBuf::from("/var/events/e"));
    for skip in 1..all.len() {
        let missing: Vec<_> = all
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != skip)
            .map(|(_, p)| *p)
            .collect();
        assert!(
            Settings::from_config(&config(&missing)).is_err(),
            "without {}",
            all[skip].0
        );
    }
    let mut with_ca = all.to_vec();
    with_ca.push(("krishiv.events.http.caFile", "/etc/ca.pem"));
    let s = Settings::from_config(&config(&with_ca)).unwrap().unwrap();
    assert_eq!(s.ca_file, Some(PathBuf::from("/etc/ca.pem")));
    let mut with_kinds = all.to_vec();
    with_kinds.push(("krishiv.events.http.kinds", "all"));
    assert_eq!(
        Settings::from_config(&config(&with_kinds))
            .unwrap()
            .unwrap()
            .kinds,
        Kinds::All
    );
    with_kinds.pop();
    with_kinds.push(("krishiv.events.http.kinds", "some"));
    assert!(Settings::from_config(&config(&with_kinds)).is_err());
}

#[test]
fn the_endpoint_is_https_or_loopback_http_without_user_info() {
    for ok in [
        "https://r.example/a",
        "http://127.0.0.1:9/a",
        "http://localhost/a",
        "http://[::1]:8080/a",
    ] {
        assert!(check_endpoint(ok).is_ok(), "{ok}");
    }
    for refused in [
        "http://r.example/a",
        "http://10.0.0.5/a",
        "https://user:pw@r.example/a",
        "https://user@r.example/a",
        "ftp://r.example/a",
        "not a url",
    ] {
        let e = check_endpoint(refused).unwrap_err().to_string();
        assert!(!e.contains("pw"), "{e}");
        assert!(!e.contains("r.example"), "{e}");
    }
}

#[test]
fn nothing_secret_is_in_debug_output() {
    let env = Env::new();
    env.segment(1, &line("finished", 1));
    let script = Script::default();
    let sink = HttpSink::start_with(env.settings(Kinds::All), script).unwrap();
    let shown = format!("{sink:?} {:?}", env.settings(Kinds::All));
    assert!(!shown.contains("secret-token"));
}

/// A one-shot receiver: answers each connection with the next status and records its head.
struct Receiver {
    url: String,
    heads: Arc<Mutex<Vec<String>>>,
}

fn receiver(statuses: Vec<(u16, Option<String>)>) -> Receiver {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/ingest", listener.local_addr().unwrap());
    let heads = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&heads);
    std::thread::spawn(move || {
        for (status, location) in statuses {
            let Ok((stream, _)) = listener.accept() else {
                return;
            };
            let mut reader = BufReader::new(stream);
            let mut head = String::new();
            let mut length = 0_usize;
            loop {
                let mut l = String::new();
                if reader.read_line(&mut l).unwrap_or(0) == 0 || l == "\r\n" {
                    break;
                }
                if let Some(v) = l.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = v.trim().parse().unwrap_or(0);
                }
                head.push_str(&l);
            }
            let mut body = vec![0_u8; length];
            reader.read_exact(&mut body).ok();
            head.push_str(&String::from_utf8_lossy(&body));
            seen.lock().unwrap().push(head);
            let extra = location.map_or_else(String::new, |l| format!("Location: {l}\r\n"));
            let answer = format!(
                "HTTP/1.1 {status} X\r\n{extra}Retry-After: 3\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            reader.get_mut().write_all(answer.as_bytes()).ok();
        }
    });
    Receiver { url, heads }
}

fn request<'a>(body: &'a [u8]) -> Request<'a> {
    Request {
        ring: "ring1",
        from: "1:0".to_owned(),
        to: "1:10".to_owned(),
        idempotency_key: "key1".to_owned(),
        body,
    }
}

#[test]
fn the_transport_posts_the_headers_and_reads_the_token_again_for_each_request() {
    let env = Env::new();
    let rx = receiver(vec![(200, None), (429, None)]);
    let mut settings = env.settings(Kinds::All);
    settings.endpoint = rx.url;
    let transport = Reqwest::new(&settings).unwrap();
    let r = transport.post(&request(b"{\"a\":1}\n")).unwrap();
    assert_eq!(r.status, 200);
    std::fs::write(env.dir.path().join("token"), "renewed-token").unwrap();
    let r = transport.post(&request(b"{\"a\":2}\n")).unwrap();
    assert_eq!(r.status, 429);
    assert_eq!(r.retry_after, Some(Duration::from_secs(3)));
    let heads = rx.heads.lock().unwrap().clone();
    let first = heads[0].to_ascii_lowercase();
    assert!(first.starts_with("post /ingest"));
    assert!(first.contains("authorization: bearer secret-token"));
    assert!(first.contains("content-type: application/x-ndjson"));
    assert!(first.contains("krishiv-ring: ring1"));
    assert!(first.contains("krishiv-from: 1:0"));
    assert!(first.contains("krishiv-to: 1:10"));
    assert!(first.contains("idempotency-key: key1"));
    assert!(first.ends_with("{\"a\":1}\n"));
    assert!(
        heads[1]
            .to_ascii_lowercase()
            .contains("bearer renewed-token")
    );
}

#[test]
fn a_redirect_is_not_followed() {
    let env = Env::new();
    let target = receiver(vec![(200, None)]);
    let rx = receiver(vec![(307, Some(target.url.clone()))]);
    let mut settings = env.settings(Kinds::All);
    settings.endpoint = rx.url;
    let transport = Reqwest::new(&settings).unwrap();
    assert_eq!(transport.post(&request(b"x\n")).unwrap().status, 307);
    std::thread::sleep(Duration::from_millis(200));
    assert!(target.heads.lock().unwrap().is_empty());
}

#[test]
fn a_missing_token_file_or_an_unreachable_receiver_is_no_answer() {
    let env = Env::new();
    let mut settings = env.settings(Kinds::All);
    // A port nobody listens on.
    let dead = TcpListener::bind("127.0.0.1:0").unwrap();
    settings.endpoint = format!("http://{}/ingest", dead.local_addr().unwrap());
    drop(dead);
    let transport = Reqwest::new(&settings).unwrap();
    assert_eq!(transport.post(&request(b"x\n")).unwrap_err(), NoAnswer);
    std::fs::remove_file(env.dir.path().join("token")).unwrap();
    assert_eq!(transport.post(&request(b"x\n")).unwrap_err(), NoAnswer);
}

#[test]
fn a_ca_file_that_is_missing_or_not_pem_refuses_startup() {
    let env = Env::new();
    let mut settings = env.settings(Kinds::All);
    settings.ca_file = Some(env.dir.path().join("absent.pem"));
    assert!(Reqwest::new(&settings).is_err());
    std::fs::write(env.dir.path().join("bad.pem"), "no certificates here").unwrap();
    settings.ca_file = Some(env.dir.path().join("bad.pem"));
    assert!(Reqwest::new(&settings).is_err());
}

#[test]
fn a_reused_segment_number_with_new_files_starts_a_new_ring() {
    let env = Env::new();
    env.segment(1, &lines("finished", 3));
    let script = Script::default();
    let mut sender = env.sender(&script);
    step_until_idle(&mut sender);
    let old_ring = sender.cursor().ring.clone();
    let offset = sender.cursor().offset;
    drop(sender);
    // The files were deleted and the writer started again at the same number, with other lines and a longer file.
    env.segment(
        1,
        &format!(
            "{{\"kind\":\"started\",\"n\":99}}\n{}",
            lines("finished", 5)
        ),
    );
    assert!(
        std::fs::metadata(segment_file(&env.prefix, 1))
            .unwrap()
            .len()
            > offset
    );
    let script = Script::default();
    let mut sender = env.sender(&script);
    step_until_idle(&mut sender);
    assert_ne!(sender.cursor().ring, old_ring);
    assert_eq!(script.seen()[0].from, "1:0");
}

#[test]
fn a_line_over_the_body_limit_is_skipped_and_counted() {
    let env = Env::new();
    let huge = format!(
        "{{\"kind\":\"finished\",\"pad\":\"{}\"}}\n",
        "x".repeat(MAX_BODY + 10)
    );
    env.segment(1, &format!("{huge}{}", lines("finished", 2)));
    let script = Script::default();
    let mut sender = env.sender(&script);
    step_until_idle(&mut sender);
    assert_eq!(sender.counters.sent.load(Ordering::Relaxed), 2);
}

#[test]
fn a_segment_removed_after_part_of_it_was_sent_is_finished_from_the_held_file() {
    let env = Env::new();
    env.segment(1, &lines("finished", 2));
    let script = Script::default();
    let mut sender = env.sender(&script);
    step_until_idle(&mut sender);
    // Written before rotation removed the segment, after the last read.
    let mut text = lines("finished", 2);
    text.push_str(&line("cancelled", 9));
    env.segment(1, &text);
    env.segment(2, &lines("finished", 1));
    std::fs::remove_file(segment_file(&env.prefix, 1)).unwrap();
    step_until_idle(&mut sender);
    assert_eq!(sender.counters.lost_segments.load(Ordering::Relaxed), 0);
    assert_eq!(sender.counters.sent.load(Ordering::Relaxed), 4);
}

#[cfg(feature = "events-http")]
#[test]
fn retry_after_is_seconds_or_an_http_date() {
    // Sun, 06 Nov 1994 08:49:37 GMT
    let now = UNIX_EPOCH + Duration::from_secs(784_111_777);
    let parse = |v| parse_retry_after(v, now);
    assert_eq!(parse(" 120 "), Some(Duration::from_secs(120)));
    assert_eq!(
        parse("Sun, 06 Nov 1994 08:50:37 GMT"),
        Some(Duration::from_secs(60))
    );
    assert_eq!(parse("Sun, 06 Nov 1994 08:00:00 GMT"), Some(Duration::ZERO));
    assert_eq!(parse("soon"), None);
}
