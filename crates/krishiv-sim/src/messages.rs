// SPDX-License-Identifier: Apache-2.0
//! Message faults: a relay in front of each worker's server that loses,
//! repeats or holds back single messages.
//!
//! [`What`](crate::What)'s partitions cut a link for every message on it;
//! the bugs that lose or double rows need one message to go wrong while the
//! others arrive: an answer lost after the call took effect, a request that
//! arrives twice. [`Messages`] holds the rules, counts every request the
//! cluster's workers get, and keeps a line with the simulated time for each,
//! so it is also the run's timed trace. It lives outside the hosts: a crash
//! does not reset it.
//!
//! The relay reads whole messages and knows only their framing, so it passes
//! on request kinds it has no name for ([`Kind::Other`]).

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use krishiv_common::error::KrishivError;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use turmoil::net::{TcpListener, TcpStream};

use crate::internal;
use crate::task::decode_task;
use crate::wire::Request;

/// The port a worker's own server listens on behind its relay.
pub(crate) const BACKEND_PORT: u16 = 7170;

/// The largest message the relay passes on (the servers' own limit).
const MAX_MESSAGE: usize = 1 << 28;

/// The kind byte of a reply that another one follows ([`Reply::Frame`](crate::wire::Reply::Frame)).
const FRAME: u8 = 3;

/// A kind of request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// Run a map task.
    Run,
    /// Read one reduce partition of a map output.
    Fetch,
    /// Drop a finished job's map outputs.
    Release,
    /// Any other request.
    Other,
}

/// What happens to a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Effect {
    /// The worker never sees the request; the connection breaks.
    LoseRequest,
    /// The worker does what it was asked, then the connection breaks before
    /// the last message of the answer (a fetch lacks its end).
    LoseAnswer,
    /// The worker gets the request again this many milliseconds after the
    /// first copy; nobody reads the second answer.
    Twice(u64),
    /// The request arrives this many milliseconds late.
    Hold(u64),
    /// The last message of the answer arrives this many milliseconds late.
    HoldAnswer(u64),
    /// Planted break: the first batch of a fetched partition is left out.
    /// Rows are lost and nobody is told: a run's checks must notice.
    SkipFrame,
    /// Planted break: the first batch of a fetched partition arrives twice.
    /// Rows are doubled and nobody is told: a run's checks must notice.
    RepeatFrame,
}

/// What happens to the requests of one kind whose numbers (from 0, over all
/// workers) are `from..to`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageRule {
    /// The kind of request.
    pub kind: Kind,
    /// The first request it applies to.
    pub from: u64,
    /// The first request it no longer applies to.
    pub to: u64,
    /// What happens.
    pub effect: Effect,
}

#[derive(Debug, Default)]
struct State {
    /// Requests so far, per kind.
    counts: [u64; 4],
    /// Rules that were applied.
    applied: u64,
    log: Vec<String>,
}

/// The message faults of one run, and its message trace (see the module
/// docs). Clones share their state.
#[derive(Debug, Clone)]
pub struct Messages {
    rules: Arc<[MessageRule]>,
    /// The simulated time after which no rule applies.
    until: Duration,
    state: Arc<Mutex<State>>,
}

impl Messages {
    /// `rules`, applied until the simulated time `until`. The first rule
    /// that names a request decides.
    #[must_use]
    pub fn new(rules: &[MessageRule], until: Duration) -> Self {
        Self {
            rules: rules.into(),
            until,
            state: Arc::default(),
        }
    }

    /// The messages so far, a line each with the simulated time in
    /// microseconds, the worker, the request and what became of it.
    #[must_use]
    pub fn log(&self) -> Vec<String> {
        self.locked(|s| s.log.clone())
    }

    /// How many requests of `kind` the workers got so far.
    #[must_use]
    pub fn count(&self, kind: Kind) -> u64 {
        self.locked(|s| s.counts.get(kind as usize).copied().unwrap_or(0))
    }

    /// How many messages a rule was applied to so far.
    #[must_use]
    pub fn applied(&self) -> u64 {
        self.locked(|s| s.applied)
    }

    fn locked<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        f(&mut self.state.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Logs a line at the current simulated time.
    fn note(&self, line: impl fmt::Display) {
        let at = now().as_micros();
        self.locked(|s| s.log.push(format!("{at} {line}")));
    }

    /// Counts and logs a request, and says what happens to it.
    fn arrive(&self, host: &str, raw: &[u8]) -> (String, Option<Effect>) {
        let (kind, ids) = describe(raw);
        let number = self.locked(|s| {
            s.counts.get_mut(kind as usize).map_or(0, |n| {
                *n += 1;
                *n - 1
            })
        });
        let effect = (now() < self.until)
            .then(|| {
                self.rules
                    .iter()
                    .find(|r| r.kind == kind && (r.from..r.to).contains(&number))
                    .map(|r| r.effect)
            })
            .flatten();
        let name = format!("{host} {kind:?} {number} {ids}");
        match effect {
            Some(e) => {
                self.locked(|s| s.applied += 1);
                self.note(format_args!("{name}: arrives, fault: {e:?}"));
            }
            None => self.note(format_args!("{name}: arrives")),
        }
        (name, effect)
    }
}

/// The simulated time since the run's start.
fn now() -> Duration {
    turmoil::sim_elapsed().unwrap_or_default()
}

/// A request's kind and ids.
fn describe(mut raw: &[u8]) -> (Kind, String) {
    // `Request::read` on bytes in memory never waits: one poll finishes it.
    let parsed = futures::FutureExt::now_or_never(Request::read(&mut raw));
    match parsed {
        Some(Ok(Request::Run { job, task, .. })) => {
            let ids = decode_task(&task).map_or_else(
                |_| "unreadable task".to_owned(),
                |(t, _)| {
                    format!(
                        "stage {} task {} attempt {}",
                        t.stage, t.partition, t.attempt
                    )
                },
            );
            (Kind::Run, format!("job {job} {ids}"))
        }
        Some(Ok(Request::Fetch {
            job,
            exchange,
            stage_attempt,
            map,
            reduce,
        })) => (
            Kind::Fetch,
            format!(
                "job {job} exchange {exchange} stage attempt {stage_attempt} map {map} reduce {reduce}"
            ),
        ),
        Some(Ok(Request::Release { job })) => (Kind::Release, format!("job {job}")),
        _ => (Kind::Other, String::new()),
    }
}

/// One whole message, its length prefix included; `None` when the peer is
/// gone.
async fn read_raw(from: &mut TcpStream) -> Option<Vec<u8>> {
    let mut len = [0; 4];
    from.read_exact(&mut len).await.ok()?;
    let body = usize::try_from(u32::from_le_bytes(len)).ok()?;
    if body == 0 || body > MAX_MESSAGE {
        return None;
    }
    let mut raw = vec![0; 4 + body];
    let (head, rest) = raw.split_at_mut(4);
    head.copy_from_slice(&len);
    from.read_exact(rest).await.ok()?;
    Some(raw)
}

async fn write_raw(to: &mut TcpStream, raw: &[u8]) -> Option<()> {
    to.write_all(raw).await.ok()?;
    to.flush().await.ok()
}

/// A connection to this host's own server with `request` sent.
async fn ask_backend(request: &[u8]) -> Option<TcpStream> {
    let mut stream = TcpStream::connect(("127.0.0.1", BACKEND_PORT)).await.ok()?;
    write_raw(&mut stream, request).await?;
    Some(stream)
}

/// Passes the requests that reach `host` on `port` to its server on
/// [`BACKEND_PORT`], under `messages`' rules.
///
/// # Errors
/// The port not binding.
pub(crate) async fn relay(host: String, port: u16, messages: Messages) -> Result<(), KrishivError> {
    // As without a relay: a worker refuses connections until its tables are
    // open and its server listens.
    while TcpStream::connect(("127.0.0.1", BACKEND_PORT))
        .await
        .is_err()
    {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let listener = TcpListener::bind(("0.0.0.0", port))
        .await
        .map_err(|e| internal(format!("{host}: relay: bind: {e}")))?;
    loop {
        let (stream, _) = listener
            .accept()
            .await
            .map_err(|e| internal(format!("{host}: relay: accept: {e}")))?;
        let (host, messages) = (host.clone(), messages.clone());
        tokio::spawn(async move {
            // A connection that breaks is the requester's error.
            let _ = pass(&host, stream, &messages).await;
        });
    }
}

/// Passes one request and its answer.
async fn pass(host: &str, mut asker: TcpStream, messages: &Messages) -> Option<()> {
    let request = read_raw(&mut asker).await?;
    let (name, effect) = messages.arrive(host, &request);
    let ms = Duration::from_millis;
    match effect {
        Some(Effect::LoseRequest) => return None,
        Some(Effect::Hold(wait)) => tokio::time::sleep(ms(wait)).await,
        Some(Effect::Twice(wait)) => {
            let (copy, name, messages) = (request.clone(), name.clone(), messages.clone());
            tokio::spawn(async move {
                tokio::time::sleep(ms(wait)).await;
                messages.note(format_args!("{name}: second copy arrives"));
                let mut server = ask_backend(&copy).await?;
                while read_raw(&mut server).await?.get(4) == Some(&FRAME) {}
                messages.note(format_args!("{name}: second copy answered"));
                Some(())
            });
        }
        _ => {}
    }
    let mut server = ask_backend(&request).await?;
    let (mut frames, mut bytes) = (0_u64, 0);
    loop {
        let Some(reply) = read_raw(&mut server).await else {
            messages.note(format_args!("{name}: the server hung up"));
            return None;
        };
        bytes += reply.len();
        if reply.get(4) == Some(&FRAME) {
            frames += 1;
            let copies = match effect {
                Some(Effect::SkipFrame) if frames == 1 => 0,
                Some(Effect::RepeatFrame) if frames == 1 => 2,
                _ => 1,
            };
            for _ in 0..copies {
                write_raw(&mut asker, &reply).await?;
            }
            continue;
        }
        match effect {
            Some(Effect::LoseAnswer) => {
                messages.note(format_args!("{name}: answered, the answer is lost"));
                return None;
            }
            Some(Effect::HoldAnswer(wait)) => tokio::time::sleep(ms(wait)).await,
            _ => {}
        }
        let sent = write_raw(&mut asker, &reply).await;
        let kind = reply.get(4).copied().unwrap_or_default();
        messages.note(format_args!(
            "{name}: answer {kind}, {frames} frames, {bytes} bytes{}",
            if sent.is_some() { "" } else { ", nobody there" }
        ));
        return sent;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing;
    use crate::wire::Reply;

    /// A world whose `worker-0` has a relay in front of a server that
    /// answers a fetch with two frames and an end, anything else with
    /// `Done`; `seen` counts the requests the server got.
    fn ask(rules: &[MessageRule], request: Request) -> (Result<Vec<Reply>, String>, usize) {
        let messages = Messages::new(rules, Duration::from_secs(60));
        let seen = Arc::new(Mutex::new(0));
        let mut sim = testing::sim();
        let (count, relayed) = (Arc::clone(&seen), messages.clone());
        sim.host("worker-0", move || {
            let (count, messages) = (Arc::clone(&count), relayed.clone());
            async move {
                let server = async {
                    let listener = TcpListener::bind(("0.0.0.0", BACKEND_PORT)).await?;
                    loop {
                        let (mut s, _) = listener.accept().await?;
                        let count = Arc::clone(&count);
                        tokio::spawn(async move {
                            // The relay's probe sends nothing.
                            let Ok(r) = Request::read(&mut s).await else {
                                return;
                            };
                            *count.lock().unwrap() += 1;
                            if matches!(r, Request::Fetch { .. }) {
                                Reply::Frame(vec![1]).write(&mut s).await.unwrap();
                                Reply::Frame(vec![2]).write(&mut s).await.unwrap();
                                Reply::End.write(&mut s).await.unwrap();
                            } else {
                                Reply::done().write(&mut s).await.unwrap();
                            }
                        });
                    }
                    #[expect(unreachable_code, reason = "names the block's type")]
                    Ok::<(), Box<dyn std::error::Error>>(())
                };
                let relay = async {
                    relay("worker-0".to_owned(), testing::PORT, messages)
                        .await
                        .map_err(Into::into)
                };
                futures::future::try_join(server, relay).await.map(|_| ())
            }
        });
        let out = Arc::new(Mutex::new(Ok(Vec::new())));
        let answer = Arc::clone(&out);
        sim.client("asker", async move {
            let mut s = loop {
                match TcpStream::connect(("worker-0", testing::PORT)).await {
                    Ok(s) => break s,
                    Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
                }
            };
            request.write(&mut s).await?;
            let mut replies = Vec::new();
            let got = loop {
                match Reply::read(&mut s).await {
                    Ok(r) => {
                        let more = matches!(r, Reply::Frame(_));
                        replies.push(r);
                        if !more {
                            break Ok(replies);
                        }
                    }
                    Err(e) => break Err(e.message().to_string()),
                }
            };
            *answer.lock().unwrap() = got;
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(())
        });
        sim.run().unwrap();
        assert_eq!(messages.applied(), rules.len() as u64);
        let (got, seen) = (out.lock().unwrap().clone(), *seen.lock().unwrap());
        (got, seen)
    }

    fn fetch() -> Request {
        Request::Fetch {
            job: 1,
            exchange: 2,
            stage_attempt: 0,
            map: 3,
            reduce: 4,
        }
    }

    fn first(kind: Kind, effect: Effect) -> [MessageRule; 1] {
        [MessageRule {
            kind,
            from: 0,
            to: 1,
            effect,
        }]
    }

    fn frames(ids: &[u8]) -> Vec<Reply> {
        let frames = ids.iter().map(|i| Reply::Frame(vec![*i]));
        frames.chain([Reply::End]).collect()
    }

    #[test]
    fn without_a_rule_the_answer_passes_whole() {
        assert_eq!(ask(&[], fetch()), (Ok(frames(&[1, 2])), 1));
        let release = Request::Release { job: 1 };
        assert_eq!(ask(&[], release), (Ok(vec![Reply::done()]), 1));
    }

    #[test]
    fn a_lost_request_does_nothing_and_a_lost_answer_did_it() {
        let (got, seen) = ask(&first(Kind::Fetch, Effect::LoseRequest), fetch());
        assert!(got.unwrap_err().contains("simulated network"));
        assert_eq!(seen, 0);
        let (got, seen) = ask(&first(Kind::Fetch, Effect::LoseAnswer), fetch());
        assert!(got.unwrap_err().contains("simulated network"));
        assert_eq!(seen, 1);
    }

    #[test]
    fn a_repeated_request_reaches_the_server_twice_and_answers_once() {
        let release = Request::Release { job: 1 };
        let got = ask(&first(Kind::Release, Effect::Twice(20)), release);
        assert_eq!(got, (Ok(vec![Reply::done()]), 2));
    }

    #[test]
    fn held_messages_arrive() {
        for effect in [Effect::Hold(300), Effect::HoldAnswer(300)] {
            let got = ask(&first(Kind::Fetch, effect), fetch());
            assert_eq!(got, (Ok(frames(&[1, 2])), 1), "{effect:?}");
        }
    }

    #[test]
    fn the_planted_breaks_lose_and_double_a_frame() {
        let got = ask(&first(Kind::Fetch, Effect::SkipFrame), fetch());
        assert_eq!(got, (Ok(frames(&[2])), 1));
        let got = ask(&first(Kind::Fetch, Effect::RepeatFrame), fetch());
        assert_eq!(got, (Ok(frames(&[1, 1, 2])), 1));
    }

    #[test]
    fn a_rule_ends_with_its_time_and_applies_to_its_kind_and_numbers() {
        let rule = first(Kind::Run, Effect::LoseAnswer);
        let messages = Messages::new(&rule, Duration::from_secs(1));
        // An unknown kind of request, as a later version may send.
        let (name, effect) = messages.arrive("w", &[2, 0, 0, 0, 99, 0]);
        assert_eq!((name.as_str(), effect), ("w Other 0 ", None));
        assert_eq!(messages.count(Kind::Other), 1);
        let run = [
            &[14, 0, 0, 0, 1][..],
            &7_u64.to_le_bytes(),
            &[0, 0, 0, 0, 255],
        ]
        .concat();
        let (name, effect) = messages.arrive("w", &run);
        assert_eq!(name, "w Run 0 job 7 unreadable task");
        assert_eq!(effect, Some(Effect::LoseAnswer));
        assert_eq!(messages.arrive("w", &run).1, None);
        let over = Messages::new(&rule, Duration::ZERO);
        assert_eq!(over.arrive("w", &run).1, None);
        assert_eq!((over.count(Kind::Run), over.applied()), (1, 0));
    }
}
