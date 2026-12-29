// SPDX-License-Identifier: Apache-2.0
//! The call log in memory: the answers of one query, or of one session.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use super::runtime::{Answer, CallKey, CallLog};

/// How much a log keeps by default, counted in bytes of identity, input and answer.
const LOG_MAX_BYTES: usize = 64 << 20;

/// A panic while the lock was held leaves whole entries behind, so the content is still good.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Answers kept in memory, up to a number of bytes. The oldest go first.
pub struct MemoryCallLog {
    max_bytes: usize,
    entries: Mutex<Entries>,
}

#[derive(Default)]
struct Entries {
    answers: HashMap<Arc<CallKey>, Answer>,
    /// The keys of `answers`, the oldest first.
    order: VecDeque<Arc<CallKey>>,
    bytes: usize,
}

impl Default for MemoryCallLog {
    fn default() -> Self {
        Self::with_max_bytes(LOG_MAX_BYTES)
    }
}

impl MemoryCallLog {
    /// An empty log that keeps up to `max_bytes` of identity, input and answer. An entry larger than that is not
    /// kept.
    pub fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            entries: Mutex::default(),
        }
    }
}

impl fmt::Debug for MemoryCallLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Sizes only: keys and answers hold the user's text.
        let entries = lock(&self.entries);
        f.debug_struct("MemoryCallLog")
            .field("answers", &entries.answers.len())
            .field("bytes", &entries.bytes)
            .finish_non_exhaustive()
    }
}

/// The identity counts for every entry that holds it, shared or not: the log may keep less, never more.
fn entry_bytes(key: &CallKey, answer: &Answer) -> usize {
    let key = key.identity.len().saturating_add(key.input.len());
    key.saturating_add(answer.bytes())
}

impl CallLog for MemoryCallLog {
    fn get(&self, key: &CallKey) -> Option<Answer> {
        lock(&self.entries).answers.get(key).cloned()
    }

    fn put(&self, key: &CallKey, answer: &Answer) {
        let bytes = entry_bytes(key, answer);
        if bytes > self.max_bytes {
            return;
        }
        let mut entries = lock(&self.entries);
        // Two tasks may ask the same thing at the same time. The first answer stays, so later reads agree.
        if entries.answers.contains_key(key) {
            return;
        }
        while entries.bytes.saturating_add(bytes) > self.max_bytes {
            let Some(oldest) = entries.order.pop_front() else {
                break;
            };
            if let Some(gone) = entries.answers.remove(&oldest) {
                entries.bytes = entries.bytes.saturating_sub(entry_bytes(&oldest, &gone));
            }
        }
        let key = Arc::new(key.clone());
        entries.order.push_back(Arc::clone(&key));
        entries.answers.insert(key, answer.clone());
        entries.bytes = entries.bytes.saturating_add(bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krishiv_ai_sdk::{Completion, TokenUsage};
    use krishiv_plan::AiFunction;

    fn key(input: &str) -> CallKey {
        CallKey {
            provider: "p".into(),
            model: "m".into(),
            version: None,
            dimension: None,
            function: AiFunction::Complete,
            identity: "".into(),
            input: input.into(),
        }
    }

    fn text(answer: &str) -> Answer {
        Answer::Text(Completion::new(answer.to_owned(), TokenUsage::default()))
    }

    fn logged(log: &MemoryCallLog, input: &str) -> Option<String> {
        match log.get(&key(input)) {
            Some(Answer::Text(answer)) => Some(answer.text),
            _ => None,
        }
    }

    #[test]
    fn an_answer_is_found_under_its_whole_key() {
        let log = MemoryCallLog::default();
        log.put(&key("a"), &text("one"));
        assert_eq!(logged(&log, "a").as_deref(), Some("one"));
        assert_eq!(logged(&log, "b"), None);
        let other = CallKey {
            version: Some("2".into()),
            ..key("a")
        };
        assert!(log.get(&other).is_none());
    }

    #[test]
    fn the_first_of_two_answers_stays() {
        let log = MemoryCallLog::default();
        log.put(&key("a"), &text("one"));
        log.put(&key("a"), &text("two"));
        assert_eq!(logged(&log, "a").as_deref(), Some("one"));
        assert_eq!(lock(&log.entries).order.len(), 1);
    }

    #[test]
    fn the_oldest_answers_make_room() {
        let one = entry_bytes(&key("a"), &text("1"));
        let log = MemoryCallLog::with_max_bytes(2 * one);
        for input in ["a", "b", "c"] {
            log.put(&key(input), &text("1"));
        }
        assert_eq!(logged(&log, "a"), None);
        assert!(logged(&log, "b").is_some() && logged(&log, "c").is_some());
        assert_eq!(lock(&log.entries).bytes, 2 * one);
    }

    #[test]
    fn an_answer_over_the_limit_is_not_kept_and_removes_nothing() {
        let log = MemoryCallLog::with_max_bytes(entry_bytes(&key("a"), &text("1")));
        log.put(&key("a"), &text("1"));
        log.put(&key("b"), &text("a longer answer"));
        assert!(logged(&log, "a").is_some());
        assert_eq!(logged(&log, "b"), None);
    }

    #[test]
    fn the_identity_in_a_key_counts_against_the_limit() {
        let long = |input: &str| CallKey {
            identity: "p".repeat(100).into(),
            ..key(input)
        };
        let answer = text("1").bytes();
        // Room for one entry with its identity, not for two.
        let log = MemoryCallLog::with_max_bytes(answer + 150);
        log.put(&long("a"), &text("1"));
        log.put(&long("b"), &text("1"));
        assert!(log.get(&long("a")).is_none());
        assert!(log.get(&long("b")).is_some());
        assert_eq!(lock(&log.entries).bytes, answer + 101);
    }

    #[test]
    fn debug_shows_no_text() {
        let log = MemoryCallLog::default();
        log.put(&key("my question"), &text("my answer"));
        let shown = format!("{log:?}");
        assert!(
            !shown.contains("question") && !shown.contains("my answer"),
            "{shown}"
        );
    }
}
