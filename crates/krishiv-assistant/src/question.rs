// SPDX-License-Identifier: Apache-2.0
//! What the calls of one question add up to: the queries that gave results, the bytes they may
//! read, and whether the model said it cannot answer.

use std::sync::{Mutex, MutexGuard, PoisonError};

/// The state of one question, shared by its calls, which may run at the same time.
#[derive(Debug)]
pub(crate) struct Question {
    max_scan_bytes: u64,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    queries: Vec<String>,
    reserved: u64,
    over_scan: bool,
    declined: bool,
    sent_back: u32,
}

impl Question {
    pub(crate) fn new(max_scan_bytes: u64) -> Self {
        Self {
            max_scan_bytes,
            state: Mutex::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes `bytes` from what the question may read, before the query runs, so that queries running
    /// together cannot pass the limit. The error is the text for the model.
    pub(crate) fn reserve(&self, bytes: u64) -> Result<(), String> {
        let mut state = self.state();
        let total = state.reserved.saturating_add(bytes);
        if total > self.max_scan_bytes {
            state.over_scan = true;
            return Err(format!(
                "-- not run: the queries of one question may read {} bytes together; {} are used and \
                 this query may read {bytes}. Answer from the results you have, ask for less data, \
                 or call cannot_answer\n",
                self.max_scan_bytes, state.reserved
            ));
        }
        state.reserved = total;
        Ok(())
    }

    /// Notes that `sql` returned its result. An earlier "cannot answer" no longer holds.
    pub(crate) fn answered_by(&self, sql: &str) {
        let mut state = self.state();
        state.declined = false;
        state.queries.push(sql.to_owned());
    }

    /// Notes that the model said it cannot answer.
    pub(crate) fn decline(&self) {
        self.state().declined = true;
    }

    pub(crate) fn declined(&self) -> bool {
        self.state().declined
    }

    pub(crate) fn queries(&self) -> Vec<String> {
        self.state().queries.clone()
    }

    /// The limit on the bytes read, if a query was refused over it.
    pub(crate) fn scan_limit_hit(&self) -> Option<u64> {
        self.state().over_scan.then_some(self.max_scan_bytes)
    }

    /// Whether the model may end its turn: a query returned a result, or it said it cannot answer.
    /// A no is counted.
    pub(crate) fn may_finish(&self) -> bool {
        let mut state = self.state();
        let done = state.declined || !state.queries.is_empty();
        if !done {
            state.sent_back = state.sent_back.saturating_add(1);
        }
        done
    }

    /// How often the model was told to go on.
    pub(crate) fn sent_back(&self) -> u32 {
        self.state().sent_back
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bytes_of_a_question_add_up_to_its_limit() {
        let question = Question::new(100);
        assert_eq!(question.reserve(60), Ok(()));
        assert!(question.reserve(41).is_err_and(|e| e.contains("100 bytes")));
        assert_eq!(question.scan_limit_hit(), Some(100));
        assert_eq!(
            question.reserve(40),
            Ok(()),
            "a refused query takes nothing"
        );
        assert!(question.reserve(u64::MAX).is_err());
    }

    #[test]
    fn a_result_after_a_decline_is_an_answer() {
        let question = Question::new(1);
        assert!(!question.may_finish());
        question.decline();
        assert!(question.may_finish());
        question.answered_by("SELECT 1");
        assert!(!question.declined() && question.may_finish());
        assert_eq!(question.sent_back(), 1);
    }
}
