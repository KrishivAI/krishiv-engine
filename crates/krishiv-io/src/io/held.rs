// SPDX-License-Identifier: Apache-2.0
//! [`Held`]: what a metadata read returned, together with the memory reserved for it.

use krishiv_memory::Reservation;

/// What a metadata read returned (footer bytes, a listing), with the memory it holds reserved
/// from the query's pool (when the context has one, [`IoContext::with_memory`]); released when
/// dropped. Data reads are reserved by the scan instead.
///
/// [`IoContext::with_memory`]: super::IoContext::with_memory
#[derive(Debug, Default)]
pub struct Held<T> {
    // Dropped in this order: the memory is given back once it is free.
    value: T,
    _reservation: Option<Reservation>,
}

impl<T> Held<T> {
    /// `value`, whose memory `reservation` counts.
    pub(super) fn new(value: T, reservation: Option<Reservation>) -> Self {
        Self {
            value,
            _reservation: reservation,
        }
    }

    /// `f` of the value, under the same reservation: `f` must not make it larger.
    pub(super) fn map<U>(self, f: impl FnOnce(T) -> U) -> Held<U> {
        Held::new(f(self.value), self._reservation)
    }
}

impl<T> std::ops::Deref for Held<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T> IntoIterator for Held<Vec<T>> {
    type Item = T;
    type IntoIter = HeldIntoIter<T>;
    fn into_iter(self) -> HeldIntoIter<T> {
        HeldIntoIter {
            items: self.value.into_iter(),
            _reservation: self._reservation,
        }
    }
}

impl<'a, T> IntoIterator for &'a Held<Vec<T>> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.value.iter()
    }
}

/// The items of a [`Held`] list. The whole list stays reserved until the iterator is dropped.
#[derive(Debug)]
pub struct HeldIntoIter<T> {
    items: std::vec::IntoIter<T>,
    _reservation: Option<Reservation>,
}

impl<T> Iterator for HeldIntoIter<T> {
    type Item = T;
    fn next(&mut self) -> Option<T> {
        self.items.next()
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.items.size_hint()
    }
}

impl<T> ExactSizeIterator for HeldIntoIter<T> {}
