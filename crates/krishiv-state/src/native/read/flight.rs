// SPDX-License-Identifier: Apache-2.0
//! Requests that are out, so that whoever wants the same part meanwhile takes it from them and asks for nothing.

use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use futures::future::{BoxFuture, FutureExt, Shared, WeakShared};

use super::super::files::StoreError;
use crate::backend::internal;

/// A part: its file, and where it is.
pub(super) type Place = (Arc<str>, Range<u64>);

/// What a request brings: its parts, in the order they were asked for.
type Landed<T> = Result<Arc<[Arc<T>]>, StoreError>;

/// A request. Each of its readers drives it when polled, so one that was dropped or is not polled holds up no other.
type Flight<T> = Shared<BoxFuture<'static, Landed<T>>>;

enum Entry<T> {
    /// In this request, as the part of this number.
    Out(WeakShared<BoxFuture<'static, Landed<T>>>, usize),
    /// Read, and there as long as a reader has it.
    Landed(Weak<T>),
}

impl<T> Entry<T> {
    fn seat(&self) -> Option<Seat<T>> {
        match self {
            Self::Out(flight, n) => {
                let flight = flight.upgrade()?;
                // Who asks after a failure asks again.
                let failed = flight.peek().is_some_and(Result::is_err);
                (!failed).then_some(Seat::On(flight, *n))
            }
            Self::Landed(part) => part.upgrade().map(Seat::Landed),
        }
    }
}

/// How a reader gets its part.
pub(super) enum Seat<T> {
    Landed(Arc<T>),
    On(Flight<T>, usize),
}

impl<T> Seat<T> {
    /// The part. Seats of one reader must be waited for at the same time: a request that is not polled may have one
    /// of the permits that the others need.
    pub(super) async fn part(self) -> Result<Arc<T>, StoreError> {
        match self {
            Self::Landed(part) => Ok(part),
            Self::On(flight, n) => {
                let parts = flight.await?;
                let missing = || internal("a state read without one of its parts".to_owned());
                Ok(parts.get(n).cloned().ok_or_else(missing)?)
            }
        }
    }
}

struct Table<T> {
    places: HashMap<Place, Entry<T>>,
    /// The entries at which those without a reader are dropped.
    full: usize,
}

/// The fewest entries at which the table is cleaned.
const MIN_FULL: usize = 64;

/// The requests of one store for parts of one kind.
pub(super) struct Flights<T>(Mutex<Table<T>>);

impl<T> fmt::Debug for Flights<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Flights").finish_non_exhaustive()
    }
}

impl<T> Default for Flights<T> {
    fn default() -> Self {
        Self(Mutex::new(Table {
            places: HashMap::new(),
            full: MIN_FULL,
        }))
    }
}

impl<T: Send + Sync + 'static> Flights<T> {
    /// A seat for each of `places`, `None` for those that are `kept`. Those that no request has go into one new request:
    /// `start` gets their numbers and brings them in that order.
    ///
    /// `kept` looks into the cache. It is asked here, because a part that was neither there nor in a request can have
    /// landed between the two questions.
    pub(super) fn board(
        self: &Arc<Self>,
        places: &[Place],
        mut kept: impl FnMut(usize) -> bool,
        start: impl FnOnce(&[usize]) -> BoxFuture<'static, Result<Vec<Arc<T>>, StoreError>>,
    ) -> Vec<Option<Seat<T>>> {
        let mut table = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let mut mine = Vec::new();
        let mut seats: Vec<Option<Seat<T>>> = (places.iter().enumerate())
            .map(|(n, place)| {
                let seat = table.places.get(place).and_then(Entry::seat);
                if seat.is_none() && !kept(n) {
                    mine.push(n);
                }
                seat
            })
            .collect();
        if mine.is_empty() {
            return seats;
        }
        let own: Vec<Place> = mine
            .iter()
            .filter_map(|n| places.get(*n))
            .cloned()
            .collect();
        let (flights, landing, request) = (Arc::clone(self), own.clone(), start(&mine));
        let flight = async move {
            let parts = request.await?;
            flights.land(landing, &parts);
            Ok(Arc::from(parts))
        };
        let flight = flight.boxed().shared();
        for (at, (n, place)) in mine.into_iter().zip(own).enumerate() {
            if let Some(out) = flight.downgrade() {
                table.places.insert(place, Entry::Out(out, at));
            }
            if let Some(seat) = seats.get_mut(n) {
                *seat = Some(Seat::On(flight.clone(), at));
            }
        }
        if table.places.len() >= table.full {
            table.places.retain(|_, entry| match entry {
                Entry::Out(flight, _) => flight.upgrade().is_some(),
                Entry::Landed(part) => part.strong_count() > 0,
            });
            table.full = MIN_FULL.max(2 * table.places.len());
        }
        seats
    }

    /// From now on a part lives only as long as somebody has it, not as long as the whole request.
    fn land(&self, places: Vec<Place>, parts: &[Arc<T>]) {
        let mut table = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        for (place, part) in places.into_iter().zip(parts) {
            let part = Entry::Landed(Arc::downgrade(part));
            table.places.insert(place, part);
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.0.lock().unwrap().places.len()
    }
}
