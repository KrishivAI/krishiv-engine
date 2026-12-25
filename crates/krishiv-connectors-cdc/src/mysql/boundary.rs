// SPDX-License-Identifier: Apache-2.0
//! Where the reader is in the log, and the places it may stop at and start from again.
//!
//! The offset is counted from the sizes of the events: the one an event carries has 32 bits only. A place is a boundary
//! when nothing before it belongs to a transaction that goes on after it, and when a server can be asked to start
//! there. Past 4 GiB of one file it cannot, so nothing is a boundary until the file ends.

use super::event::{Event, Header};
use super::position::{FILE_START, FileNames, Place, PlaceError};
use super::statement::Statement;

/// The events do not follow on each other.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum OrderError {
    /// A transaction starts inside another.
    #[error("a transaction starts before the one before it ended")]
    Nested,
    /// An event that belongs to a transaction stands outside of one.
    #[error("rows or an end of a transaction came outside of a transaction")]
    Outside,
    /// The event says that it ends somewhere else.
    #[error("an event ends at {found} (modulo 4 GiB), and it should end at {place}")]
    Offset {
        /// Where the counted sizes put its end.
        place: Place,
        /// Where it says it ends.
        found: u32,
    },
    /// The log goes on in a file that does not follow.
    #[error("the log went on in file \"{name}\" offset {offset} after {place}")]
    File {
        /// Where the reader was.
        place: Place,
        /// The file's name.
        name: String,
        /// The offset in it.
        offset: u64,
    },
    /// A file ends inside a transaction.
    #[error("the file ended at {0}, inside a transaction")]
    Torn(Place),
    /// The place does not fit a position.
    #[error(transparent)]
    Place(#[from] PlaceError),
}

/// What an event means for the places.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Step {
    /// Not a boundary.
    Continue,
    /// Everything before `end` is whole. `full`: the segment has reached its size and ends here.
    Boundary { end: Place, full: bool },
}

/// Follows the events of one connection.
#[derive(Debug)]
pub(super) struct Boundaries {
    names: FileNames,
    last: Place,
    at: Place,
    open: bool,
    after_gtid: bool,
    read: u64,
    max_bytes: u64,
}

impl Boundaries {
    /// A stream that was asked for from `start`. A segment takes `max_bytes` of the log and what is left of the
    /// transaction it then stands in.
    pub(super) fn new(names: FileNames, start: Place, max_bytes: u64) -> Self {
        Self {
            names,
            last: start,
            at: start,
            open: false,
            after_gtid: false,
            read: 0,
            max_bytes,
        }
    }

    /// The last boundary.
    pub(super) fn last(&self) -> Place {
        self.last
    }

    /// Where the event after this one starts.
    pub(super) fn at(&self) -> Place {
        self.at
    }

    /// Whether a transaction is open.
    pub(super) fn is_open(&self) -> bool {
        self.open
    }

    /// Whether everything read is before the last boundary.
    pub(super) fn is_whole(&self) -> bool {
        self.at == self.last && !self.open && !self.after_gtid
    }

    /// A segment ended at the last boundary and another starts there.
    pub(super) fn next_segment(&mut self) {
        self.read = 0;
    }

    /// Takes the next event, with its statement when it is one.
    pub(super) fn event(
        &mut self,
        header: &Header,
        event: &Event,
        statement: Option<&Statement>,
    ) -> Result<Step, OrderError> {
        if let Event::Rotate { offset, name } = event {
            return self.rotate(header, *offset, name);
        }
        let counted = !(header.artificial()
            || matches!(event, Event::Heartbeat)
            || (matches!(event, Event::Format { .. }) && header.end == 0));
        if !counted {
            return Ok(Step::Continue);
        }
        self.advance(header)?;
        let ends = match event {
            Event::Gtid => {
                if self.open {
                    return Err(OrderError::Nested);
                }
                self.after_gtid = true;
                return Ok(Step::Continue);
            }
            Event::Query(_) => match statement {
                Some(Statement::Begin) => {
                    if self.open {
                        return Err(OrderError::Nested);
                    }
                    self.open = true;
                    false
                }
                Some(Statement::Commit | Statement::Rollback) => true,
                _ => !self.open,
            },
            Event::Commit | Event::Prepare => {
                if !self.open {
                    return Err(OrderError::Outside);
                }
                true
            }
            Event::Payload(_) => {
                if self.open {
                    return Err(OrderError::Nested);
                }
                true
            }
            Event::Table(_) | Event::Rows(_) | Event::PartialRows { .. } => {
                if !self.open {
                    return Err(OrderError::Outside);
                }
                false
            }
            Event::Load => false,
            Event::Format { .. } | Event::Nothing | Event::Heartbeat | Event::Rotate { .. } => {
                !self.open && !self.after_gtid
            }
        };
        if !ends {
            return Ok(Step::Continue);
        }
        self.open = false;
        self.after_gtid = false;
        Ok(self.boundary())
    }

    fn advance(&mut self, header: &Header) -> Result<(), OrderError> {
        let size = u64::from(header.size);
        let next = self.at.plus(size)?;
        if header.end != 0 && u64::from(header.end) != next.offset() & u64::from(u32::MAX) {
            return Err(OrderError::Offset {
                place: next,
                found: header.end,
            });
        }
        self.at = next;
        self.read = self.read.saturating_add(size);
        Ok(())
    }

    fn boundary(&mut self) -> Step {
        if !self.at.can_start() {
            return Step::Continue;
        }
        self.last = self.at;
        Step::Boundary {
            end: self.at,
            full: self.read >= self.max_bytes,
        }
    }

    /// A server tells the file twice: by an event at the file's end, and by one that is in no file, before the first
    /// event of each file it sends. The second is all there is when the server died without ending its file.
    fn rotate(&mut self, header: &Header, offset: u64, name: &[u8]) -> Result<Step, OrderError> {
        let name = String::from_utf8_lossy(name).into_owned();
        let artificial = header.artificial();
        if !artificial {
            self.advance(header)?;
        }
        let (names, file) = FileNames::split(&name)?;
        let to = Place::new(u64::from(file), offset)?;
        if artificial && names == self.names && to == self.at {
            return Ok(Step::Continue);
        }
        let follows = self.at.file().checked_add(1) == Some(file) && offset == FILE_START;
        if names != self.names || !follows {
            return Err(OrderError::File {
                place: self.at,
                name,
                offset,
            });
        }
        if self.open || self.after_gtid {
            return Err(OrderError::Torn(self.at));
        }
        self.at = to;
        Ok(self.boundary())
    }
}

#[cfg(test)]
#[path = "boundary_tests.rs"]
mod tests;
