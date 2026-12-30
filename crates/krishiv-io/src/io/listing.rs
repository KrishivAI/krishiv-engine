// SPDX-License-Identifier: Apache-2.0
//! Listing a store. The entries are counted in the query's memory as they arrive: a directory may
//! hold millions of files.

use std::time::Duration;

use krishiv_memory::Reservation;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore};

use super::directories::without_markers;
use super::pace::Direction;
use super::refusal::is_refusal;
use super::{Held, IoContext, Result, StoreId, store_failed, store_reason, transient};
use crate::error::request_error;

/// The least a listing asks of the pool at once, so that it does not ask per object.
const RESERVE_STEP: usize = 64 * 1024;

impl IoContext {
    /// Every object under the directory `prefix` of `store`, at any depth. The markers an object
    /// store keeps for directories (empty `dir/` objects) are not among them.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries, and memory errors.
    pub async fn list(&self, store: &StoreId, prefix: &Path) -> Result<Held<Vec<ObjectMeta>>> {
        let listed = self.list_after(store, prefix, None).await?;
        Ok(if store.is_remote() {
            listed.map(|l| without_markers(prefix, l))
        } else {
            listed
        })
    }

    /// Every object under the directory `prefix` of `store`, at any depth,
    /// whose path sorts strictly after `offset` (UTF-8 byte order), sorted
    /// by path: object_store's `list_with_offset`, the listing a Delta log
    /// replay starts from. Stores that do not list in order are sorted here.
    /// Unlike [`Self::list`], it keeps the markers of directories: a log has none.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries, and memory errors.
    pub async fn list_from(
        &self,
        store: &StoreId,
        prefix: &Path,
        offset: &Path,
    ) -> Result<Held<Vec<ObjectMeta>>> {
        let listed = self.list_after(store, prefix, Some(offset)).await?;
        // The default `list_with_offset` filters but does not sort, and
        // neither does the local file system's walk.
        Ok(listed.map(|mut out| {
            out.retain(|m| m.location.as_ref() > offset.as_ref());
            out.sort_unstable_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
            out
        }))
    }

    /// [`Self::list`], or [`Self::list_from`] when `offset` is given.
    pub(super) async fn list_after(
        &self,
        store: &StoreId,
        prefix: &Path,
        offset: Option<&Path>,
    ) -> Result<Held<Vec<ObjectMeta>>> {
        let (s, lane) = self.sched.store(store)?;
        let cfg = &self.sched.config;
        let display = format!("{store}/{prefix}");
        let object_wait = if lane.whole_listing {
            Duration::MAX
        } else {
            cfg.request_timeout
        };
        let mut reservation = self.reservation();
        let mut attempt = 0;
        loop {
            // The timeout bounds the wait for each object (and so each
            // page), not the whole listing, which may take many pages. A
            // failed listing starts again: resuming after the last object
            // would assume a lexicographic order not every store keeps.
            let (retry_after, reason) = {
                let mut permit = Some(lane.admit(Direction::Read, prefix).await?);
                self.count(|c| &c.requests, 1);
                let mut listed = match offset {
                    Some(offset) => s.list_with_offset(Some(prefix), offset),
                    None => s.list(Some(prefix)),
                };
                let mut out = Entries::default();
                loop {
                    match tokio::time::timeout(object_wait, futures::StreamExt::next(&mut listed))
                        .await
                    {
                        Ok(None) => {
                            if let Some(r) = &mut reservation {
                                r.shrink(r.size().saturating_sub(out.bytes()));
                            }
                            return Ok(Held::new(out.metas, reservation));
                        }
                        Ok(Some(Ok(m))) => {
                            if let Some(r) = &mut reservation {
                                let more = out.bytes_with(&m).saturating_sub(r.size());
                                if !grow_now(r, more) {
                                    // Whoever holds the memory may need this store to free it.
                                    // The listing stays open and goes on where it was, so a wait
                                    // never starts it again.
                                    drop(permit.take());
                                    r.grow(more).await?;
                                    permit = Some(lane.admit(Direction::Read, prefix).await?);
                                }
                            }
                            out.push(m);
                        }
                        Ok(Some(Err(e))) if is_refusal(&e) => {
                            return Err(self.refused(prefix, "SELECT", &e));
                        }
                        Ok(Some(Err(e))) => match transient(&e) {
                            Some(ra) => break (ra, store_reason(&e)),
                            None => {
                                return Err(request_error(
                                    &display,
                                    attempt + 1,
                                    &e,
                                    &store_reason(&e),
                                ));
                            }
                        },
                        Err(_elapsed) => break (None, "the listing timed out".to_owned()),
                    }
                }
            };
            // The entries of the failed attempt are gone.
            if let Some(r) = &mut reservation {
                r.shrink(r.size());
            }
            if attempt >= cfg.max_retries {
                return Err(store_failed(&display, attempt + 1, &reason));
            }
            self.count(|c| &c.retries, 1);
            tokio::time::sleep(self.sched.backoff(attempt, retry_after)).await;
            attempt += 1;
        }
    }
}

/// Grows `r` by `more` bytes, or by a whole step while the pool has one free, without waiting.
fn grow_now(r: &mut Reservation, more: usize) -> bool {
    more == 0 || r.try_grow(more.max(RESERVE_STEP)).is_ok() || r.try_grow(more).is_ok()
}

/// The entries of a listing so far, and the bytes they hold.
#[derive(Default)]
struct Entries {
    metas: Vec<ObjectMeta>,
    /// Bytes of the strings the entries own.
    text: usize,
}

impl Entries {
    /// Bytes held once `m` is pushed.
    fn bytes_with(&self, m: &ObjectMeta) -> usize {
        let slots = if self.metas.len() < self.metas.capacity() {
            self.metas.capacity()
        } else {
            next_capacity(self.metas.len())
        };
        slots
            .saturating_mul(size_of::<ObjectMeta>())
            .saturating_add(self.text)
            .saturating_add(text_bytes(m))
    }

    fn push(&mut self, m: ObjectMeta) {
        if self.metas.len() == self.metas.capacity() {
            let len = self.metas.len();
            self.metas.reserve_exact(next_capacity(len) - len);
        }
        self.text = self.text.saturating_add(text_bytes(&m));
        self.metas.push(m);
    }

    /// Bytes held now.
    fn bytes(&self) -> usize {
        self.metas
            .capacity()
            .saturating_mul(size_of::<ObjectMeta>())
            .saturating_add(self.text)
    }
}

/// The capacity a full list of `len` entries grows to.
fn next_capacity(len: usize) -> usize {
    len.saturating_mul(2).max(16)
}

/// Bytes of the strings `m` owns.
fn text_bytes(m: &ObjectMeta) -> usize {
    let tag = m.e_tag.as_ref().map_or(0, String::capacity);
    let version = m.version.as_ref().map_or(0, String::capacity);
    m.location.as_ref().len() + tag + version
}

#[cfg(test)]
mod charge_tests {
    use super::*;

    #[test]
    fn a_string_is_charged_by_its_capacity() {
        let mut tag = String::with_capacity(100);
        tag.push('a');
        let mut version = String::with_capacity(40);
        version.push('b');
        let m = ObjectMeta {
            location: Path::from("d/f"),
            last_modified: Default::default(),
            size: 1,
            e_tag: Some(tag),
            version: Some(version),
        };
        assert_eq!(text_bytes(&m), 3 + 100 + 40);
    }
}
