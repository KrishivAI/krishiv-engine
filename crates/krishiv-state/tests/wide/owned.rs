// SPDX-License-Identifier: Apache-2.0
//! Each wide state with a handle of its own, so that a test of one state need not pass the handle to every call.
//! A commit here is the owner's: stage, commit the handle once, then clear.

use super::*;

pub(super) struct Wide {
    handle: Box<dyn StateHandle>,
    state: WideKeyState,
}

impl Wide {
    pub(super) fn new(handle: Box<dyn StateHandle>, limits: WideKeyLimits) -> Self {
        Self::with_spill(handle, limits, None)
    }

    pub(super) fn with_spill(
        handle: Box<dyn StateHandle>,
        limits: WideKeyLimits,
        spill: Option<OverlaySpill>,
    ) -> Self {
        let state = WideKeyState::with_spill(S, limits, spill);
        Self { handle, state }
    }

    /// The state's own memory and the handle's buffer.
    pub(super) fn memory_bytes(&self) -> usize {
        self.state.memory_bytes() + self.handle.buffered_bytes()
    }

    pub(super) fn spill_runs(&self) -> usize {
        self.state.spill_runs()
    }

    pub(super) async fn load_headers(&mut self, keys: &[(KeyGroup, &[u8])]) -> Result<()> {
        self.state.load_headers(&*self.handle, keys).await
    }

    pub(super) fn header(&self, group: KeyGroup, key: &[u8]) -> Result<&Header> {
        self.state.header(group, key)
    }

    pub(super) fn append(
        &mut self,
        group: KeyGroup,
        key: &[u8],
        sort: &[u8],
        value: RowValue,
    ) -> Result<u64> {
        self.state
            .append(&mut *self.handle, group, key, sort, value)
    }

    pub(super) async fn upsert(
        &mut self,
        group: KeyGroup,
        key: &[u8],
        sort: &[u8],
        value: RowValue,
    ) -> Result<Option<Row>> {
        self.state
            .upsert(&mut *self.handle, group, key, sort, value)
            .await
    }

    pub(super) async fn get(
        &self,
        group: KeyGroup,
        key: &[u8],
        sort: &[u8],
    ) -> Result<Option<Row>> {
        self.state.get(&*self.handle, group, key, sort).await
    }

    pub(super) fn delete(&mut self, group: KeyGroup, key: &[u8], row: &Row) -> Result<bool> {
        self.state.delete(&mut *self.handle, group, key, row)
    }

    pub(super) fn set_matched(&mut self, group: KeyGroup, key: &[u8], row: &Row) -> Result<()> {
        self.state.set_matched(&mut *self.handle, group, key, row)
    }

    pub(super) async fn rows(
        &self,
        group: KeyGroup,
        key: &[u8],
        from: Option<&[u8]>,
        cursor: Option<Bytes>,
        budget: usize,
    ) -> Result<(Vec<Row>, Option<Bytes>)> {
        self.state
            .rows(&*self.handle, group, key, from, cursor, budget)
            .await
    }

    pub(super) async fn first_row(&self, group: KeyGroup, key: &[u8]) -> Result<Option<Row>> {
        self.state.first_row(&*self.handle, group, key).await
    }

    pub(super) async fn evict_below(
        &mut self,
        group: KeyGroup,
        key: &[u8],
        bound: &[u8],
    ) -> Result<u64> {
        self.state
            .evict_below(&mut *self.handle, group, key, bound)
            .await
    }

    pub(super) fn clear(&mut self, group: KeyGroup, key: &[u8]) -> Result<()> {
        self.state.clear(&mut *self.handle, group, key)
    }

    pub(super) fn unload_headers(&mut self) {
        self.state.unload_headers(&mut *self.handle);
    }

    pub(super) async fn flush(&mut self) -> Result<()> {
        self.state.spill().await?;
        self.handle.flush().await
    }

    pub(super) async fn barrier(&mut self) -> Result<BarrierReport> {
        self.state.barrier(&mut *self.handle).await
    }

    pub(super) async fn commit_epoch(
        &mut self,
        epoch: EpochId,
    ) -> Result<(StateSnapshot, BarrierReport)> {
        let report = self.barrier().await?;
        let snapshot = self.handle.commit_epoch(epoch).await?;
        self.state.committed();
        Ok((snapshot, report))
    }
}

pub(super) struct Index {
    handle: Box<dyn StateHandle>,
    index: ExpiryIndex,
}

impl Index {
    pub(super) fn new(handle: Box<dyn StateHandle>, groups: Range<u32>) -> Self {
        Self::with_spill(handle, groups, None)
    }

    pub(super) fn with_spill(
        handle: Box<dyn StateHandle>,
        groups: Range<u32>,
        spill: Option<OverlaySpill>,
    ) -> Self {
        let index = ExpiryIndex::with_spill(S, groups, spill);
        Self { handle, index }
    }

    pub(super) fn memory_bytes(&self) -> usize {
        self.index.memory_bytes() + self.handle.buffered_bytes()
    }

    pub(super) fn put(&mut self, group: KeyGroup, expiry: i64, rest: &[u8]) {
        self.index.put(&mut *self.handle, group, expiry, rest);
    }

    pub(super) fn delete(&mut self, group: KeyGroup, expiry: i64, rest: &[u8]) {
        self.index.delete(&mut *self.handle, group, expiry, rest);
    }

    pub(super) async fn take_expired(&mut self, bound: i64, limit: usize) -> Result<Vec<Expired>> {
        self.index
            .take_expired(&mut *self.handle, bound, limit)
            .await
    }

    pub(super) async fn flush(&mut self) -> Result<()> {
        self.index.spill().await?;
        self.handle.flush().await
    }

    pub(super) async fn commit_epoch(&mut self, epoch: EpochId) -> Result<StateSnapshot> {
        let snapshot = self.handle.commit_epoch(epoch).await?;
        self.index.committed();
        Ok(snapshot)
    }
}

pub(super) struct Over {
    handle: Box<dyn StateHandle>,
    overlay: Overlay,
}

impl Over {
    pub(super) fn new(handle: Box<dyn StateHandle>) -> Self {
        Self::with_spill(handle, None)
    }

    pub(super) fn with_spill(handle: Box<dyn StateHandle>, spill: Option<OverlaySpill>) -> Self {
        let overlay = Overlay::with_spill(spill);
        Self { handle, overlay }
    }

    pub(super) fn held_bytes(&self) -> usize {
        self.overlay.held_bytes()
    }

    pub(super) fn spill_runs(&self) -> usize {
        self.overlay.spill_runs()
    }

    pub(super) fn put(&mut self, key: Bytes, value: Bytes) {
        self.overlay.put(&mut *self.handle, key, value);
    }

    pub(super) fn delete(&mut self, key: Bytes) {
        self.overlay.delete(&mut *self.handle, key);
    }

    pub(super) fn delete_range(&mut self, from: &[u8], to: &[u8]) {
        self.overlay.delete_range(&mut *self.handle, from, to);
    }

    pub(super) async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.overlay.get(&*self.handle, key).await
    }

    pub(super) async fn scan(
        &self,
        from: &[u8],
        to: &[u8],
        budget: usize,
    ) -> Result<(Vec<(Bytes, Bytes)>, Option<Bytes>)> {
        self.overlay.scan(&*self.handle, from, to, budget).await
    }

    pub(super) async fn flush(&mut self) -> Result<()> {
        self.overlay.spill().await?;
        self.handle.flush().await
    }

    pub(super) async fn commit_epoch(&mut self, epoch: EpochId) -> Result<StateSnapshot> {
        let snapshot = self.handle.commit_epoch(epoch).await?;
        self.overlay.committed();
        Ok(snapshot)
    }
}
