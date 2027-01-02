// SPDX-License-Identifier: Apache-2.0
//! [`ScanStream`]: the framework's read loop for one split of one file —
//! what the executor's file source runs per claimed split.
//!
//! Opening: metadata (cached) → [`SchemaMapper`] → file-level request →
//! [`FileFormat::plan_units`] → [`FileFormat::open`]. Reading: step the
//! decoder; fetch what it needs through the scheduler; prefetch what it
//! will need ([`Decoder::upcoming`]) within `krishiv.io.prefetchBytes`; map
//! each batch to the table schema.
//!
//! **Memory (ADR 0007).** Prefetched bytes are reserved in the stream's
//! [`Reservation`] with [`Reservation::try_grow`] only, and are the first
//! thing dropped ([`ScanStream::release_prefetch`]). What the decoder holds
//! (its buffered bytes, and the unit being decoded:
//! [`Decoder::working_bytes`], or before the unit's reader starts its
//! decoding estimate, [`Decoder::next_decode_bytes`]) is, with the query's
//! [`ScanGate`], the stream's share of the gate: grown before a unit's
//! bytes are fetched (the gate may make the stream wait for other streams'
//! units to end; it never aborts the query) and shrunk as the decoder
//! releases them. Without a gate it is the stream's reservation too, where
//! bytes the decoder needs to progress (one unit's column chunks, in
//! dependency order) are reserved with waiting ([`Reservation::grow`],
//! which may arbitrate) and the unit being decoded is not counted.
//! A decoder whose fetched bytes become its batch's
//! ([`Decoder::holds_batches`]) has them reserved before the fetch, without
//! over-commit, and kept until the next [`ScanStream::next_batch`] call.
//! Dropping the stream returns everything.
//!
//! **Cancellation.** Every await is drop-safe: dropping a pending
//! [`ScanStream::next_batch`] cancels its requests; the decoder never saw a
//! partial push, so the next call asks again.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_common::config::{Config, ConfigValue, IO_PREFETCH_BYTES};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_memory::Reservation;
use krishiv_types::bad_record::BadRecord;

use crate::error::{Result, internal};
use crate::format::{Decoder, FileFormat, MetadataNeeds, ScanUnitMetrics, Step};
use crate::held_reads::HeldReads;
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::FormatOptions;
use crate::request::ScanRequest;
use crate::scan_gate::{ScanGate, ScanTurn};
use crate::schema_map::SchemaMapper;

/// Per-scan settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanOptions {
    /// `krishiv.io.prefetchBytes`.
    pub prefetch_bytes: u64,
    /// `spark.sql.files.ignoreCorruptFiles` / the per-read `ignoreCorruptFiles`
    /// option: a file that cannot be decoded (bad footer, undecodable data)
    /// ends early, keeping the rows already returned. Storage failures
    /// (`KRISHIV_OBJECT_STORE_REQUEST_FAILED`) and changed files are never
    /// skipped (a divergence from Spark, which skips any I/O error).
    pub ignore_corrupt_files: bool,
    /// `spark.sql.files.ignoreMissingFiles` / `ignoreMissingFiles`: a file
    /// deleted after listing reads as empty.
    pub ignore_missing_files: bool,
    /// Metadata beyond the footer (the page index when the predicate can use it).
    pub needs: MetadataNeeds,
}

impl ScanOptions {
    /// Whether these options skip a file that failed with `e`: a corrupt file under
    /// [`ignore_corrupt_files`](Self::ignore_corrupt_files), a missing one under
    /// [`ignore_missing_files`](Self::ignore_missing_files).
    #[must_use]
    pub fn skips(&self, e: &KrishivError) -> bool {
        (self.ignore_corrupt_files && is_class(e, CORRUPT))
            || (self.ignore_missing_files && is_class(e, MISSING))
    }
}

impl Default for ScanOptions {
    fn default() -> Self {
        Self::from_config(&Config::new())
    }
}

impl ScanOptions {
    /// The settings in session config `c`.
    #[must_use]
    pub fn from_config(c: &Config) -> Self {
        let flag = |k: &str| {
            c.get_unregistered(k)
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
        };
        Self {
            prefetch_bytes: c
                .get(&IO_PREFETCH_BYTES)
                .and_then(ConfigValue::as_size)
                .unwrap_or(64 << 20),
            ignore_corrupt_files: flag("spark.sql.files.ignoreCorruptFiles"),
            ignore_missing_files: flag("spark.sql.files.ignoreMissingFiles"),
            needs: MetadataNeeds::default(),
        }
    }

    /// The settings of one read: session config `c`, with the read's own
    /// `ignoreCorruptFiles` / `ignoreMissingFiles` options taking precedence
    /// over the session conf, as Spark's `FileSourceOptions`.
    #[must_use]
    pub fn for_read(c: &Config, options: &FormatOptions) -> Self {
        let mut o = Self::from_config(c);
        if let Some(v) = options.ignore_corrupt_files() {
            o.ignore_corrupt_files = v;
        }
        if let Some(v) = options.ignore_missing_files() {
            o.ignore_missing_files = v;
        }
        o
    }
}

/// Prefetched bytes, held until the decoder asks for them.
struct Chunk {
    range: Range<u64>,
    bytes: Bytes,
    /// Bytes of it already handed to the decoder.
    served: u64,
}

/// The prefetched chunks of a file, keyed by start offset (column chunks do
/// not overlap), with their total kept up to date: the scan asks after every
/// batch whether each upcoming range is held, so a lookup must not be a
/// linear scan of every held chunk (hundreds with a large prefetch budget).
#[derive(Default)]
struct Ready {
    chunks: BTreeMap<u64, Chunk>,
    bytes: u64,
}

impl Ready {
    fn insert(&mut self, chunk: Chunk) {
        self.bytes += chunk.range.end - chunk.range.start;
        if let Some(old) = self.chunks.insert(chunk.range.start, chunk) {
            self.bytes -= old.range.end - old.range.start;
        }
    }

    /// The bytes of `r` if a chunk holds all of it; a chunk is dropped once
    /// the decoder took all of its bytes.
    fn take(&mut self, r: &Range<u64>) -> Option<Bytes> {
        let (&key, c) = self.chunks.range_mut(..=r.start).next_back()?;
        if r.end > c.range.end {
            return None;
        }
        let a = usize::try_from(r.start - c.range.start).ok()?;
        let b = usize::try_from(r.end - c.range.start).ok()?;
        let bytes = c.bytes.slice(a..b);
        c.served += r.end - r.start;
        let len = c.range.end - c.range.start;
        if c.served >= len {
            self.chunks.remove(&key);
            self.bytes -= len;
        }
        Some(bytes)
    }

    fn holds(&self, r: &Range<u64>) -> bool {
        self.chunks
            .range(..=r.start)
            .next_back()
            .is_some_and(|(_, c)| r.end <= c.range.end)
    }

    fn clear(&mut self) {
        self.chunks.clear();
        self.bytes = 0;
    }
}

/// A prefetch in flight: its reserved span, the read, the ranges it fetches
/// and when it was issued.
type Pending = (
    u64,
    BoxFuture<'static, Result<(Vec<Bytes>, Duration)>>,
    Vec<Range<u64>>,
);

/// What one stream's reads cost, for `EXPLAIN ANALYZE` and the profile.
///
/// A read is one fetch: the byte ranges the stream asked for together (the
/// decoder's next ranges on demand, or its upcoming ones as a prefetch). The
/// scheduler may coalesce them further into fewer store requests (counted
/// per query in [`IoCounters`](crate::IoCounters)). Mean reads in flight over
/// a time `T` is `inflight_ns / T`, summed over the streams of a scan.
///
/// Not counted: footer and metadata reads, late-fetch reads (`take`), and a
/// prefetch dropped before it was used (`release_prefetch`, the stream's end).
/// A failed prefetch counts nothing, and its wait is lost with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct ReadStats {
    /// Fetches completed (prefetched or on demand).
    pub reads: u64,
    /// Bytes the ranges of those fetches cover.
    pub bytes: u64,
    /// Nanoseconds the stream was blocked waiting for a read.
    pub wait_ns: u64,
    /// Nanoseconds reads were outstanding, summed over fetches: each
    /// fetch's own duration, measured inside the read, never less than the
    /// time the stream waited for it.
    pub inflight_ns: u64,
}

impl ReadStats {
    /// Adds `o` (streams of one scan).
    pub fn add(&mut self, o: &Self) {
        self.reads = self.reads.saturating_add(o.reads);
        self.bytes = self.bytes.saturating_add(o.bytes);
        self.wait_ns = self.wait_ns.saturating_add(o.wait_ns);
        self.inflight_ns = self.inflight_ns.saturating_add(o.inflight_ns);
    }

    fn record(&mut self, ranges: &[Range<u64>], waited: Duration, outstanding: Duration) {
        let ns = |d: Duration| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        self.reads = self.reads.saturating_add(1);
        self.bytes = self
            .bytes
            .saturating_add(ranges.iter().map(|r| r.end.saturating_sub(r.start)).sum());
        self.wait_ns = self.wait_ns.saturating_add(ns(waited));
        // A read was outstanding at least while the stream waited for it.
        self.inflight_ns = self.inflight_ns.saturating_add(ns(outstanding.max(waited)));
    }
}

/// Reads one split of one file (see the module docs).
pub struct ScanStream {
    decoder: Option<Box<dyn Decoder>>,
    /// The decoder's counters when it was dropped (the split ended).
    final_metrics: ScanUnitMetrics,
    final_row_filter: Option<bool>,
    /// The bad records of the finished decoder that nobody took yet.
    final_bad_records: Vec<BadRecord>,
    mapper: Option<SchemaMapper>,
    io: IoContext,
    file: FileRef,
    /// `file.display_path()`, formatted once: the display runs the secret classifier, and a
    /// scan step needs it for every batch's error context.
    path: String,
    mem: Reservation,
    options: ScanOptions,
    ready: Ready,
    /// The whole file, when its metadata read fetched all of it
    /// ([`crate::FileMetadata::whole_file`]): ranges come from it, never
    /// from the store. Not in the stream's reservation: the cache's pool
    /// covers the bytes while the metadata is cached, and an entry evicted
    /// or refused meanwhile stays with its readers uncharged, as any held
    /// metadata does (`io/cache.rs`, "Held entries"). At most one
    /// footer tail read per open stream.
    whole: Option<Bytes>,
    /// Ranges an earlier read of this file fetched ([`Self::serving_from`]):
    /// taken from there, never fetched.
    held: Option<Arc<HeldReads>>,
    /// Where this stream keeps the ranges it fetches ([`Self::recording_into`]).
    record: Option<Arc<HeldReads>>,
    in_flight: Option<Pending>,
    /// The last prefetch attempt found nothing to fetch within the budget
    /// and nothing it depends on (the held chunks, the decoder's position)
    /// changed since: the next attempt would find the same, so it is
    /// skipped instead of re-walking every upcoming range after each batch.
    settled: bool,
    done: bool,
    /// The query's gate and this stream's id in it (module docs).
    gate: Option<(Arc<ScanGate>, u64)>,
    /// Whether this stream's driver holds an ordered result's turn
    /// ([`ScanGate`], turns): only then does it pass parked shares.
    turn: Option<Arc<ScanTurn>>,
    /// A unit's share was asked for and the unit has not ended.
    unit_open: bool,
    /// The open unit's reader holds data (its working bytes were seen).
    reading: bool,
    /// Bytes of shares that ended over-committed, in total.
    overcommitted: u64,
    /// Nanoseconds [`grow_share`](Self::grow_share) waited for the gate.
    gate_wait_ns: u64,
    /// What the stream's reads cost.
    reads: ReadStats,
    /// Bytes the last batch holds, or the next one will
    /// ([`Decoder::holds_batches`]): kept reserved until the next call.
    pinned: usize,
}

impl Drop for ScanStream {
    fn drop(&mut self) {
        self.end_unit();
    }
}

impl std::fmt::Debug for ScanStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanStream")
            .field("file", &self.file.display_path())
            .field("reserved", &self.mem.size())
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

fn is_class(e: &KrishivError, classes: &[ErrorClass]) -> bool {
    classes.contains(&e.error_class())
}

const CORRUPT: &[ErrorClass] = &[
    ErrorClass::FailedReadFileNoHint,
    ErrorClass::FailedReadFileCannotReadFileFooter,
];
const MISSING: &[ErrorClass] = &[ErrorClass::FailedReadFileFileNotExist];

impl ScanStream {
    /// Opens `split` of `file` for the table-level request `req`, holding
    /// its memory in `mem`.
    ///
    /// # Errors
    /// Metadata, mapping or open errors (`FAILED_READ_FILE.*` and friends), unless
    /// `options` ignores missing or corrupt files: the stream is then empty.
    #[expect(
        clippy::too_many_arguments,
        reason = "one call per split, all inputs distinct"
    )]
    pub async fn open(
        io: &IoContext,
        format: &dyn FileFormat,
        file: FileRef,
        split: ByteRange,
        req: &ScanRequest,
        format_options: &FormatOptions,
        mem: Reservation,
        options: ScanOptions,
    ) -> Result<Self> {
        let mut stream = Self {
            decoder: None,
            final_metrics: ScanUnitMetrics::default(),
            final_row_filter: None,
            final_bad_records: Vec::new(),
            mapper: None,
            io: io.clone(),
            path: file.display_path(),
            file,
            mem,
            options,
            ready: Ready::default(),
            whole: None,
            held: None,
            record: None,
            in_flight: None,
            settled: false,
            done: false,
            gate: None,
            turn: None,
            unit_open: false,
            reading: false,
            overcommitted: 0,
            gate_wait_ns: 0,
            reads: ReadStats::default(),
            pinned: 0,
        };
        match stream.open_inner(format, split, req, format_options).await {
            Ok(()) => Ok(stream),
            Err(e) if stream.ignored(&e) => {
                stream.done = true;
                Ok(stream)
            }
            Err(e) => Err(e),
        }
    }

    fn ignored(&self, e: &KrishivError) -> bool {
        let skip = self.options.skips(e);
        if skip {
            tracing::warn!(path = self.file.display_path(), error = %e, "skipped the rest of a file");
        }
        skip
    }

    async fn open_inner(
        &mut self,
        format: &dyn FileFormat,
        split: ByteRange,
        req: &ScanRequest,
        o: &FormatOptions,
    ) -> Result<()> {
        let path = self.file.display_path();
        let meta = self
            .io
            .read_metadata(format, &self.file, self.options.needs, o)
            .await?;
        self.whole = meta.whole_file().cloned();
        let capabilities = format.capabilities(o);
        // Before the mapper's own type checks, as Spark converts the schema
        // before it compares column types.
        format
            .check_read(meta.as_ref(), req, o)
            .map_err(|e| e.into_error(&path))?;
        if o.unknown_fields_error() && capabilities.self_describing {
            crate::unknown_columns::check(req, &meta.schema())?;
        }
        let (decoded, typed) = if capabilities.self_describing {
            (meta.schema(), meta.mapping_schema())
        } else {
            let table = std::sync::Arc::clone(&req.table_schema);
            (std::sync::Arc::clone(&table), table)
        };
        // Decoders do not know their file, which each rescued object names.
        let named = (o.rescued_data())
            .map(|r| (o.clone()).with_rescued_data(Some(r.clone().for_file(&path))));
        let o = named.as_ref().unwrap_or(o);
        let mapper = SchemaMapper::for_read(format, req, decoded, typed, &path, o)?;
        let file_req = mapper.file_request(req);
        if file_req.projection.is_empty() {
            check_unchanged(self.io.clone(), self.file.clone(), &path).await?;
        }
        let units = format
            .plan_units(meta.as_ref(), &split, &file_req)
            .map_err(|e| e.into_error(&path))?;
        let decoder = format
            .open(&self.io, meta, units, &file_req, o)
            .await
            .map_err(|e| e.into_error(&path))?;
        self.decoder = Some(decoder);
        self.mapper = Some(mapper);
        Ok(())
    }

    /// The next batch in the table schema, or `None` at the end of the split.
    ///
    /// # Errors
    /// Decode, I/O, mapping and memory errors (corrupt files end the stream
    /// instead when ignored).
    pub async fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.done {
            return Ok(None);
        }
        // The caller is done with the last batch.
        if self.pinned > 0 {
            self.pinned = 0;
            self.account();
            if let Some((gate, id)) = &self.gate {
                gate.working(*id);
            }
        }
        match self.next_inner().await {
            Ok(Some(b)) => {
                if self.pinned > 0
                    && let Some((gate, id)) = &self.gate
                {
                    gate.delivered(*id);
                }
                Ok(Some(b))
            }
            Ok(None) => {
                self.finish();
                Ok(None)
            }
            Err(e) if self.ignored(&e) => {
                self.finish();
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// Shares units' working sets with the query's other streams through
    /// `gate` (module docs). Without a gate they are not accounted.
    #[must_use]
    pub fn with_gate(mut self, gate: Arc<ScanGate>) -> Self {
        let id = gate.stream_id();
        self.gate = Some((gate, id));
        self
    }

    /// The same stream taking the ranges `held` holds of its file from
    /// there instead of the store (a planning read's bytes, see
    /// [`HeldReads`]).
    #[must_use]
    pub fn serving_from(mut self, held: Arc<HeldReads>) -> Self {
        self.held = Some(held);
        self
    }

    /// The same stream keeping a copy of every range it fetches in `into`,
    /// within its cap ([`HeldReads`]), for a later stream over the file.
    #[must_use]
    pub fn recording_into(mut self, into: Arc<HeldReads>) -> Self {
        self.record = Some(into);
        self
    }

    /// Waits for a gate share with `turn` (its driver's turn in an ordered
    /// result): while it is on, parked shares are not waited for
    /// ([`ScanGate`], turns).
    #[must_use]
    pub fn with_turn(mut self, turn: Option<Arc<ScanTurn>>) -> Self {
        self.turn = turn;
        self
    }

    /// Marks this stream's gate share parked while its driver waits for an
    /// ordered result's turn, and not parked once it goes on: a stream whose
    /// own turn is on does not wait for a parked share ([`ScanGate`], turns).
    pub fn park(&self, parked: bool) {
        if let Some((gate, id)) = &self.gate {
            gate.park(*id, parked);
        }
    }

    /// Bytes of decode working sets that ended a unit over-committed
    /// (without a reservation; see [`ScanGate`]).
    #[must_use]
    pub fn overcommitted(&self) -> u64 {
        self.overcommitted
    }

    /// Nanoseconds this stream waited for its decode share (another
    /// stream's share returned, or the pool spilling for it; see
    /// [`ScanGate`]).
    #[must_use]
    pub fn gate_wait_ns(&self) -> u64 {
        self.gate_wait_ns
    }

    /// What the gate share covers (module docs): the decoder's buffered
    /// bytes and the open unit's working set or decoding estimate.
    fn share_target(&self) -> usize {
        let Some(d) = self.decoder.as_ref() else {
            return 0;
        };
        let unit = match d.working_bytes() {
            0 if self.unit_open => d.next_decode_bytes(),
            w => w,
        };
        // The mapper's casts copy the batch after the decoder, whose
        // estimate cannot see them.
        let factor = self.mapper.as_ref().map_or(1, SchemaMapper::cast_factor);
        let unit = unit.saturating_mul(factor);
        d.buffered_bytes().saturating_add(unit).max(self.pinned)
    }

    /// Grows the gate share by what the decoder is about to hold: `incoming`
    /// bytes pushed into it and, for a unit that starts, its decoding
    /// estimate. A stream that holds nothing may wait here for other
    /// streams (module docs).
    async fn grow_share(&mut self, incoming: u64) -> Result<()> {
        let Some((gate, id)) = self.gate.clone() else {
            return Ok(());
        };
        let target = self
            .share_target()
            .saturating_add(usize::try_from(incoming).unwrap_or(usize::MAX));
        let held = gate.share(id);
        if target > held {
            // Over-committed bytes are counted when the share drops them
            // (`settle_share`, `end_unit`), which also covers revoked ones.
            // Only an acquire that could not be granted at once is a wait
            // (`decode_gate_wait_ns`).
            if !gate.try_acquire(id, target - held) {
                let waiting = tokio::time::Instant::now();
                let got = gate.acquire(id, target - held, self.turn.as_deref()).await;
                let waited = u64::try_from(waiting.elapsed().as_nanos()).unwrap_or(u64::MAX);
                self.gate_wait_ns = self.gate_wait_ns.saturating_add(waited);
                got?;
            }
        }
        Ok(())
    }

    /// Reserves `incoming` bytes that become the next batch's
    /// ([`Decoder::holds_batches`]), before they are fetched.
    async fn hold(&mut self, incoming: u64) -> Result<()> {
        let bytes = usize::try_from(incoming).unwrap_or(usize::MAX);
        match self.gate.clone() {
            Some((gate, id)) => {
                let more = bytes.saturating_sub(gate.share(id));
                if more > 0 {
                    let waiting = tokio::time::Instant::now();
                    let got = gate.acquire_held(id, more, self.turn.as_deref()).await;
                    let waited = u64::try_from(waiting.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    self.gate_wait_ns = self.gate_wait_ns.saturating_add(waited);
                    got?;
                }
            }
            None => {
                let more = bytes.saturating_sub(self.mem.size());
                if more > 0 {
                    self.mem.grow_without_abort(more).await?;
                }
            }
        }
        self.pinned = bytes;
        Ok(())
    }

    /// Whether the decoder gave its bytes back ([`Decoder::give_back`]) because what it will build on
    /// them does not fit beside the other streams' shares now. The stream then holds nothing while it
    /// waits for room for both.
    fn gave_back(&mut self) -> bool {
        let (Some((gate, id)), Some(decoder)) = (&self.gate, self.decoder.as_mut()) else {
            return false;
        };
        let more = decoder.buffered_bytes().saturating_sub(gate.share(*id));
        if !decoder.holds_batches() || more == 0 || gate.try_acquire_held(*id, more) {
            return false;
        }
        if !decoder.give_back() {
            return false;
        }
        gate.shrink(*id, 0);
        self.pinned = 0;
        true
    }

    /// Ends the open unit once its reader has, and shrinks the gate share
    /// to what the decoder holds.
    fn settle_share(&mut self) {
        let working = self.decoder.as_ref().map_or(0, |d| d.working_bytes());
        if working > 0 {
            self.reading = true;
        } else if self.reading {
            self.reading = false;
            self.unit_open = false;
        }
        if let Some((gate, id)) = &self.gate {
            let target = self.share_target();
            if gate.share(*id) > target {
                let over = gate.shrink(*id, target);
                self.overcommitted = self
                    .overcommitted
                    .saturating_add(u64::try_from(over).unwrap_or(u64::MAX));
            }
        }
    }

    fn end_unit(&mut self) {
        if let Some((gate, id)) = &self.gate {
            let over = gate.shrink(*id, 0);
            self.overcommitted = self
                .overcommitted
                .saturating_add(u64::try_from(over).unwrap_or(u64::MAX));
        }
        self.unit_open = false;
        self.reading = false;
    }

    fn finish(&mut self) {
        self.done = true;
        self.end_unit();
        if let Some(d) = self.decoder.take() {
            self.final_metrics = d.metrics();
            self.final_row_filter = d.row_filter_measured();
            self.final_bad_records = d.take_bad_records();
        }
        self.ready.clear();
        self.in_flight = None;
        let held = self.mem.size();
        self.mem.shrink(held);
    }

    async fn next_inner(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            let step = self
                .decoder
                .as_mut()
                .ok_or_else(|| internal("scan stream without a decoder"))?
                .step()
                .map_err(|e| e.into_error(&self.path))?;
            match step {
                Step::Done => return Ok(None),
                Step::Batch(batch) => {
                    self.account();
                    // A unit whose data was prefetched may have followed the
                    // last one without a request: its share, before the batch
                    // moves on.
                    self.grow_share(0).await?;
                    self.prefetch();
                    let mapper = self
                        .mapper
                        .as_ref()
                        .ok_or_else(|| internal("scan stream without a mapper"))?;
                    return mapper.map_batch(&batch).map(Some);
                }
                Step::NeedData(ranges) => {
                    // A unit that ended returns its share (and lets waiting
                    // streams in) before this one asks for the next.
                    self.account();
                    if !self.reading {
                        self.unit_open = true;
                    }
                    if ranges.is_empty() && self.gave_back() {
                        continue;
                    }
                    let data = self.gather(ranges).await?;
                    self.decoder
                        .as_mut()
                        .ok_or_else(|| internal("scan stream without a decoder"))?
                        .push(data)
                        .map_err(|e| e.into_error(&self.path))?;
                    self.account();
                    self.prefetch();
                }
            }
        }
    }

    /// The bytes of `ranges`: from prefetched chunks where possible, the
    /// rest fetched now (after reserving it, with waiting).
    async fn gather(&mut self, ranges: Vec<Range<u64>>) -> Result<Vec<(Range<u64>, Bytes)>> {
        // The decoder moved on and the held chunks change: worth a new look.
        self.settled = false;
        // Ranges come from file metadata (untrusted): an inverted one is a
        // corrupt file, never an overflow.
        if let Some(bad) = ranges.iter().find(|r| r.start > r.end) {
            return Err(crate::FormatError::Corrupt(format!(
                "the decoder asked for the inverted range {bad:?}"
            ))
            .into_error(&self.path));
        }
        if let Some((_, fut, wanted)) = self.in_flight.take() {
            // The prefetch was issued for what the decoder asks next; a
            // failed prefetch is only a lost hint (the fetch below retries).
            let waiting = tokio::time::Instant::now();
            let result = fut.await;
            let waited = waiting.elapsed();
            if let Ok((bytes, took)) = result {
                self.reads.record(&wanted, waited, took);
                for (range, bytes) in wanted.into_iter().zip(bytes) {
                    self.ready.insert(Chunk {
                        range,
                        bytes,
                        served: 0,
                    });
                }
            }
            self.account();
        }
        // With a gate, everything pushed into the decoder is the share's,
        // asked for before anything is fetched.
        let incoming: u64 = ranges.iter().map(|r| r.end - r.start).sum();
        let holds = self.decoder.as_ref().is_some_and(|d| d.holds_batches());
        if holds {
            // A step without ranges announces what the decoder will build on top of the bytes it
            // holds (`Decoder::buffered_bytes`, as for a decoder that does not hold batches).
            // With ranges it is both: a file asked for again (`Decoder::give_back`) comes with what will
            // be built on it.
            let buffered = self.decoder.as_ref().map_or(0, |d| d.buffered_bytes());
            let buffered = u64::try_from(buffered).unwrap_or(u64::MAX);
            let incoming = if ranges.is_empty() {
                buffered
            } else {
                incoming.saturating_add(buffered)
            };
            self.hold(incoming).await?;
        } else {
            self.grow_share(incoming).await?;
        }
        let no_ranges = ranges.is_empty();
        let mut out = Vec::with_capacity(ranges.len());
        let mut missing = Vec::new();
        let mut local = 0;
        for r in ranges {
            if let Some(b) = self.ready.take(&r) {
                out.push((r, b));
            } else if let Some(b) = self.local_range(&r) {
                local += b.len() as u64;
                out.push((r, b));
            } else {
                missing.push(r);
            }
        }
        self.charge_local(local);
        if no_ranges && self.gate.is_none() {
            // A step without ranges reserves what the decoder reports it
            // will build (`Decoder::buffered_bytes`), which a gate's share
            // covers otherwise.
            let grow = usize::try_from(self.held_bytes())
                .unwrap_or(usize::MAX)
                .saturating_sub(self.mem.size());
            if grow > 0 {
                self.mem.grow(grow).await?;
            }
        }
        if !missing.is_empty() {
            let need: u64 = missing.iter().map(|r| r.end - r.start).sum();
            // The read's coalescing gaps are held until its ranges are
            // copied out: reserved for the read, released by `account`.
            let gaps = self
                .io
                .request_bytes(&self.file, &missing)
                .saturating_sub(need);
            // With a gate the ranges are the share's (`grow_share`), so the
            // reservation covers only the gaps.
            let target = match self.gate {
                Some(_) => self.held_bytes().saturating_add(gaps),
                None => self.held_bytes().saturating_add(need).saturating_add(gaps),
            };
            let grow = usize::try_from(target)
                .unwrap_or(usize::MAX)
                .saturating_sub(self.mem.size());
            if grow > 0 {
                self.mem.grow(grow).await?;
            }
            // On the I/O runtime (when the scheduler has one), as a prefetch:
            // a remote response is received and handled there, not inside
            // the caller's poll, which only waits for the bytes. As for a
            // prefetch, a shutdown of the I/O runtime under the scan ends the
            // read with `OPERATION_CANCELED`. The wait is the caller's (it
            // includes the queueing on the I/O runtime), the read time the
            // read's own.
            let waiting = tokio::time::Instant::now();
            let (fetched, took) = self
                .io
                .fetch_timed(self.file.clone(), missing.clone())
                .await?;
            self.reads.record(&missing, waiting.elapsed(), took);
            out.extend(missing.into_iter().zip(fetched));
        }
        // A file the metadata holds whole needs no copy.
        if let Some(into) = self.record.as_ref().filter(|_| self.whole.is_none()) {
            for (r, b) in &out {
                into.keep(&self.file, r.clone(), b);
            }
        }
        Ok(out)
    }

    /// The bytes of `r` without a request: from the whole file the
    /// metadata holds, or from an earlier read's held ranges.
    fn local_range(&self, r: &Range<u64>) -> Option<Bytes> {
        self.whole_range(r)
            .or_else(|| self.held.as_ref()?.get(&self.file, r))
    }

    /// Charges the query's read budget `bytes` of file data taken from memory
    /// instead of the store (an earlier read, this query's planning or another
    /// query's, fetched them), as a fetch charges them: what a query may read
    /// does not depend on what is cached. A file this query's own footer read
    /// fetched whole was charged then.
    fn charge_local(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        if let Some(budget) = self.io.read_budget()
            && !(self.whole.is_some() && budget.has_read_whole(&self.file))
        {
            budget.charge(bytes);
        }
    }

    /// The bytes of `r` from the whole file, when the metadata holds it.
    fn whole_range(&self, r: &Range<u64>) -> Option<Bytes> {
        let whole = self.whole.as_ref()?;
        let a = usize::try_from(r.start).ok()?;
        let b = usize::try_from(r.end).ok()?;
        (a <= b && b <= whole.len()).then(|| whole.slice(a..b))
    }

    /// Prefetched bytes held or in flight.
    fn prefetched(&self) -> u64 {
        self.ready.bytes + self.in_flight.as_ref().map_or(0, |(n, ..)| *n)
    }

    /// What the reservation covers: prefetched bytes, and without a gate
    /// the decoder's buffered bytes.
    fn held_bytes(&self) -> u64 {
        let buffered = match &self.gate {
            Some(_) => 0,
            None => self
                .decoder
                .as_ref()
                .map_or(0, |d| d.buffered_bytes())
                .max(self.pinned) as u64,
        };
        buffered + self.prefetched()
    }

    /// Shrinks the reservation to what is held, and returns the share of a
    /// unit that ended.
    fn account(&mut self) {
        let held = usize::try_from(self.held_bytes()).unwrap_or(usize::MAX);
        if self.mem.size() > held {
            let extra = self.mem.size() - held;
            self.mem.shrink(extra);
        }
        self.settle_share();
    }

    /// Starts a prefetch of the decoder's upcoming ranges if none is in
    /// flight and the budget and the pool allow it.
    fn prefetch(&mut self) {
        if self.in_flight.is_some() || self.settled {
            return;
        }
        let budget = self
            .options
            .prefetch_bytes
            .saturating_sub(self.prefetched());
        let Some(d) = self.decoder.as_ref().filter(|_| budget > 0) else {
            self.settled = true;
            return;
        };
        let ranges: Vec<Range<u64>> = d
            .upcoming(budget)
            .into_iter()
            .filter(|r| r.start < r.end)
            .filter(|r| !self.ready.holds(r) && self.local_range(r).is_none())
            .collect();
        let bytes: u64 = ranges.iter().map(|r| r.end - r.start).sum();
        if bytes == 0 || bytes > budget {
            self.settled = true;
            return;
        }
        // In flight, the reads hold their coalescing gaps too: reserved
        // until they complete (`prefetched` counts `span`), then only the
        // ranges stay (`ready`).
        let span = self.io.request_bytes(&self.file, &ranges).max(bytes);
        let target = usize::try_from(self.held_bytes() + span).unwrap_or(usize::MAX);
        let grow = target.saturating_sub(self.mem.size());
        if grow > 0 && self.mem.try_grow(grow).is_err() {
            return;
        }
        let fut = self.io.fetch_timed(self.file.clone(), ranges.clone());
        self.in_flight = Some((span, fut, ranges));
    }

    /// Drops prefetched bytes and returns the bytes released.
    pub fn release_prefetch(&mut self) -> usize {
        let before = self.mem.size();
        self.ready.clear();
        self.in_flight = None;
        self.settled = false;
        self.account();
        before - self.mem.size()
    }

    /// Bytes reserved now.
    #[must_use]
    pub fn reserved(&self) -> usize {
        self.mem.size()
    }

    /// What this stream's reads cost so far.
    #[must_use]
    pub fn read_stats(&self) -> ReadStats {
        self.reads
    }

    /// The decoder's counters.
    #[must_use]
    pub fn metrics(&self) -> ScanUnitMetrics {
        self.decoder
            .as_ref()
            .map_or(self.final_metrics, |d| d.metrics())
    }

    /// What this stream last measured for its row-level filter
    /// ([`Decoder::row_filter_measured`]), for the next piece of the file to
    /// start from ([`ScanRequest::row_filter_start`]).
    #[must_use]
    pub fn row_filter_measured(&self) -> Option<bool> {
        self.decoder
            .as_ref()
            .map_or(self.final_row_filter, |d| d.row_filter_measured())
    }

    /// The records the decoder dropped since the last call under
    /// `onBadRecord=dead_letter` ([`Decoder::take_bad_records`]). Call it
    /// after every [`Self::next_batch`], the last one included.
    pub fn take_bad_records(&mut self) -> Vec<BadRecord> {
        match &self.decoder {
            Some(d) => d.take_bad_records(),
            None => std::mem::take(&mut self.final_bad_records),
        }
    }

    /// The mapper of this file (`None` when the file was skipped).
    #[must_use]
    pub fn mapper(&self) -> Option<&SchemaMapper> {
        self.mapper.as_ref()
    }

    /// Shared, for adapters that need the scheduler.
    #[must_use]
    pub fn io(&self) -> &IoContext {
        &self.io
    }

    /// The file being read.
    #[must_use]
    pub fn file(&self) -> &FileRef {
        &self.file
    }
}

/// A read of no column touches no byte of the file (the row counts come from
/// the footer, which the metadata cache may already hold), so the file's
/// presence and version are checked as a column read would find them: a file
/// deleted or replaced since listing fails as it would there
/// (`FAILED_READ_FILE.FILE_NOT_EXIST`, which `ignoreMissingFiles` skips, or
/// `KRISHIV_FILE_CHANGED_DURING_READ`) instead of being counted from a stale
/// footer.
async fn check_unchanged(io: IoContext, file: FileRef, path: &str) -> Result<()> {
    let Some(meta) = io.head(&file.store, &file.path).await? else {
        return Err(crate::error::not_found(path));
    };
    let now = FileRef::from_meta(file.store.clone(), &meta);
    if !unchanged(&file, &now) {
        return Err(crate::error::changed(path, &file.version.to_string()));
    }
    Ok(())
}

/// Whether a file listed as `listed` is still that file, as `now` (from a
/// `head`) shows it. A table format's data file (`VersionToken::Immutable`)
/// never changes in place, and a `head` cannot give it that version, so only
/// its presence is checked (#847 re-review B1).
fn unchanged(listed: &FileRef, now: &FileRef) -> bool {
    matches!(listed.version, crate::io::VersionToken::Immutable)
        || (now.version == listed.version && now.size == listed.size)
}

#[cfg(test)]
mod tests {
    use super::{Bytes, Chunk, Ready};

    #[test]
    fn an_immutable_file_is_checked_for_presence_only() {
        use crate::io::{FileRef, VersionToken};
        let file = |version: VersionToken, size: u64| FileRef {
            store: crate::io::StoreId::new("file"),
            path: object_store::path::Path::from("t/part-0.parquet"),
            size,
            version,
            modified_micros: None,
        };
        let now = file(VersionToken::Modified(7), 100);
        // A table format's data file: a head's mtime is never its version.
        assert!(super::unchanged(&file(VersionToken::Immutable, 100), &now));
        // A listed mtime or size that differs is a changed file.
        assert!(super::unchanged(
            &file(VersionToken::Modified(7), 100),
            &now
        ));
        assert!(!super::unchanged(
            &file(VersionToken::Modified(6), 100),
            &now
        ));
        assert!(!super::unchanged(
            &file(VersionToken::Modified(7), 99),
            &now
        ));
    }

    fn chunk(start: u64, len: u64) -> Chunk {
        let bytes: Vec<u8> = (0..len)
            .map(|i| ((start + i) % 256).to_le_bytes()[0])
            .collect();
        Chunk {
            range: start..start + len,
            bytes: Bytes::from(bytes),
            served: 0,
        }
    }

    /// Lookups find the chunk holding a range (or none), a chunk leaves once
    /// all its bytes were taken, and the held total follows every change.
    #[test]
    fn ready_chunks_are_found_taken_and_counted() {
        let mut r = Ready::default();
        r.insert(chunk(100, 50));
        r.insert(chunk(10, 20));
        assert_eq!(r.bytes, 70);
        assert!(r.holds(&(10..30)) && r.holds(&(120..130)));
        assert!(!r.holds(&(5..15)) && !r.holds(&(25..35)) && !r.holds(&(140..160)));
        assert!(!r.holds(&(0..1)) && !r.holds(&(200..210)));
        assert_eq!(r.take(&(12..14)).unwrap().as_ref(), &[12, 13]);
        assert_eq!(r.take(&(25..40)), None);
        assert_eq!(r.bytes, 70, "a partly taken chunk stays");
        assert_eq!(r.take(&(10..30)).unwrap().len(), 20);
        assert_eq!(r.bytes, 50, "a fully taken chunk leaves");
        assert!(!r.holds(&(10..12)));
        // A chunk at the same offset replaces the one held.
        r.insert(chunk(100, 10));
        assert_eq!(r.bytes, 10);
        r.clear();
        assert_eq!((r.bytes, r.chunks.len()), (0, 0));
    }
}
