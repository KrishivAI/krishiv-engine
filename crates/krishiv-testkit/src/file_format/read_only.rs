// SPDX-License-Identifier: Apache-2.0
//! The read-only mode of the file-format suite (XL-F1): for a format with no
//! encoder (Excel, `binaryFile`, ORC), the fixture supplies files and the rows
//! reading them gives. The checks that write files ([`round_trip`], [`writer`],
//! pruning, schema evolution) do not run; [`options`] runs unchanged.

use arrow_array::UInt64Array;

use super::behaviour::poll_n;
use super::*;

/// A file of a read-only format and what reading it gives.
#[derive(Debug, Clone)]
pub struct Sample {
    /// Store path, with the format's suffix.
    pub name: &'static str,
    /// The file's bytes.
    pub bytes: Vec<u8>,
    /// The table schema of the read.
    pub schema: SchemaRef,
    /// Every row of the file, in file order.
    pub expected: RecordBatch,
}

/// A read-only format under test. [`FormatFixture::unit_rows`] is never
/// called: no file is written.
pub trait ReadOnlyFixture: FormatFixture {
    /// The files; at least one, each with at least two rows or columns to
    /// tell a wrong projection apart.
    ///
    /// # Errors
    /// If a file cannot be built or found.
    fn samples(&self) -> SuiteResult<Vec<Sample>>;

    /// The rows of `sample` stored as `file`: a format whose columns come
    /// from the listing (`binaryFile`) builds them here.
    ///
    /// # Errors
    /// If the rows cannot be built.
    fn expected(&self, sample: &Sample, file: &FileRef) -> SuiteResult<RecordBatch> {
        let _ = file;
        Ok(sample.expected.clone())
    }
}

impl<F: ReadOnlyFixture> ReadOnlyFixture for drive::ThroughExecutor<F> {
    fn samples(&self) -> SuiteResult<Vec<Sample>> {
        self.0.samples()
    }

    fn expected(&self, sample: &Sample, file: &FileRef) -> SuiteResult<RecordBatch> {
        self.0.expected(sample, file)
    }
}

/// The samples, each stored in `env`.
fn stored(env: &Env, fx: &dyn ReadOnlyFixture) -> SuiteResult<Vec<(Sample, FileRef)>> {
    let samples = fx.samples()?;
    ensure!(!samples.is_empty(), "no sample files");
    samples
        .into_iter()
        .map(|mut s| {
            let file = env.put_raw(&Path::from(s.name), s.bytes.clone())?;
            s.expected = fx.expected(&s, &file)?;
            Ok((s, file))
        })
        .collect()
}

fn read(
    env: &Env,
    fx: &dyn ReadOnlyFixture,
    file: &FileRef,
    req: &ScanRequest,
    split: Option<ByteRange>,
) -> SuiteResult<Vec<RecordBatch>> {
    env.scan(fx, file, req, split, ScanOptions::default())
        .map_err(|e| format!("{}: {e}", file.path))
}

fn equal(got: &[RecordBatch], want: &RecordBatch, what: &str) -> SuiteResult {
    let got = concat(&want.schema(), got)?;
    ensure!(
        same_rows(&logical(&got)?, &logical(want)?),
        "{what}: {} rows read, {} expected, or values differ",
        got.num_rows(),
        want.num_rows()
    );
    Ok(())
}

/// Full and count-only reads give the expected rows, nothing is held after,
/// and the format says it cannot write and does refuse to.
///
/// # Errors
/// Wrong rows, memory held, or a format that writes.
pub fn read_all(fx: &dyn ReadOnlyFixture) -> SuiteResult {
    let env = Env::new(None)?;
    let o = env.options(fx, &[])?;
    ensure!(
        !fx.format().capabilities(&o).write,
        "a format that writes must run the whole suite"
    );
    for (s, _) in stored(&env, fx)? {
        let writer = env.block_on(fx.format().writer(&env.io, Arc::clone(&s.schema), &o));
        ensure!(
            writer.is_err(),
            "{}: a read-only format gave a writer",
            s.name
        );
    }
    read_samples(fx)
}

/// Every sample reads back as expected, and a scan of no columns counts its
/// rows. A format that also writes runs this on files other writers made, next
/// to the whole suite.
///
/// # Errors
/// Wrong rows or memory held.
pub fn read_samples(fx: &dyn ReadOnlyFixture) -> SuiteResult {
    let env = Env::new(None)?;
    for (s, file) in stored(&env, fx)? {
        let req = ScanRequest::all(Arc::clone(&s.schema));
        equal(&read(&env, fx, &file, &req, None)?, &s.expected, s.name)?;
        let count = ScanRequest::new(Arc::clone(&s.schema), Vec::new());
        let got = read(&env, fx, &file, &count, None)?;
        ensure!(
            rows(&got) == s.expected.num_rows(),
            "{}: count read {} rows of {}",
            s.name,
            rows(&got),
            s.expected.num_rows()
        );
        ensure!(env.root.reserved() == 0, "{}: memory held", s.name);
    }
    Ok(())
}

/// Each column alone, and all of them in reverse order.
///
/// # Errors
/// Wrong rows.
pub fn read_projection(fx: &dyn ReadOnlyFixture) -> SuiteResult {
    let env = Env::new(None)?;
    for (s, file) in stored(&env, fx)? {
        let n = s.schema.fields().len();
        let mut cases: Vec<Vec<usize>> = (0..n).map(|i| vec![i]).collect();
        cases.push((0..n).rev().collect());
        for case in cases {
            let paths = case
                .iter()
                .map(|&i| ColumnPath::new(s.schema.field(i).name()))
                .collect();
            let req = ScanRequest::new(Arc::clone(&s.schema), paths);
            let want = s.expected.project(&case).map_err(|e| e.to_string())?;
            let got = read(&env, fx, &file, &req, None)?;
            equal(&got, &want, &format!("{} columns {case:?}", s.name))?;
        }
    }
    Ok(())
}

/// `row_index` numbers the rows of the file and a selection drops the rows
/// it excludes, where the format has them.
///
/// # Errors
/// A wrong index or a wrong selected row.
pub fn read_selection(fx: &dyn ReadOnlyFixture) -> SuiteResult {
    let env = Env::new(None)?;
    let o = env.options(fx, &[])?;
    let caps = fx.format().capabilities(&o);
    if !caps.row_index {
        return Ok(());
    }
    for (s, file) in stored(&env, fx)? {
        let total = s.expected.num_rows() as u64;
        let mut req = ScanRequest::all(Arc::clone(&s.schema));
        req.metadata_cols.row_index = true;
        let want: Vec<u64> = if caps.selection {
            req.selection = Some(RowSelection::excluding(total, (0..total).step_by(3)));
            (0..total).filter(|i| i % 3 != 0).collect()
        } else {
            (0..total).collect()
        };
        let mut seen = Vec::new();
        for b in read(&env, fx, &file, &req, None)? {
            let at = b
                .schema()
                .index_of(ROW_INDEX_COLUMN)
                .map_err(|e| e.to_string())?;
            let idx = arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(
                b.column(at).as_ref(),
            );
            let idx = idx
                .values()
                .iter()
                .map(|&i| u64::try_from(i).map_err(|e| e.to_string()))
                .collect::<SuiteResult<Vec<_>>>()?;
            ensure!(
                idx.iter().all(|&i| i < total),
                "{}: row index past the file",
                s.name
            );
            // The rows are those of the expected batch at these positions.
            let mut got = b.clone();
            got.remove_column(at);
            let want =
                arrow_select::take::take_record_batch(&s.expected, &UInt64Array::from(idx.clone()))
                    .map_err(|e| e.to_string())?;
            equal(&[got], &want, &format!("{} by row index", s.name))?;
            seen.extend(idx);
        }
        ensure!(seen == want, "{}: selected rows differ", s.name);
    }
    Ok(())
}

/// Random byte-range splits read each row once, for a splittable format (the
/// planner never splits the others).
///
/// # Errors
/// A row read twice, never or out of order.
pub fn read_splits(fx: &dyn ReadOnlyFixture) -> SuiteResult {
    let env = Env::new(None)?;
    let o = env.options(fx, &[])?;
    if fx.format().capabilities(&o).splittable == krishiv_io::Splittable::No {
        return Ok(());
    }
    let mut r = Rng::new(99);
    for (s, file) in stored(&env, fx)? {
        let req = ScanRequest::all(Arc::clone(&s.schema));
        for _ in 0..20 {
            let mut cuts: Vec<u64> = (0..r.index(8)).map(|_| r.below(file.size)).collect();
            cuts.push(0);
            cuts.push(file.size);
            cuts.sort_unstable();
            cuts.dedup();
            let mut got = Vec::new();
            for w in cuts.windows(2) {
                got.extend(read(
                    &env,
                    fx,
                    &file,
                    &req,
                    Some(ByteRange::new(w[0], w[1])),
                )?);
            }
            equal(&got, &s.expected, &format!("{} splits {cuts:?}", s.name))?;
        }
    }
    Ok(())
}

/// Truncated, flipped and garbage bytes never panic and give typed errors;
/// ignore-corrupt and ignore-missing hold; a file changed after listing fails.
///
/// # Errors
/// A panic, an untyped error, or wrong ignore semantics.
pub fn read_corrupt(fx: &dyn ReadOnlyFixture) -> SuiteResult {
    let env = Env::new(None)?;
    let typed = [
        ErrorClass::FailedReadFileNoHint,
        ErrorClass::FailedReadFileCannotReadFileFooter,
    ];
    let ignore = ScanOptions {
        ignore_corrupt_files: true,
        ..ScanOptions::default()
    };
    let mut r = Rng::new(3);
    for (s, file) in stored(&env, fx)? {
        let good = &s.bytes;
        let n = good.len();
        ensure!(n > 16, "{}: too small to corrupt", s.name);
        let mut cases: Vec<(String, Vec<u8>)> = [0, 1, 7, n / 3, n / 2, n - 9, n - 5, n - 1]
            .into_iter()
            .map(|cut| (format!("truncated at {cut}"), good[..cut].to_vec()))
            .collect();
        for k in 0..24 {
            let mut b = good.clone();
            let at = if k % 2 == 0 {
                n - 1 - r.index(n.min(200))
            } else {
                r.index(n)
            };
            b[at] ^= 1 << r.index(8);
            cases.push((format!("bit flip at {at}"), b));
        }
        cases.push((
            "garbage".into(),
            (0..n)
                .map(|i| u8::try_from(i * 31 % 251).unwrap_or(0))
                .collect(),
        ));
        let req = ScanRequest::all(Arc::clone(&s.schema));
        for (i, (name, bytes)) in cases.into_iter().enumerate() {
            let f = env.put_raw(&Path::from(format!("bad/{i}/{}", s.name)), bytes)?;
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                env.scan(fx, &f, &req, None, ScanOptions::default())
            }));
            let res = res.map_err(|_| format!("{} {name}: panicked", s.name))?;
            if let Err(e) = &res {
                ensure!(
                    typed.contains(&e.error_class()),
                    "{} {name}: untyped error {}: {e}",
                    s.name,
                    class(e)
                );
            }
            env.scan(fx, &f, &req, None, ignore)
                .map_err(|e| format!("{} {name}: not ignored: {e}", s.name))?;
            ensure!(env.root.reserved() == 0, "{} {name}: memory held", s.name);
        }
        let gone = FileRef {
            path: Path::from("bad/missing"),
            ..file.clone()
        };
        let e = env
            .scan(fx, &gone, &req, None, ScanOptions::default())
            .err()
            .ok_or("missing file read")?;
        ensure!(
            e.error_class() == ErrorClass::FailedReadFileFileNotExist,
            "missing class {}",
            class(&e)
        );
        let skip = ScanOptions {
            ignore_missing_files: true,
            ..ScanOptions::default()
        };
        ensure!(
            env.scan(fx, &gone, &req, None, skip)
                .map_err(|e| e.to_string())?
                .is_empty(),
            "missing file not ignored"
        );
        let mut changed = good.clone();
        changed[4] ^= 0xFF;
        env.put_raw(&file.path, changed)?;
        let e = env
            .scan(fx, &file, &req, None, ScanOptions::default())
            .err()
            .ok_or("changed file read")?;
        ensure!(
            e.error_class() == ErrorClass::KrishivFileChangedDuringRead,
            "changed class {}",
            class(&e)
        );
    }
    Ok(())
}

/// A tiny pool completes or fails with a memory error; nothing is held.
///
/// # Errors
/// Memory held at the end, wrong rows, or another error.
pub fn read_memory(fx: &dyn ReadOnlyFixture) -> SuiteResult {
    for limit in [None, Some(16 << 10), Some(1 << 20)] {
        let env = Env::new(limit)?;
        for (s, file) in stored(&env, fx)? {
            let req = ScanRequest::all(Arc::clone(&s.schema));
            match env.scan(fx, &file, &req, None, ScanOptions::default()) {
                Ok(got) => equal(&got, &s.expected, s.name)?,
                Err(e) => ensure!(
                    limit.is_some()
                        && matches!(
                            e.error_class(),
                            ErrorClass::UnableToAcquireMemory
                                | ErrorClass::KrishivQueryAbortedOutOfMemory
                        ),
                    "{} limit {limit:?}: not a memory error: {e}",
                    s.name
                ),
            }
            ensure!(
                env.root.reserved() == 0,
                "{} limit {limit:?}: {} bytes held",
                s.name,
                env.root.reserved()
            );
        }
    }
    Ok(())
}

/// Dropping a scan at every await holds nothing.
///
/// # Errors
/// Memory held after a cancel.
pub fn read_cancellation(fx: &dyn ReadOnlyFixture) -> SuiteResult {
    let count = fx.samples()?.len();
    for at in 0..count {
        for n in 0..40 {
            let env = Env::new(None)?;
            let (s, file) = stored(&env, fx)?.swap_remove(at);
            env.store.set_latency(Duration::from_millis(5));
            let o = env.options(fx, &[])?;
            let driver = fx.driver();
            let scan = driver.scan(
                &env,
                fx.format(),
                file.clone(),
                ScanRequest::all(Arc::clone(&s.schema)),
                ByteRange::whole(file.size),
                o,
                ScanOptions::default(),
            );
            let finished = poll_n(&env, scan, n);
            // Let tasks the scan left behind (executor drivers) end.
            env.block_on(async { tokio::time::sleep(Duration::from_secs(1)).await });
            ensure!(
                env.root.reserved() == 0,
                "{}: scan dropped after {n} polls holds memory",
                s.name
            );
            if finished {
                break;
            }
        }
    }
    Ok(())
}

/// Transient failures are retried and no request bypasses the scheduler.
///
/// # Errors
/// Lost rows, no retry, or an unscheduled request.
pub fn read_io(fx: &dyn ReadOnlyFixture) -> SuiteResult {
    let env = Env::new(None)?;
    for (s, file) in stored(&env, fx)? {
        let retries = IoCounters::get(&env.io.counters().retries);
        env.store
            .fail_next_gets(2, Some(Duration::from_millis(200)));
        let req = ScanRequest::all(Arc::clone(&s.schema));
        equal(&read(&env, fx, &file, &req, None)?, &s.expected, s.name)?;
        ensure!(
            IoCounters::get(&env.io.counters().retries) >= retries + 2,
            "{}: transient failures were not retried",
            s.name
        );
    }
    let unscheduled = env.store.stats().unscheduled;
    ensure!(
        unscheduled == 0,
        "{unscheduled} requests bypassed the scheduler"
    );
    Ok(())
}
