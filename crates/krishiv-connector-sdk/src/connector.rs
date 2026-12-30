// SPDX-License-Identifier: Apache-2.0
//! The `Connector` and `Table` traits.

use crate::{
    BoxFuture, BoxStream, CheckRequest, CheckResult, ConnectorError, ConnectorProfile,
    DiscoverRequest, DiscoveredObject, Filter, Options, PlanContext, PushdownResult, ReadContext,
    ReadTask, ScanPlan, ScanRequest, Statistics, StreamContext, StreamSource, Write,
    WriteCapabilities, WriteContext, WriteHandle, WriteRequest,
};
use crate::{OptionSpec, TaskWriter};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

/// What `begin_write` returns: the job writer and the handle every task writer receives.
type BeganWrite = (Box<dyn Write>, WriteHandle);

/// A connector's version; a major bump means opaque bytes (partitions, commit messages) changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnectorVersion {
    /// Major.
    pub major: u16,
    /// Minor.
    pub minor: u16,
}

impl ConnectorVersion {
    /// Version `major.minor`.
    #[must_use]
    pub const fn new(major: u16, minor: u16) -> Self {
        Self { major, minor }
    }
}

/// Why a table is being opened.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum OpenMode {
    /// Discover the schema (analysis time).
    Analyze,
    /// Execution: the schema is already known; do not rediscover.
    Execute {
        /// The analyzed schema.
        schema: SchemaRef,
        /// The pinned snapshot, if the table reported one.
        snapshot: Option<u64>,
    },
}

/// A request to open a table.
#[derive(Clone)]
#[non_exhaustive]
pub struct OpenRequest {
    /// Analyze or execute.
    pub mode: OpenMode,
    /// The user's options, classified.
    pub options: Options,
    /// The paths of `load(paths)` or `save(path)`, if any.
    pub paths: Vec<String>,
    /// A user-supplied schema, if any; the connector checks or adopts it.
    pub user_schema: Option<SchemaRef>,
}

/// Paths are counted, not printed: a URL path may carry a password.
impl fmt::Debug for OpenRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenRequest")
            .field("mode", &self.mode)
            .field("options", &self.options)
            .field("paths", &self.paths.len())
            .field("user_schema", &self.user_schema)
            .finish()
    }
}

impl OpenRequest {
    /// An analyze-mode request.
    #[must_use]
    pub fn analyze(options: Options, paths: Vec<String>, user_schema: Option<SchemaRef>) -> Self {
        Self {
            mode: OpenMode::Analyze,
            options,
            paths,
            user_schema,
        }
    }
}

/// A named connector, registered once per runtime.
pub trait Connector: Send + Sync + 'static {
    /// The short, lower-case name used in `format("...")` and `USING`.
    fn name(&self) -> Cow<'_, str>;
    /// The connector's version.
    fn version(&self) -> ConnectorVersion;
    /// Declared options; `None` makes every option value sensitive (keys-only display).
    fn options(&self) -> Option<Cow<'_, [OptionSpec]>> {
        None
    }
    /// Open a table.
    fn open<'a>(
        &'a self,
        req: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>>;
    /// Open a streaming read. The source keeps `cx` for as long as it needs the engine's services. The
    /// default refuses.
    ///
    /// # Errors
    /// The connector does not stream, or an option is not valid. A connector should connect on first use,
    /// not here, so that a query is analyzed without the outside system.
    fn open_stream<'a>(
        &'a self,
        _req: &'a OpenRequest,
        _cx: StreamContext,
    ) -> BoxFuture<'a, Result<Arc<dyn StreamSource>, ConnectorError>> {
        Box::pin(async {
            Err(ConnectorError::unsupported(
                "this connector does not support streaming reads",
            ))
        })
    }

    /// What the connector declares about itself, for its [`Manifest`](crate::Manifest).
    fn profile(&self) -> ConnectorProfile {
        ConnectorProfile::new()
    }

    /// Run the setup checks named by [`ConnectorProfile::checks`], one result each, in that
    /// order; a step after a failed one is [`CheckResult::not_run`]. The engine checks the
    /// declared options first and enforces the time limit. Default: no checks of its own (the
    /// engine then tries [`Connector::open`]).
    ///
    /// An error is for a test that could not run at all; a source that fails a step is a result.
    fn check<'a>(
        &'a self,
        _req: &'a CheckRequest,
        _cx: PlanContext,
    ) -> BoxFuture<'a, Result<Vec<CheckResult>, ConnectorError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// List what the source holds. Default: unsupported.
    fn discover<'a>(
        &'a self,
        _req: &'a DiscoverRequest,
        _cx: PlanContext,
    ) -> BoxFuture<'a, Result<Vec<DiscoveredObject>, ConnectorError>> {
        Box::pin(async {
            Err(ConnectorError::unsupported(
                "this connector does not list what its source holds",
            ))
        })
    }
}

/// One opened table. `Debug` must print only option keys, never values.
pub trait Table: Send + Sync + fmt::Debug {
    /// The table schema.
    fn schema(&self) -> SchemaRef;

    /// The pinned snapshot version, if the source has one.
    fn snapshot(&self) -> Option<u64> {
        None
    }

    /// Statistics, if known.
    fn statistics(&self) -> Option<Statistics> {
        None
    }

    /// Offer filters; called once per scan of a plan, while the plan is built. It only decides what
    /// the connector can take and does no I/O (that belongs in [`Table::plan_scan`]), so it is not
    /// async. Default: nothing is pushed.
    ///
    /// # Errors
    /// Whatever the connector raises for filters it cannot look at.
    fn push_filters(&self, filters: &[Filter]) -> Result<PushdownResult, ConnectorError> {
        Ok(PushdownResult::unsupported(filters.len()))
    }

    /// Plan the partitions of a scan.
    fn plan_scan<'a>(
        &'a self,
        req: &'a ScanRequest,
        cx: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>>;

    /// Read one partition. The returned stream is `'static`: it outlives the call.
    fn read<'a>(
        &'a self,
        task: ReadTask<'a>,
        cx: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<BoxStream<'static, Result<RecordBatch, ConnectorError>>, ConnectorError>,
    >;

    /// Which write modes the table supports. Default: none.
    fn capabilities(&self) -> WriteCapabilities {
        WriteCapabilities::NONE
    }

    /// Start a write job. Default: unsupported.
    fn begin_write<'a>(
        &'a self,
        _req: &'a WriteRequest,
        _cx: WriteContext,
    ) -> BoxFuture<'a, Result<BeganWrite, ConnectorError>> {
        Box::pin(async {
            Err(ConnectorError::unsupported(
                "this connector does not support writes",
            ))
        })
    }

    /// A writer for one task attempt. Default: unsupported.
    fn task_writer<'a>(
        &'a self,
        _handle: &'a WriteHandle,
        _partition: u32,
        _attempt: u32,
        _cx: WriteContext,
    ) -> BoxFuture<'a, Result<Box<dyn TaskWriter>, ConnectorError>> {
        Box::pin(async {
            Err(ConnectorError::unsupported(
                "this connector does not support writes",
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        CommitError, CompareOp, ContextHost, Filter, FilterSupport, Lease, LeaseGuard, Literal,
        WriteHandle, WriteMode,
    };
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};

    struct Free;

    impl LeaseGuard for Free {
        fn resize(&mut self, _: usize) -> Result<(), ConnectorError> {
            Ok(())
        }
    }

    /// A table of `0..n` that supports no pushdown and no writes: everything is the trait default.
    #[derive(Debug)]
    struct Range(i64);

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    impl Table for Range {
        fn schema(&self) -> SchemaRef {
            schema()
        }
        fn plan_scan<'a>(
            &'a self,
            _r: &'a ScanRequest,
            _cx: PlanContext,
        ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
            Box::pin(async { Ok(ScanPlan::new(vec![crate::Partition::new(vec![])], true)) })
        }
        fn read<'a>(
            &'a self,
            _t: ReadTask<'a>,
            _cx: ReadContext,
        ) -> BoxFuture<
            'a,
            Result<BoxStream<'static, Result<RecordBatch, ConnectorError>>, ConnectorError>,
        > {
            let n = self.0;
            Box::pin(async move {
                let b = RecordBatch::try_new(
                    schema(),
                    vec![Arc::new(Int64Array::from_iter_values(0..n))],
                )
                .map_err(|e| ConnectorError::io(e.to_string()))?;
                let s: BoxStream<'static, _> = Box::pin(OnceStream(Some(Ok(b))));
                Ok(s)
            })
        }
    }

    struct OnceStream(Option<Result<RecordBatch, ConnectorError>>);
    impl futures_core::Stream for OnceStream {
        type Item = Result<RecordBatch, ConnectorError>;
        fn poll_next(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            std::task::Poll::Ready(self.0.take())
        }
    }

    struct Host;
    impl ContextHost for Host {
        fn cancelled(&self) -> BoxFuture<'static, ()> {
            Box::pin(std::future::pending())
        }
        fn run_blocking(
            &self,
            job: Box<dyn FnOnce() + Send>,
        ) -> BoxFuture<'static, Result<(), ConnectorError>> {
            job();
            Box::pin(async { Ok(()) })
        }
        fn add_metric(&self, _: &str, _: u64) {}
        fn reserve(&self, _: usize) -> Result<Lease, ConnectorError> {
            Ok(Lease::new(Box::new(Free)))
        }
    }

    #[test]
    fn defaults_push_nothing_and_refuse_writes() {
        let t = Range(3);
        let filters = [Filter::Compare {
            column: vec!["id".into()],
            op: CompareOp::Gt,
            value: Literal::Int(0),
        }];
        let r = t.push_filters(&filters).unwrap();
        assert_eq!(r.support, vec![FilterSupport::Unsupported]);
        assert!(!t.capabilities().allows(WriteMode::Append));
        let wr = WriteRequest::new(WriteMode::Append, schema(), "w1");
        let cx = WriteContext::new(Arc::new(Host));
        let err = futures::executor::block_on(t.begin_write(&wr, cx))
            .err()
            .expect("unsupported");
        assert_eq!(err.class, "KRISHIV_UNSUPPORTED_FEATURE");
    }

    #[test]
    fn plan_then_read_returns_the_rows() {
        let t = Range(4);
        let host: Arc<dyn ContextHost> = Arc::new(Host);
        let req = ScanRequest::default();
        let plan =
            futures::executor::block_on(t.plan_scan(&req, PlanContext::new(Arc::clone(&host))))
                .unwrap();
        assert_eq!(plan.partitions.len(), 1);
        let task = ReadTask::new(&req, &plan.shared, &plan.partitions[0]);
        let mut s = futures::executor::block_on(t.read(task, ReadContext::new(host))).unwrap();
        let first =
            futures::executor::block_on(std::future::poll_fn(|cx| s.as_mut().poll_next(cx)));
        assert_eq!(first.unwrap().unwrap().num_rows(), 4);
    }
    /// A connector that declares nothing: `options` is the trait default.
    struct Bare;
    impl Connector for Bare {
        fn name(&self) -> Cow<'_, str> {
            Cow::Borrowed("bare")
        }
        fn version(&self) -> ConnectorVersion {
            ConnectorVersion::new(1, 2)
        }
        fn open<'a>(
            &'a self,
            _: &'a OpenRequest,
        ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
            Box::pin(async { Ok(Arc::new(Range(1)) as Arc<dyn Table>) })
        }
    }

    #[test]
    fn a_connector_that_declares_nothing_has_a_manifest_and_no_checks() {
        let manifest = crate::Manifest::of(&Bare);
        assert_eq!(manifest.manifest_version, crate::MANIFEST_VERSION);
        assert_eq!(manifest.name, "bare");
        assert_eq!(manifest.connector_version, ConnectorVersion::new(1, 2));
        assert!(manifest.fields.is_none());
        assert_eq!(manifest.profile, crate::ConnectorProfile::default());
        assert!(manifest.profile.read);
        assert!(!manifest.profile.write.allows(WriteMode::Append));

        let req = CheckRequest::new(Options::new(), Vec::new());
        let cx = PlanContext::new(Arc::new(Host));
        let checks = futures::executor::block_on(Bare.check(&req, cx.clone())).unwrap();
        assert!(checks.is_empty());
        let discover = DiscoverRequest::new(req, 10).under(vec!["s".into()]);
        let err =
            futures::executor::block_on(Bare.discover(&discover, cx)).expect_err("unsupported");
        assert_eq!(err.class, "KRISHIV_UNSUPPORTED_FEATURE");
    }

    #[test]
    fn every_default_and_host_call_behaves_as_documented() {
        use futures::FutureExt as _;

        let t = Range(2);
        assert!(t.snapshot().is_none());
        assert!(Bare.options().is_none());
        assert_eq!(Bare.version().minor, 2);
        let req = OpenRequest::analyze(Options::new(), Vec::new(), None);
        let refused = Bare
            .open_stream(&req, StreamContext::new(Arc::new(Host)))
            .now_or_never()
            .unwrap()
            .unwrap_err();
        assert_eq!(refused.kind, crate::ConnectorErrorKind::Unsupported);

        let cx = WriteContext::new(Arc::new(Host));
        let err = futures::executor::block_on(t.task_writer(&WriteHandle::default(), 0, 0, cx))
            .err()
            .expect("unsupported");
        assert_eq!(err.class, "KRISHIV_UNSUPPORTED_FEATURE");

        // Cancellation never resolves on this host; the blocking job runs inline.
        let cx = ReadContext::new(Arc::new(Host));
        assert!(cx.cancelled().now_or_never().is_none());
        assert_eq!(
            futures::executor::block_on(cx.spawn_blocking(|| 7)).unwrap(),
            7
        );
        let lease = Host.reserve(8).unwrap();
        assert_eq!(format!("{lease:?}"), "Lease");
        Host.add_metric("rows", 1);

        let failed = CommitError::Failed(ConnectorError::io("down"));
        assert!(failed.to_string().starts_with("commit failed"));
        let unknown = CommitError::StateUnknown(ConnectorError::io("slow"));
        assert!(unknown.to_string().starts_with("commit state unknown"));

        let plan = ScanPlan::new(Vec::new(), true).with_shared(vec![1, 2]);
        assert_eq!(plan.shared, vec![1, 2]);
    }
}
