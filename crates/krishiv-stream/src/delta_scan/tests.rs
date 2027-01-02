// SPDX-License-Identifier: Apache-2.0
//! Tests of [`StreamDeltaScan`] over a table kept in memory, one change per version.

use std::collections::VecDeque;
use std::sync::Mutex;

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use krishiv_exec::physical::{ScanFilter, ScanId, ScanNode};
use krishiv_plan::{ReadSource, Scan};
use krishiv_types::batch::Weights;

use super::*;

/// A table whose version `v` made the changes `versions[v]`: values and their weights. Each version is one
/// unit, described by its number.
#[derive(Debug)]
pub(crate) struct MemoryChanges {
    versions: Vec<Vec<(i64, i64)>>,
    exact: bool,
    /// The data type of the batches read, when it is not the schema's.
    reads: DataType,
    asked: Mutex<Vec<(Option<i64>, i64)>>,
    /// The bytes of every unit of a snapshot.
    unit_bytes: Option<u64>,
}

impl MemoryChanges {
    pub(crate) fn new(versions: &[&[(i64, i64)]]) -> Self {
        Self {
            versions: versions.iter().map(|changes| changes.to_vec()).collect(),
            exact: false,
            reads: DataType::Int64,
            asked: Mutex::default(),
            unit_bytes: None,
        }
    }

    /// Tells the size of its units: 10 bytes each.
    pub(crate) fn sized(versions: &[&[(i64, i64)]]) -> Self {
        Self {
            unit_bytes: Some(10),
            ..Self::new(versions)
        }
    }
}

fn schema(data_type: DataType) -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", data_type, true)]))
}

impl ChangeSource for MemoryChanges {
    fn schema(&self) -> SchemaRef {
        schema(DataType::Int64)
    }

    fn filters_exactly(&self) -> bool {
        self.exact
    }

    fn units(
        &self,
        from: Option<TableVersion>,
        to: TableVersion,
    ) -> BoxFuture<'_, Result<Vec<ChangeUnit>>> {
        let from = from.map(|version| version.0);
        self.asked.lock().unwrap().push((from, to.0));
        let units = (from.map_or(0, |from| from + 1)..=to.0)
            .map(|version| ChangeUnit {
                version: 7,
                descriptor: version.to_le_bytes().into(),
            })
            .collect();
        ready(Ok(units)).boxed()
    }

    fn snapshot_bytes(&self, to: TableVersion) -> BoxFuture<'_, Result<Option<Vec<u64>>>> {
        let sizes = (self.unit_bytes).map(|bytes| (0..=to.0).map(|_| bytes).collect());
        ready(Ok(sizes)).boxed()
    }

    fn reader(&self, unit: ChangeUnit) -> BoxFuture<'_, Result<Box<dyn ChangeReader>>> {
        assert_eq!(unit.version, 7);
        let version = i64::from_le_bytes(unit.descriptor[..].try_into().unwrap());
        let changes = &self.versions[usize::try_from(version).unwrap()];
        let values = Int64Array::from_iter_values(changes.iter().map(|(value, _)| *value));
        let weights = Int64Array::from_iter_values(changes.iter().map(|(_, weight)| *weight));
        let values = arrow_cast::cast(&values, &self.reads).unwrap();
        let data = RecordBatch::try_new(schema(self.reads.clone()), vec![values]).unwrap();
        let batch = Batch::with_weights(data, Weights::Column(weights)).unwrap();
        ready(Ok(
            Box::new(Batches(VecDeque::from([batch]))) as Box<dyn ChangeReader>
        ))
        .boxed()
    }
}

struct Batches(VecDeque<Batch>);

impl ChangeReader for Batches {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<Batch>>> {
        ready(Ok(self.0.pop_front())).boxed()
    }
}

pub(crate) fn plan(from: Option<i64>, to: Option<i64>) -> StreamDeltaScanPlan {
    StreamDeltaScanPlan {
        scan: ScanNode {
            decided: None,
            id: ScanId(1),
            scan: Scan {
                source: ReadSource::Table {
                    name: vec!["t".to_owned()],
                    options: BTreeMap::new(),
                    time_travel: None,
                },
                output: Vec::new(),
                identity: None,
                version: None,
                variant_requests: Vec::new(),
            },
            projection: Vec::new(),
            filter: None,
            runtime_filters: Vec::new(),
            row_stage: krishiv_exec::RowStageSettings::default(),
            row_id: false,
        },
        from: from.map(TableVersion),
        to: to.map(TableVersion),
    }
}

const ID: SourceId = SourceId(4);

fn at(version: i64) -> SourceOffset {
    Position::At(TableVersion(version)).offset()
}

fn three_versions() -> Arc<MemoryChanges> {
    Arc::new(MemoryChanges::new(&[
        &[(1, 1), (2, 1)],
        &[(3, 2)],
        &[(1, -1), (4, 1)],
    ]))
}

fn scan(from: Option<i64>, to: i64, source: &Arc<MemoryChanges>) -> StreamDeltaScan {
    let source = Arc::clone(source) as Arc<dyn ChangeSource>;
    delta_scan(&plan(from, Some(to)), ID, source).unwrap()
}

/// The units from the scan's first offset to its latest, as a query's first epoch plans them.
pub(crate) async fn planned(scan: &StreamDeltaScan) -> Vec<ReadUnit> {
    let split = scan.splits().await.unwrap().remove(0);
    let from = scan.initial_offset(split.clone(), true).await.unwrap();
    let start = BTreeMap::from([(split.clone(), from.clone())]);
    let mut latest = scan.latest_offset(&start, &ReadLimit::All).await.unwrap();
    let to = latest.remove(&split);
    assert!(to.is_some());
    scan.read_units(split, from, to).await.unwrap()
}

async fn rows(scan: &StreamDeltaScan, units: &[ReadUnit]) -> Vec<(i64, i64)> {
    let mut rows = Vec::new();
    for unit in units {
        let mut reader = scan.reader(unit.clone()).await.unwrap();
        while let SplitEvent::Data(batch) = reader.next().await.unwrap() {
            let values = batch.data().column(0);
            let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
            let Weights::Column(weights) = batch.weights() else {
                panic!("a change has weights");
            };
            rows.extend((0..values.len()).map(|row| (values.value(row), weights.value(row))));
        }
    }
    rows
}

#[tokio::test]
async fn without_a_start_it_reads_the_table_and_with_one_the_changes_after_it() {
    let source = three_versions();
    let whole = scan(None, 1, &source);
    assert_eq!(
        rows(&whole, &planned(&whole).await).await,
        [(1, 1), (2, 1), (3, 2)]
    );
    let range = scan(Some(1), 2, &source);
    assert_eq!(
        rows(&range, &planned(&range).await).await,
        [(1, -1), (4, 1)]
    );
    assert_eq!(*source.asked.lock().unwrap(), [(None, 1), (Some(1), 2)]);
}

#[tokio::test]
async fn an_unchanged_table_is_not_asked() {
    let source = three_versions();
    let scan = scan(Some(2), 2, &source);
    assert!(planned(&scan).await.is_empty());
    assert!(source.asked.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_replayed_range_is_read_again_whatever_the_plan_covers() {
    let source = three_versions();
    let first = scan(None, 2, &source);
    let units = planned(&first).await;
    // A restarted query has a new plan, and the offsets and units of the epoch it repeats.
    let restarted = scan(Some(2), 2, &source);
    let split = SplitId::new(SPLIT);
    let to = at(2);
    let again = restarted
        .read_units(split, Position::Start.offset(), Some(to))
        .await;
    assert_eq!(again.unwrap(), units);
    assert_eq!(rows(&restarted, &units).await, rows(&first, &units).await);
}

#[tokio::test]
async fn the_position_moves_when_the_unit_ends() {
    let source = three_versions();
    let scan = scan(Some(0), 2, &source);
    let units = planned(&scan).await;
    assert_eq!(
        units.iter().map(|unit| unit.index).collect::<Vec<_>>(),
        [0, 1]
    );
    let mut reader = scan.reader(units[0].clone()).await.unwrap();
    assert!(matches!(reader.next().await, Ok(SplitEvent::Data(_))));
    assert_eq!(reader.position(), at(0));
    for _ in 0..2 {
        assert!(matches!(reader.next().await, Ok(SplitEvent::End)));
        assert_eq!(reader.position(), at(2));
    }
}

#[test]
fn a_plan_the_feed_cannot_run_is_refused() {
    let refused = |plan: &StreamDeltaScanPlan, exact: bool| {
        let source = MemoryChanges {
            exact,
            ..MemoryChanges::new(&[])
        };
        delta_scan(plan, ID, Arc::new(source)).is_err()
    };
    assert!(refused(&plan(None, None), false));

    let mut row_id = plan(None, Some(0));
    row_id.scan.row_id = true;
    assert!(refused(&row_id, false));

    let mut filtered = plan(None, Some(0));
    filtered.scan.filter = Some(ScanFilter {
        layout: Vec::new(),
        predicate: Arc::new(krishiv_plan::Literal::Boolean(true).into()),
        exact: true,
    });
    assert!(refused(&filtered, false));
    assert!(!refused(&filtered, true));
}

#[tokio::test]
async fn a_batch_of_other_columns_is_an_error() {
    let source = Arc::new(MemoryChanges {
        reads: DataType::Int32,
        ..MemoryChanges::new(&[&[(1, 1)]])
    });
    let scan = scan(None, 0, &source);
    let unit = planned(&scan).await.remove(0);
    let mut reader = scan.reader(unit).await.unwrap();
    assert!(reader.next().await.is_err());
}

#[tokio::test]
async fn offsets_and_units_of_another_form_are_errors() {
    let source = three_versions();
    let scan = scan(None, 2, &source);
    let split = SplitId::new(SPLIT);
    for offset in [
        SourceOffset::new(PART_VERSION + 1, &[]),
        SourceOffset::new(PART_VERSION, &[0; 23]),
        // All units of a snapshot are the version, not a part of it.
        SourceOffset::new(PART_VERSION, &[1; 24]),
        SourceOffset::new(OFFSET_VERSION, &[1, 2]),
    ] {
        assert!(scan.read_units(split.clone(), offset, None).await.is_err());
    }
    let backwards = scan
        .read_units(split, at(0), Some(Position::Start.offset()))
        .await;
    assert!(backwards.is_err());

    let unit = planned(&scan).await.remove(0);
    let newer = ReadUnit {
        version: UNIT_VERSION + 1,
        ..unit.clone()
    };
    let short = ReadUnit {
        descriptor: unit.descriptor[..UNIT_HEADER - 1].into(),
        ..unit
    };
    for unit in [newer, short] {
        assert!(scan.reader(unit).await.is_err());
    }
}

/// The ends of the epochs of `scan` under `limit`, and the rows of each.
async fn epochs(scan: &StreamDeltaScan, limit: &ReadLimit) -> Vec<(SourceOffset, Vec<(i64, i64)>)> {
    let split = SplitId::new(SPLIT);
    let mut from = scan.initial_offset(split.clone(), true).await.unwrap();
    let mut epochs = Vec::new();
    loop {
        let start = BTreeMap::from([(split.clone(), from.clone())]);
        let mut latest = scan.latest_offset(&start, limit).await.unwrap();
        let to = latest.remove(&split).unwrap();
        if to == from {
            return epochs;
        }
        let units = scan.read_units(split.clone(), from, Some(to.clone()));
        let units = units.await.unwrap();
        epochs.push((to.clone(), rows(scan, &units).await));
        from = to;
    }
}

fn part(version: i64, done: usize, of: usize) -> SourceOffset {
    let version = TableVersion(version);
    Position::Part(Part { version, done, of }).offset()
}

#[tokio::test]
async fn a_byte_limit_cuts_the_snapshot_between_its_units() {
    let source = Arc::new(MemoryChanges::sized(&[&[(1, 1)], &[(2, 1)], &[(3, 1)]]));
    let scan = scan(None, 2, &source);
    let (one, two, three) = (vec![(1, 1)], vec![(2, 1)], vec![(3, 1)]);
    let by_one = [
        (part(2, 1, 3), one.clone()),
        (part(2, 2, 3), two.clone()),
        (at(2), three.clone()),
    ];
    // A limit below the size of a unit still reads one.
    for bytes in [0, 1, 10, 19] {
        assert_eq!(epochs(&scan, &ReadLimit::MaxBytes(bytes)).await, by_one);
    }
    let by_two = [
        (part(2, 2, 3), [one.clone(), two.clone()].concat()),
        (at(2), three.clone()),
    ];
    let composite = ReadLimit::Composite(vec![ReadLimit::MaxBytes(99), ReadLimit::MaxBytes(20)]);
    assert_eq!(epochs(&scan, &composite).await, by_two);
    let whole = [(at(2), [one, two, three].concat())];
    for limit in [ReadLimit::MaxBytes(30), ReadLimit::All] {
        assert_eq!(epochs(&scan, &limit).await, whole);
    }
}

#[tokio::test]
async fn only_a_snapshot_of_known_sizes_is_cut() {
    let limit = ReadLimit::MaxBytes(1);
    let unsized_table = three_versions();
    assert_eq!(
        epochs(&scan(None, 2, &unsized_table), &limit).await.len(),
        1
    );
    let sized = Arc::new(MemoryChanges::sized(&[&[(1, 1)], &[(2, 1)], &[(3, 1)]]));
    assert_eq!(
        epochs(&scan(Some(0), 2, &sized), &limit).await,
        [(at(2), vec![(2, 1), (3, 1)])]
    );
}

#[tokio::test]
async fn parts_that_do_not_fit_are_errors() {
    let source = Arc::new(MemoryChanges::sized(&[&[(1, 1)], &[(2, 1)], &[(3, 1)]]));
    let scan = scan(None, 2, &source);
    for (from, to) in [
        // Of another version, of a table with other files, backwards, and after the snapshot.
        (part(1, 1, 2), at(2)),
        (part(2, 1, 4), at(2)),
        (part(2, 2, 3), part(2, 1, 3)),
        (at(2), part(2, 1, 3)),
        (part(2, 1, 3), Position::Start.offset()),
    ] {
        let units = scan.read_units(SplitId::new(SPLIT), from.clone(), Some(to.clone()));
        assert!(units.await.is_err(), "{from:?} to {to:?}");
    }
}
