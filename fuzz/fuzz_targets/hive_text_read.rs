// SPDX-License-Identifier: Apache-2.0
//! The text files of a Hive table on arbitrary bytes (`krishiv_io::HiveTextFormat`). The first byte
//! picks the serde and its properties, the rest is the file. It is read whole, then as two splits, with
//! the row index, into a table with a column of every kind the reader has.
//!
//! No input may panic, the two splits must give the rows of the whole file, and no memory may be held
//! after a scan. Seeds: the tables of `tests/fixtures/spark-4.2.0/hive-text.json`
//! (`tests/scripts/fuzz_seed_hive_text.py`).
#![no_main]

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use krishiv_common::config::Config;
use krishiv_common::secret::OptionValue;
use krishiv_io::{
    ByteRange, FileFormat, FileRef, FormatOptions, HiveTextFormat, IoConfig, IoContext,
    IoScheduler, ScanOptions, ScanRequest, ScanStream, StoreId,
};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use libfuzzer_sys::fuzz_target;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;

struct Harness {
    rt: tokio::runtime::Runtime,
    store: Arc<InMemory>,
    io: IoContext,
    pool: Arc<dyn MemoryPool>,
    typed: SchemaRef,
    strings: SchemaRef,
}

fn list(item: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("element", item, true)))
}

fn map(key: DataType, value: DataType) -> DataType {
    let entries = Fields::from(vec![
        Field::new("key", key, false),
        Field::new("value", value, true),
    ]);
    DataType::Map(
        Arc::new(Field::new("entries", DataType::Struct(entries), false)),
        false,
    )
}

fn char_field(name: &str, ddl: &str) -> Field {
    let metadata = HashMap::from([("__CHAR_VARCHAR_TYPE_STRING".to_owned(), ddl.to_owned())]);
    Field::new(name, DataType::Utf8View, true).with_metadata(metadata)
}

/// One column of every kind the reader has.
fn typed() -> SchemaRef {
    let point = Fields::from(vec![
        Field::new("x", DataType::Int32, true),
        Field::new("y", list(DataType::Utf8View), true),
        char_field("z", "varchar(2)"),
    ]);
    let kinds = [
        DataType::Int32,
        DataType::Utf8View,
        list(DataType::Int64),
        map(DataType::Utf8View, list(DataType::Float64)),
        DataType::Struct(point),
        DataType::Boolean,
        DataType::Int8,
        DataType::Int16,
        DataType::Float32,
        DataType::Decimal128(10, 2),
        DataType::Date32,
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        DataType::BinaryView,
        list(map(DataType::Int32, DataType::Utf8View)),
    ];
    let mut fields: Vec<Field> = kinds
        .into_iter()
        .enumerate()
        .map(|(i, dt)| Field::new(format!("c{i}"), dt, true))
        .collect();
    fields.push(char_field("fixed", "char(3)"));
    // Last, so that it takes the rest of the line when the table says so.
    fields.push(Field::new("rest", DataType::Utf8View, true));
    Arc::new(Schema::new(fields))
}

fn harness() -> &'static Harness {
    static H: OnceLock<Harness> = OnceLock::new();
    H.get_or_init(|| {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let store = Arc::new(InMemory::new());
        // No caching across inputs: every input is a new file at one path.
        let sched = IoScheduler::new(IoConfig {
            metadata_cache_bytes: 0,
            ..IoConfig::default()
        });
        sched.register_store(
            StoreId::new("memory://fuzz"),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
            limit: Some(512 << 20),
            ..MemoryConfig::default()
        });
        let strings = (0..4).map(|i| Field::new(format!("s{i}"), DataType::Utf8View, true));
        Harness {
            rt,
            store,
            io: sched.context(),
            pool,
            typed: typed(),
            strings: Arc::new(Schema::new(strings.collect::<Vec<_>>())),
        }
    })
}

/// The serde's properties, one bit of `pick` each.
fn options(pick: u8) -> (FormatOptions, bool) {
    let csv = pick & 1 != 0;
    let mut pairs = vec![("serde", if csv { "csv" } else { "lazy" })];
    let mut add = |bit: u8, pair| {
        if pick & bit != 0 {
            pairs.push(pair);
        }
    };
    if csv {
        add(2, ("separatorChar", "\t"));
        add(4, ("quoteChar", "'"));
        add(8, ("escapeChar", "é"));
    } else {
        add(2, ("field.delim", ","));
        add(4, ("escape.delim", "\\"));
        add(8, ("serialization.last.column.takes.rest", "true"));
        add(16, ("serialization.null.format", ""));
        add(32, ("serialization.encoding", "ISO-8859-1"));
        // The column separator again: one byte with two meanings.
        add(64, ("colelction.delim", ","));
        add(128, ("mapkey.delim", ":"));
    }
    let user: BTreeMap<String, OptionValue> = pairs
        .into_iter()
        .map(|(k, v)| (k.to_owned(), OptionValue::from_user(k, v.to_owned())))
        .collect();
    let parsed = HiveTextFormat.options().parse(&user, &Config::new());
    (parsed.unwrap().0, csv)
}

/// The rows of the splits, one batch each; nothing when a split ends in an error.
async fn rows(
    h: &Harness,
    file: &FileRef,
    splits: &[ByteRange],
    req: &ScanRequest,
    o: &FormatOptions,
) -> Option<Vec<RecordBatch>> {
    let mut out = Some(Vec::new());
    for split in splits {
        let id = h.pool.register("scan", None);
        let mem = Reservation::new(Arc::clone(&h.pool), id);
        let opened = ScanStream::open(
            &h.io,
            &HiveTextFormat,
            file.clone(),
            *split,
            req,
            o,
            mem,
            ScanOptions::default(),
        )
        .await;
        match opened {
            Ok(mut s) => loop {
                match s.next_batch().await {
                    Ok(Some(b)) => {
                        if let Some(out) = &mut out {
                            out.extend((0..b.num_rows()).map(|i| b.slice(i, 1)));
                        }
                    }
                    Ok(None) => break,
                    Err(_) => {
                        out = None;
                        break;
                    }
                }
            },
            Err(_) => out = None,
        }
        // Checked before the unregister, which would hide a leaked reservation.
        assert_eq!(h.pool.reserved(), 0, "a scan held memory after it ended");
        h.pool.unregister(id);
    }
    out
}

fuzz_target!(|data: &[u8]| {
    let Some((&pick, bytes)) = data.split_first() else {
        return;
    };
    let h = harness();
    let (o, csv) = options(pick);
    h.rt.block_on(async {
        let path = Path::from("f");
        object_store::ObjectStoreExt::put(h.store.as_ref(), &path, bytes.to_vec().into())
            .await
            .unwrap();
        let meta = object_store::ObjectStoreExt::head(h.store.as_ref(), &path)
            .await
            .unwrap();
        let file = FileRef::from_meta(StoreId::new("memory://fuzz"), &meta);
        let mut req = ScanRequest::all(Arc::clone(if csv { &h.strings } else { &h.typed }));
        req.metadata_cols.row_index = true;
        let half = file.size / 2;
        let whole = rows(h, &file, &[ByteRange::whole(file.size)], &req, &o).await;
        let parts = [ByteRange::new(0, half), ByteRange::new(half, file.size)];
        let split = rows(h, &file, &parts, &req, &o).await;
        assert!(
            whole == split,
            "two splits read other rows than the whole file"
        );
    });
});
