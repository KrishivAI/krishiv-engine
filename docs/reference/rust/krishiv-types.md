---
description: "Spark data types, DDL parsing and the Arrow-backed `Batch`: the types the session and UDF APIs speak."
---

**Version:** 0.3.0

# Module `krishiv_types`

Spark data types, DDL parsing and the Arrow-backed `Batch`: the types the session and UDF APIs speak.

[`DataType`] models Spark SQL data types with Spark's renderings
(`simpleString`, `catalogString`, `sql`, `typeName`, `json`), maps them to and from
Arrow ([`arrow`]), and parses Spark DDL type strings ([`parse_data_type`]).
[`batch::Batch`] is the engine's unit of data: Arrow columns plus row weights.

## Modules

## Module `arrow`

Spark data type ↔ Arrow mapping.

| Spark | Canonical Arrow type | Also accepted as storage |
|---|---|---|
| `boolean` | `Boolean` | |
| `tinyint` / `smallint` / `int` / `bigint` | `Int8` / `Int16` / `Int32` / `Int64` | |
| `float` / `double` | `Float32` / `Float64` | |
| `string` | `Utf8View` | `Utf8`, `LargeUtf8`; `BinaryView`, `Binary`, `LargeBinary` for bytes that are not UTF-8 |
| `binary` | `BinaryView` | `Binary`, `LargeBinary` |
| `decimal(p,s)` | `Decimal64(p, s)` for `p <= 18`, else `Decimal128(p, s)`; `Decimal64(1, 0)` for `decimal(0,0)` | `Decimal32`, `Decimal128` |
| `date` | `Date32` | |
| `timestamp` | `Timestamp(Microsecond, "UTC")` | |
| `timestamp_ntz` | `Timestamp(Microsecond, None)` | |
| `time(p)` | `Time64(Nanosecond)`, tagged when `p != 6` | |
| `interval year to month` | `Interval(YearMonth)`, tagged for other fields | |
| `interval day to second` | `Duration(Microsecond)`, tagged for other fields | |
| `interval` | `Struct<months: Int32, days: Int32, microseconds: Int64>`, children non-null and marked with [`CALENDAR_CHILD_METADATA_KEY`] (Spark's `CalendarInterval`) | `Interval(MonthDayNano)` (the session edges convert to and from it) |
| `geometry(s)` / `geography(s)` | `Struct<srid: Int32, wkb: BinaryView>`, both children non-null, always tagged | |
| `array<e>` | `List` of a field `element` (nullable when `containsNull`) | `LargeList`, `FixedSizeList` (the vector carrier, any length), any child name |
| `map<k,v>` | `Map` of a non-null struct `entries` of `key` (non-null) and `value` (nullable when `valueContainsNull`), unsorted | any child names |
| `struct<...>` | `Struct` of the fields | |
| `variant` | `Struct<metadata: BinaryView, value: BinaryView>`, both children non-null and marked with [`VARIANT_CHILD_METADATA_KEY`]; the field also carries the Arrow extension name `arrow.parquet.variant` | |

Nested children follow Spark's `ArrowUtils` names. Each child is a field
built as [`DataType::to_arrow_field`] builds a column, so it carries its
own type tag when it needs one, and a struct field's non-empty metadata
rides in [`SPARK_METADATA_KEY`]. Nesting deeper than
[`DataType::MAX_NESTING_DEPTH`] is refused.

The plan schema (Spark [`DataType`]) is the source of truth; Arrow types
and the [`SPARK_TYPE_METADATA_KEY`] field tag only carry it through storage
and edge round trips.

- **Binary-safe strings.** A string column whose bytes are not valid UTF-8
  is stored as a binary Arrow type, and its field carries the Spark type
  under [`SPARK_TYPE_METADATA_KEY`] so it reads back as `string`.
- **Decimals.** The carrier follows the declared precision alone
  ([`DECIMAL64_MAX_PRECISION`]), so one Spark type has one
  carrier between operators, in spill files and in shuffle. Client edges
  (Connect/Flight, Python, UDFs) widen to `Decimal128`, what Spark sends.
  Arrow rejects precision 0, so `decimal(0,0)` (whose only value is 0) is
  stored with precision 1 and the field tag; use the field form for it.
- **Timestamps.** `timestamp` values are UTC instants. An input Arrow
  timestamp with any zone label is a `timestamp`; re-label it to `"UTC"` at
  ingest ([`normalize_ingest_type`]). Client egress re-labels to the session
  time zone and converts strings to `Utf8`, as Spark does.
- **Times.** A `time` value is nanoseconds since midnight, the long Spark
  hashes and sends over Spark Connect; the precision lives in the field
  tag only.
- **Intervals.** The fields of an ANSI interval live in the field tag only,
  as Spark's `ArrowUtils` loses them too. A calendar interval's nanoseconds
  are always a whole number of microseconds.
- **Spatial values.** Each row holds its SRID and its WKB bytes
  (little-endian, as [`crate::geo::rewrite`] writes it for
  [`crate::geo::ByteOrder::Ndr`]), so a `geometry(any)`
  column can mix SRIDs. The struct alone does not say geometry or
  geography, so these fields always carry the tag.
- **Variants.** Each row holds its own metadata dictionary and value bytes
  (Parquet Variant v1, unshredded: shredding exists only in files). A
  null struct slot is SQL `NULL`; a Variant null is the one-byte value
  `0x00`. The field carries the canonical Arrow extension
  name ([`VARIANT_EXTENSION_NAME`]) so Arrow consumers can recognise it;
  the marked children make the tag unnecessary.

```rust
pub mod arrow { /* ... */ }
```

### Functions

#### Function `holds_variant`

**Attributes:**

- `MustUse { reason: None }`

Whether `arrow` is a variant, or holds one at any depth.

```rust
pub fn holds_variant(arrow: &arrow_schema::DataType) -> bool { /* ... */ }
```

#### Function `calendar_struct`

**Attributes:**

- `MustUse { reason: None }`

The Arrow carrier of `CALENDAR INTERVAL`: Spark's `CalendarInterval` layout, so microseconds past the `i64`
nanoseconds of `Interval(MonthDayNano)` are representable. The children are marked, so a user struct with the
same names is never read as an interval.

```rust
pub fn calendar_struct() -> arrow_schema::DataType { /* ... */ }
```

#### Function `is_calendar_struct`

**Attributes:**

- `MustUse { reason: None }`

Whether `arrow` is the struct of a calendar interval.

```rust
pub fn is_calendar_struct(arrow: &arrow_schema::DataType) -> bool { /* ... */ }
```

#### Function `is_spatial_struct`

**Attributes:**

- `MustUse { reason: None }`

Whether `arrow` is the struct of a spatial value (`GEOMETRY` or `GEOGRAPHY`): `(srid, wkb)`, both children
non-null (a NULL value holds empty ones).

```rust
pub fn is_spatial_struct(arrow: &arrow_schema::DataType) -> bool { /* ... */ }
```

#### Function `is_variant_struct`

**Attributes:**

- `MustUse { reason: None }`

Whether `arrow` is the struct of a variant value.

```rust
pub fn is_variant_struct(arrow: &arrow_schema::DataType) -> bool { /* ... */ }
```

#### Function `normalize_ingest_type`

The Arrow type an ingested column should carry: a zoned microsecond
timestamp is re-labelled to `"UTC"` (the values are already UTC instants);
every other type is returned unchanged.

```rust
pub fn normalize_ingest_type(arrow: &arrow_schema::DataType) -> arrow_schema::DataType { /* ... */ }
```

#### Function `canonical_arrow_type`

**Attributes:**

- `MustUse { reason: None }`

`arrow` with each decimal on the canonical carrier of its precision and each calendar interval on its struct:
what an Arrow value of any carrier becomes when it enters a query.

```rust
pub fn canonical_arrow_type(arrow: &arrow_schema::DataType) -> arrow_schema::DataType { /* ... */ }
```

#### Function `client_arrow_type`

**Attributes:**

- `MustUse { reason: None }`

`arrow` with each decimal on `Decimal128`: what a client reads.

```rust
pub fn client_arrow_type(arrow: &arrow_schema::DataType) -> arrow_schema::DataType { /* ... */ }
```

#### Function `edge_arrow_type`

**Attributes:**

- `MustUse { reason: None }`

`arrow` as a caller outside the engine reads it: [`client_arrow_type`], and each calendar interval as Arrow's
`Interval(MonthDayNano)` (Spark's own Arrow form of it).

```rust
pub fn edge_arrow_type(arrow: &arrow_schema::DataType) -> arrow_schema::DataType { /* ... */ }
```

#### Function `is_vector_carrier`

**Attributes:**

- `MustUse { reason: None }`

Whether `arrow` is a vector carrier: a top-level `FixedSizeList` of `Float32` or `Float64` of length `1..=`
[`MAX_VECTOR_LENGTH`].

```rust
pub fn is_vector_carrier(arrow: &arrow_schema::DataType) -> bool { /* ... */ }
```

### Constants and Statics

#### Constant `SPARK_TYPE_METADATA_KEY`

Arrow field-metadata key holding the Spark type (its `catalogString`)
when the field's Arrow type alone does not determine it.

```rust
pub const SPARK_TYPE_METADATA_KEY: &str = "krishiv.spark_type";
```

#### Constant `SPARK_METADATA_KEY`

Arrow field-metadata key holding a struct field's Spark `Metadata` (its
JSON), when it has any.

```rust
pub const SPARK_METADATA_KEY: &str = "krishiv.spark_metadata";
```

#### Constant `TIMESTAMP_ARROW_TIME_ZONE`

Time zone of the canonical Arrow type for `timestamp` values, which are
UTC instants; the session time zone is applied only at the edges.

```rust
pub const TIMESTAMP_ARROW_TIME_ZONE: &str = "UTC";
```

#### Constant `SPATIAL_SRID_FIELD`

Name of the SRID child (`Int32`) of a spatial value's struct.

```rust
pub const SPATIAL_SRID_FIELD: &str = "srid";
```

#### Constant `SPATIAL_WKB_FIELD`

Name of the WKB child of a spatial value's struct.

```rust
pub const SPATIAL_WKB_FIELD: &str = "wkb";
```

#### Constant `VARIANT_METADATA_FIELD`

Name of the metadata-dictionary child of a variant value's struct.

```rust
pub const VARIANT_METADATA_FIELD: &str = "metadata";
```

#### Constant `VARIANT_VALUE_FIELD`

Name of the value child of a variant value's struct.

```rust
pub const VARIANT_VALUE_FIELD: &str = "value";
```

#### Constant `VARIANT_CHILD_METADATA_KEY`

Arrow field-metadata key on the two children of a variant struct (value
`metadata` / `value`), so the struct's Arrow type alone says `variant`
and never reads as a user `struct<metadata: binary, value: binary>`.

```rust
pub const VARIANT_CHILD_METADATA_KEY: &str = "krishiv.variant";
```

#### Constant `VARIANT_EXTENSION_NAME`

The canonical Arrow extension name of a variant field.

```rust
pub const VARIANT_EXTENSION_NAME: &str = "arrow.parquet.variant";
```

#### Constant `DECIMAL64_MAX_PRECISION`

The largest precision on the `Decimal64` carrier; above it a decimal is on
`Decimal128`. Setting this to 0 puts every decimal back on `Decimal128`.

```rust
pub const DECIMAL64_MAX_PRECISION: u8 = 18;
```

#### Constant `CALENDAR_CHILD_METADATA_KEY`

The child marker of a calendar interval's struct (its value is the child's name).

```rust
pub const CALENDAR_CHILD_METADATA_KEY: &str = "krishiv.calendar";
```

#### Constant `CALENDAR_MONTHS_FIELD`

The months child of a calendar interval's struct.

```rust
pub const CALENDAR_MONTHS_FIELD: &str = "months";
```

#### Constant `CALENDAR_DAYS_FIELD`

The days child of a calendar interval's struct.

```rust
pub const CALENDAR_DAYS_FIELD: &str = "days";
```

#### Constant `CALENDAR_MICROS_FIELD`

The microseconds child of a calendar interval's struct.

```rust
pub const CALENDAR_MICROS_FIELD: &str = "microseconds";
```

#### Constant `MAX_VECTOR_LENGTH`

The longest vector the engine carries as a `FixedSizeList`: the bound keeps `N` times a batch's rows
far from the `i32` offsets of the plain list it becomes at an expression input.

```rust
pub const MAX_VECTOR_LENGTH: i32 = 65_536;
```

## Module `bad_record`

Records kept by `onBadRecord=dead_letter` (0.4 stream-input-safety,
step 4): what a decoder could not parse and the rows a stateless
operator's expression failed on, on their way to the dead-letter table.

A scan's decoders and the operators above it put them into the
[`BadRecords`] of their task; whoever runs the task takes them out and
writes them with [`bad_records_batch`]. Every dead-letter table has one
schema, [`bad_records_schema`], whatever the query reads.

```rust
pub mod bad_record { /* ... */ }
```

### Types

#### Struct `BadRecord`

One record a query left out.

```rust
pub struct BadRecord {
    pub source: Option<String>,
    pub split: Option<String>,
    pub offset: Option<String>,
    pub record: Vec<u8>,
    pub operator: Option<String>,
    pub error_class: String,
    pub error_message: String,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `source` | `Option<String>` | What the record was read from: a table's name or the read path. |
| `split` | `Option<String>` | The part of the source: a file's path. |
| `offset` | `Option<String>` | The record's place in the split, in the source's own terms. |
| `record` | `Vec<u8>` | The raw text or bytes for a record that could not be decoded; the<br>operator's input row as JSON for a failed expression. |
| `operator` | `Option<String>` | The operator whose expression failed; `None` for a decoder. |
| `error_class` | `String` | The error's class. |
| `error_message` | `String` | The error's message. |

##### Implementations

###### Methods

- ```rust
  pub fn new(record: impl Into<Vec<u8>>, error: &KrishivError) -> Self { /* ... */ }
  ```
  `record` and the error it raised; the place is unknown so far.

- ```rust
  pub fn at(self: Self, offset: &impl ToString) -> Self { /* ... */ }
  ```
  The same record at `offset` of its split.

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> BadRecord { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &BadRecord) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `BadRecords`

The bad records of one task since they were last taken, and how many the
task left out: at most [`MAX_BAD_RECORD_BYTES`] of records, then the query
fails rather than lose one. The count can be higher than the number of
records: Avro gives up the rest of a damaged block as one record.

```rust
pub struct BadRecords {
    // Some fields omitted
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| *private fields* | ... | *Some fields have been omitted* |

##### Implementations

###### Methods

- ```rust
  pub fn with_limit(limit: usize) -> Self { /* ... */ }
  ```
  An empty collector that holds at most `limit` bytes.

- ```rust
  pub fn counting_only() -> Self { /* ... */ }
  ```
  A collector for a query without a dead-letter table: only the count
  is of use, and `onBadRecord=dead_letter` is refused.

- ```rust
  pub fn keeps(self: &Self) -> bool { /* ... */ }
  ```
  Whether the query stores the records.

- ```rust
  pub fn charge_to(self: &Self, memory: Box<dyn BadRecordMemory>) { /* ... */ }
  ```
  Charges the records added from now on to `memory`, until they are
  taken. A collector keeps the first account it is given.

- ```rust
  pub fn count(self: &Self, n: u64) { /* ... */ }
  ```
  Counts `n` more records that were left out.

- ```rust
  pub fn take_count(self: &Self) -> u64 { /* ... */ }
  ```
  The records counted since the last call.

- ```rust
  pub fn push(self: &Self, record: BadRecord) -> Result<(), KrishivError> { /* ... */ }
  ```
  Adds `record`.

- ```rust
  pub fn extend(self: &Self, records: impl IntoIterator<Item = BadRecord>) -> Result<(), KrishivError> { /* ... */ }
  ```
  Adds `records`.

- ```rust
  pub fn take(self: &Self) -> Vec<BadRecord> { /* ... */ }
  ```
  The records added since the last call, in the order they came.

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Default**
  - ```rust
    fn default() -> Self { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Read**
- **RefUnwindSafe**
- **Send**
- **Sync**
- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
### Traits

#### Trait `BadRecordMemory`

The memory account of the records a [`BadRecords`] holds, given by
whoever runs the task. Dropping it returns what it still holds.

```rust
pub trait BadRecordMemory: fmt::Debug + Send {
    /* Associated items */
}
```

##### Required Items

###### Required Methods

- `charge`: Charges `bytes` more.
- `release`: Returns everything charged.

### Functions

#### Function `bad_records_table`

**Attributes:**

- `MustUse { reason: None }`

The dead-letter table of `target`: `<target>__bad`.

```rust
pub fn bad_records_table(target: &str) -> String { /* ... */ }
```

#### Function `bad_records_schema`

**Attributes:**

- `MustUse { reason: None }`

The schema of every dead-letter table.

```rust
pub fn bad_records_schema() -> arrow_schema::SchemaRef { /* ... */ }
```

#### Function `bad_records_batch`

`records` as rows of a dead-letter table; `epoch` is `None` in batch.

# Errors
`INTERNAL_ERROR` for an epoch that does not fit a BIGINT.

```rust
pub fn bad_records_batch(records: &[BadRecord], epoch: Option<crate::stream::EpochId>) -> Result<crate::batch::Batch, krishiv_common::error::KrishivError> { /* ... */ }
```

### Constants and Statics

#### Constant `BAD_RECORDS_SUFFIX`

The suffix of the dead-letter table's name.

```rust
pub const BAD_RECORDS_SUFFIX: &str = "__bad";
```

#### Constant `MAX_BAD_RECORD_BYTES`

The most bytes of bad records one [`BadRecords`] holds.

```rust
pub const MAX_BAD_RECORD_BYTES: usize = _;
```

## Module `batch`

The engine's unit of data: an Arrow [`RecordBatch`] plus per-row
[`Weights`].

A [`Batch`] is plain Arrow. There is no selection vector and no parallel
vector-encoding enum: dictionary and run-end encodings are Arrow's own
array types. Filtering copies the selected rows into new arrays
(copy-on-filter); projecting and slicing share buffers.

Weights make a batch a Z-set delta, so one type serves batch, streaming
and incremental view maintenance ([`ChangeBatch`]). A batch query is an
insert-only stream and carries [`Weights::Const`]`(1)`. Operators must
route that case to the same code path as "no weights" (see
[`Batch::is_unweighted`]); the operations here never turn a constant
weight into a column, except [`Batch::concat`] of batches whose constants
differ.

```
fn example() -> Result<(), Box<dyn std::error::Error>> {
    use std::sync::Arc;

    use arrow_array::{BooleanArray, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use krishiv_types::batch::{Batch, Weights};

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let data = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))])?;

    // A batch query's rows: weight 1 each, no weight column.
    let batch = Batch::new(data.clone());
    assert!(batch.is_unweighted());

    // A change stream: insert row 0, retract row 1, insert row 2 twice.
    let change = Batch::with_weights(data, Weights::Column(Int64Array::from(vec![1, -1, 2])))?;
    let kept = change.filter(&BooleanArray::from(vec![false, true, true]))?;
    assert_eq!(kept.num_rows(), 2);
    assert_eq!(kept.weights(), &Weights::Column(Int64Array::from(vec![-1, 2])));
    Ok(())
}
```

```rust
pub mod batch { /* ... */ }
```

### Types

#### Enum `Weights`

The weight (multiplicity) of each row of a [`Batch`].

A positive weight `w` inserts the row `w` times; a negative one retracts
it. A weight of zero is allowed (the row has no effect) and is removed by
consolidation, not by the operations here.

The weight kind is known statically from the source and the plan:
operators never re-detect a constant inside a [`Weights::Column`].

Weights are `i64`. Operations that multiply or sum them (join
multiplicity, consolidation) must use checked arithmetic and raise an
error on overflow; the operations here only copy them.

The enum is exhaustive on purpose: a new encoding must be a compile error
at every operator that matches on it.

`PartialEq` is structural equality of the representation, not Z-set
equality: `Const(1)` over two rows differs from `Column([1, 1])`.

```rust
pub enum Weights {
    Const(i64),
    Column(arrow_array::Int64Array),
}
```

##### Variants

###### `Const`

Every row has this weight. `Const(1)` is the "no weights" fast path
that batch queries and insert-only streams use.

Fields:

| Index | Type | Documentation |
|-------|------|---------------|
| 0 | `i64` |  |

###### `Column`

One weight per row, for mixed-sign change streams. The array has the
batch's row count and no nulls.

Fields:

| Index | Type | Documentation |
|-------|------|---------------|
| 0 | `arrow_array::Int64Array` |  |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> Weights { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &Weights) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `Batch`

A [`RecordBatch`] whose rows carry [`Weights`].

The row count is the [`RecordBatch`]'s, which Arrow keeps even for a batch
with no columns.

Invariants, upheld by every constructor and operation:
- a [`Weights::Column`] has exactly [`Self::num_rows`] values and no nulls.

`PartialEq` is structural equality (same data, schema and weight
representation), not Z-set equality; compare Z-sets after consolidation.

A batch also carries an optional *split*: the index of the scan split
(morsel) its rows were read from. A seeded random function draws from its
split's stream, so a row gets the same value whichever driver runs it
(Spark's partition index). The split is not part of equality and is
dropped by every operation that mixes rows ([`Self::concat`]).

```rust
pub struct Batch {
    // Some fields omitted
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| *private fields* | ... | *Some fields have been omitted* |

##### Implementations

###### Methods

- ```rust
  pub fn new(data: RecordBatch) -> Self { /* ... */ }
  ```
  An unweighted batch: every row has weight 1 ([`Weights::Const`]`(1)`).
  Change streams pass their weights explicitly with [`Self::with_weights`].

- ```rust
  pub fn with_weights(data: RecordBatch, weights: Weights) -> Result<Self> { /* ... */ }
  ```
  A batch with explicit weights.

- ```rust
  pub fn num_rows(self: &Self) -> usize { /* ... */ }
  ```
  The number of rows.

- ```rust
  pub fn schema(self: &Self) -> SchemaRef { /* ... */ }
  ```
  The Arrow schema of the data columns (the weights are not a column).

- ```rust
  pub fn data(self: &Self) -> &RecordBatch { /* ... */ }
  ```
  The data columns.

- ```rust
  pub fn split(self: &Self) -> Option<u32> { /* ... */ }
  ```
  The scan split these rows were read from, if known.

- ```rust
  pub fn with_split(self: Self, split: Option<u32>) -> Self { /* ... */ }
  ```
  This batch tagged as read from scan split `split`.

- ```rust
  pub fn weights(self: &Self) -> &Weights { /* ... */ }
  ```
  The row weights.

- ```rust
  pub fn is_unweighted(self: &Self) -> bool { /* ... */ }
  ```
  Whether every row has weight 1 ([`Weights::Const`]`(1)`).

- ```rust
  pub fn into_parts(self: Self) -> (RecordBatch, Weights) { /* ... */ }
  ```
  Splits the batch into its data and weights.

- ```rust
  pub fn filter(self: &Self, mask: &BooleanArray) -> Result<Self> { /* ... */ }
  ```
  The rows where `mask` is true, with their weights (copy-on-filter).

- ```rust
  pub fn project(self: &Self, indices: &[usize]) -> Result<Self> { /* ... */ }
  ```
  The columns at `indices`, in that order, with the same rows and
  weights. Zero-copy: the result shares the input's buffers. An index
  may repeat; an empty `indices` keeps the row count.

- ```rust
  pub fn slice(self: &Self, offset: usize, len: usize) -> Result<Self> { /* ... */ }
  ```
  `len` rows starting at `offset`, with their weights. Zero-copy: the
  result shares the input's buffers.

- ```rust
  pub fn concat(schema: &SchemaRef, batches: &[Self]) -> Result<Self> { /* ... */ }
  ```
  The rows of `batches`, in order, as one batch with `schema` (copies,
  except that a single batch is returned with shared buffers).

###### Trait Implementations

- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> Batch { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &Self) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Type Alias `ChangeBatch`

The change batch of streaming and incremental view maintenance: the same
type as [`Batch`], so batch, streaming and IVM share one data path.

```rust
pub type ChangeBatch = Batch;
```

## Module `calendar`

Calendar interval columns: the struct carrier of [`crate::arrow::calendar_struct`] (months, days,
microseconds, as Spark's `CalendarInterval`), read through [`Calendars`] and built
with [`calendar_array`], and the conversions to and from Arrow's `Interval(MonthDayNano)`, which only the
session edges use: [`to_month_day_nano`] multiplies the microseconds by 1,000 and reports the first row that
overflows (Spark's `ArrowWriter` overflows there with `Math.multiplyExact`), [`from_month_day_nano`] divides
toward zero (Spark's `ArrowColumnVector` reads `nanoseconds / 1000`).

```rust
pub mod calendar { /* ... */ }
```

### Types

#### Struct `CalendarValue`

One calendar interval value.

```rust
pub struct CalendarValue {
    pub months: i32,
    pub days: i32,
    pub micros: i64,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `months` | `i32` | Months. |
| `days` | `i32` | Days. |
| `micros` | `i64` | Microseconds. |

##### Implementations

###### Methods

- ```rust
  pub const fn new(months: i32, days: i32, micros: i64) -> Self { /* ... */ }
  ```
  `months, days, micros`.

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> CalendarValue { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Default**
  - ```rust
    fn default() -> CalendarValue { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &CalendarValue) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `Calendars`

A read view of a calendar interval column.

```rust
pub struct Calendars<'a> {
    // Some fields omitted
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| *private fields* | ... | *Some fields have been omitted* |

##### Implementations

###### Methods

- ```rust
  pub fn of(a: &'a dyn Array) -> Option<Self> { /* ... */ }
  ```
  The view of `a`, when it is a calendar interval column.

- ```rust
  pub fn len(self: &Self) -> usize { /* ... */ }
  ```
  The number of rows.

- ```rust
  pub fn is_empty(self: &Self) -> bool { /* ... */ }
  ```
  Whether there are no rows.

- ```rust
  pub fn is_null(self: &Self, i: usize) -> bool { /* ... */ }
  ```
  Whether row `i` is NULL.

- ```rust
  pub fn get(self: &Self, i: usize) -> Option<CalendarValue> { /* ... */ }
  ```
  Row `i` (a NULL row is `None`).

- ```rust
  pub fn value(self: &Self, i: usize) -> CalendarValue { /* ... */ }
  ```
  Row `i`'s stored value, NULL or not.

- ```rust
  pub fn iter(self: &Self) -> impl Iterator<Item = Option<CalendarValue>> + '_ { /* ... */ }
  ```
  Every row, in order.

###### Trait Implementations

- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> Calendars<'a> { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Read**
- **RefUnwindSafe**
- **Send**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `CalendarBuilder`

Builds a calendar interval column row by row.

```rust
pub struct CalendarBuilder {
    // Some fields omitted
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| *private fields* | ... | *Some fields have been omitted* |

##### Implementations

###### Methods

- ```rust
  pub fn new() -> Self { /* ... */ }
  ```
  An empty builder.

- ```rust
  pub fn with_capacity(n: usize) -> Self { /* ... */ }
  ```
  A builder with room for `n` rows.

- ```rust
  pub fn append_value(self: &mut Self, v: CalendarValue) { /* ... */ }
  ```
  Adds `v`.

- ```rust
  pub fn append_null(self: &mut Self) { /* ... */ }
  ```
  Adds a NULL.

- ```rust
  pub fn append_option(self: &mut Self, v: Option<CalendarValue>) { /* ... */ }
  ```
  Adds `v`, NULL for `None`.

- ```rust
  pub fn len(self: &Self) -> usize { /* ... */ }
  ```
  The rows added so far.

- ```rust
  pub fn is_empty(self: &Self) -> bool { /* ... */ }
  ```
  Whether no row was added.

- ```rust
  pub fn finish(self: &mut Self) -> ArrayRef { /* ... */ }
  ```
  The column, leaving the builder empty.

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Default**
  - ```rust
    fn default() -> CalendarBuilder { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Read**
- **RefUnwindSafe**
- **Send**
- **Sync**
- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
### Functions

#### Function `calendar_array`

**Attributes:**

- `MustUse { reason: None }`

A calendar interval column of `values`.

```rust
pub fn calendar_array(values: impl IntoIterator<Item = Option<CalendarValue>>) -> arrow_array::ArrayRef { /* ... */ }
```

#### Function `null_calendar_array`

**Attributes:**

- `MustUse { reason: None }`

A calendar interval column of `len` NULLs.

```rust
pub fn null_calendar_array(len: usize) -> arrow_array::ArrayRef { /* ... */ }
```

#### Function `to_month_day_nano`

`a` (a calendar interval column) as Arrow's `Interval(MonthDayNano)`, for the session edges.

# Errors
The first row whose microseconds overflow `i64` nanoseconds.

```rust
pub fn to_month_day_nano(a: &Calendars<'_>) -> Result<arrow_array::IntervalMonthDayNanoArray, usize> { /* ... */ }
```

#### Function `from_month_day_nano`

**Attributes:**

- `MustUse { reason: None }`

An Arrow `Interval(MonthDayNano)` column as a calendar interval column (nanoseconds divided toward zero).

```rust
pub fn from_month_day_nano(a: &arrow_array::IntervalMonthDayNanoArray) -> arrow_array::ArrayRef { /* ... */ }
```

#### Function `calendar_fields`

**Attributes:**

- `MustUse { reason: None }`

The fields of the carrier, for builders that need them.

```rust
pub fn calendar_fields() -> arrow_schema::Fields { /* ... */ }
```

## Module `error`

Error constructors for type parsing and mapping.

Every error is a [`KrishivError`] with Spark 4.2's error class for the
same situation:

| Situation | Error class |
|---|---|
| precision above 38 | `DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION` |
| scale above precision | `_LEGACY_ERROR_TEMP_1228` |
| negative scale (from Arrow) | `NEGATIVE_SCALE_DISALLOWED` |
| malformed type string | `PARSE_SYNTAX_ERROR` |
| empty type string | `PARSE_EMPTY_STATEMENT` |
| unterminated `/*` comment | `UNCLOSED_BRACKETED_COMMENT` |
| non-ASCII unquoted name | `INVALID_IDENTIFIER` |
| unknown type name | `UNSUPPORTED_DATATYPE` |
| time precision above 6 | `UNSUPPORTED_TIME_PRECISION` |
| an SRID Spark does not support | `ST_INVALID_SRID_VALUE` |
| malformed WKB ([`crate::geo`]) | `WKB_PARSE_ERROR` |
| a Spark type Krishiv does not support yet | `KRISHIV_UNSUPPORTED_FEATURE` |
| bare `ARRAY`, `MAP` or `STRUCT` | `INCOMPLETE_TYPE_DEFINITION.*` |
| a type nested deeper than [`crate::DataType::MAX_NESTING_DEPTH`] | `FAILED_TO_PARSE_TOO_COMPLEX` |
| JSON that is not a Spark type | `INVALID_JSON_DATA_TYPE` |
| a [`crate::batch::Batch`] invariant broken by the caller (an engine bug) | `INTERNAL_ERROR` |

```rust
pub mod error { /* ... */ }
```

### Types

#### Type Alias `Result`

Result alias for this crate.

```rust
pub type Result<T, E = krishiv_common::error::KrishivError> = std::result::Result<T, E>;
```

## Module `geo`

Well-known binary (WKB) for `geometry` and `geography` values: the
validation Spark's `ST_GeomFromWKB` / `ST_GeogFromWKB` apply, and the
re-encoding `ST_AsBinary` does.

This is a library only for now: no SQL function calls it yet, so
`ST_GeomFromWKB` and `ST_GeogFromWKB` do not raise `WKB_PARSE_ERROR`
from SQL (the `st-functions` golden statements stay in the `time-geo-types`
known-failure category, until the functions are registered).

The input is ISO WKB: the seven OGC geometry types (point to geometry
collection) in XY, XYZ (type + 1000), XYM (+ 2000) or XYZM (+ 3000),
either byte order, which may change from one nested geometry to the
next. Extended WKB flags (SRID, Z or M bits) are not accepted. The
rules follow Spark 4.2:

- every nested geometry has its collection's dimensions, and the
  elements of a `Multi*` collection have its element type;
- ordinates are never infinite, and NaN only in points (an empty point
  is NaN, NaN);
- a line string has 0 or at least 2 points; a ring at least 4, and its
  last point repeats its first (X and Y);
- a count that is negative, or larger than the bytes left allow, is
  refused before any element is read;
- for a geography, every point has `|x| <= 180` and `|y| <= 90`;
- bytes after the geometry are ignored, and dropped from the output.

Errors are `WKB_PARSE_ERROR` with Spark's message and byte position.
Nesting is walked with an explicit stack, so a deeply nested input
cannot overflow the call stack (Spark fails on such inputs, with no
error class); the output is never larger than the input.

```rust
pub mod geo { /* ... */ }
```

### Types

#### Enum `ByteOrder`

The byte order of encoded WKB.

```rust
pub enum ByteOrder {
    Ndr,
    Xdr,
}
```

##### Variants

###### `Ndr`

Little-endian (`NDR`), the storage form and `ST_AsBinary`'s default.

###### `Xdr`

Big-endian (`XDR`).

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> ByteOrder { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &ByteOrder) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Enum `SpatialKind`

Which spatial type a value belongs to.

```rust
pub enum SpatialKind {
    Geometry,
    Geography,
}
```

##### Variants

###### `Geometry`

`geometry`: Cartesian coordinates, any range.

###### `Geography`

`geography`: longitude and latitude in degrees.

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> SpatialKind { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &SpatialKind) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
### Functions

#### Function `rewrite`

Validates `wkb` as a value of `kind` and re-encodes it in `order`.

```
use krishiv_types::geo::{rewrite, ByteOrder, SpatialKind};

// POINT (1 2), big-endian in, little-endian out.
let xdr = [0, 0, 0, 0, 1, 0x3F, 0xF0, 0, 0, 0, 0, 0, 0, 0x40, 0, 0, 0, 0, 0, 0, 0];
let ndr = rewrite(&xdr, SpatialKind::Geometry, ByteOrder::Ndr).unwrap();
assert_eq!(ndr[..5], [1, 1, 0, 0, 0]);
assert!(rewrite(&[1], SpatialKind::Geometry, ByteOrder::Ndr).is_err());
```

# Errors
`WKB_PARSE_ERROR` with Spark's message and position (see the module
docs for the rules).

```rust
pub fn rewrite(wkb: &[u8], kind: SpatialKind, order: ByteOrder) -> crate::error::Result<Vec<u8>> { /* ... */ }
```

#### Function `check_geographic_srid`

A value of `GEOMETRY(ANY)` or `GEOGRAPHY(ANY)` cast to a geography must carry a geographic
SRID of Spark's registry (`STUtils.geometryToGeography`).

# Errors
`ST_INVALID_SRID_VALUE` for an SRID that is unknown or not geographic.

```rust
pub fn check_geographic_srid(srid: i32) -> crate::error::Result<()> { /* ... */ }
```

#### Function `srid_of_crs`

The SRID of the CRS string of a Parquet `GEOMETRY` / `GEOGRAPHY` column, as Spark's
`ParquetToSparkSchemaConverter` reads it: no CRS is `OGC:CRS84` (4326); otherwise the string
must be a name of Spark's registry exactly (`OGC:CRS84`, `EPSG:4326`, `EPSG:3857`,
`SRID:0`, ...; case-sensitive, so `srid:0` and PROJJSON are refused), and a geography needs a
geographic system.

# Errors
`ST_INVALID_CRS_VALUE` for any other CRS.

```rust
pub fn srid_of_crs(crs: Option<&str>, geography: bool) -> crate::error::Result<i32> { /* ... */ }
```

#### Function `to_ewkt`

The text Spark prints a spatial value as (extended well-known text):
`POINT(1 2)`, with `SRID=<n>;` in front unless the SRID is 0. Every
geometry type prints, with `Z`/`M`/`ZM` ordinates, empty geometries and
nested collections; see the `wkt` module for the rules (from a real Spark 4.2.0 run).

```
use krishiv_types::geo::{rewrite, to_ewkt, ByteOrder, SpatialKind};

let xdr = [0, 0, 0, 0, 1, 0x3F, 0xF0, 0, 0, 0, 0, 0, 0, 0x40, 0, 0, 0, 0, 0, 0, 0];
let ndr = rewrite(&xdr, SpatialKind::Geometry, ByteOrder::Ndr).unwrap();
assert_eq!(to_ewkt(4326, &ndr).unwrap(), "SRID=4326;POINT(1 2)");
assert_eq!(to_ewkt(0, &ndr).unwrap(), "POINT(1 2)");
```

# Errors
`WKB_PARSE_ERROR` for a value that is not well-formed ISO WKB.

```rust
pub fn to_ewkt(srid: i32, wkb: &[u8]) -> crate::error::Result<String> { /* ... */ }
```

#### Function `holds_spatial`

**Attributes:**

- `MustUse { reason: None }`

Whether `t` is, or holds anywhere inside it, a geometry or geography.

```
use krishiv_types::{geo::holds_spatial, DataType, Srid};

assert!(holds_spatial(&DataType::Geometry { srid: Srid::Any }));
assert!(!holds_spatial(&DataType::Binary));
```

```rust
pub fn holds_spatial(t: &crate::DataType) -> bool { /* ... */ }
```

### Re-exports

#### Re-export `BoundingBox`

```rust
pub use bounds::BoundingBox;
```

#### Re-export `Corner`

```rust
pub use bounds::Corner;
```

## Module `interval`

Spark's text forms of interval values (`IntervalUtils.toYearMonthIntervalString`,
`toDayTimeIntervalString` in `ANSI_STYLE`, and `CalendarInterval.toString`).

```rust
pub mod interval { /* ... */ }
```

### Functions

#### Function `year_month_string`

`INTERVAL '-1-2' YEAR TO MONTH`: a year-month value in Spark's ANSI form.

```rust
pub fn year_month_string(months: i32, start: crate::YearMonthField, end: crate::YearMonthField) -> String { /* ... */ }
```

#### Function `write_year_month`

[`year_month_string`], appended to `out`.

```rust
pub fn write_year_month(out: &mut String, months: i32, start: crate::YearMonthField, end: crate::YearMonthField) { /* ... */ }
```

#### Function `day_time_string`

`INTERVAL '-1 02:03:04.5' DAY TO SECOND`: a day-time value in Spark's ANSI
form. The leading field is unbounded and, unless it is DAY, at least two
digits; the others stay in their range.

```rust
pub fn day_time_string(micros: i64, start: crate::DayTimeField, end: crate::DayTimeField) -> String { /* ... */ }
```

#### Function `write_day_time`

[`day_time_string`], appended to `out`.

```rust
pub fn write_day_time(out: &mut String, micros: i64, start: crate::DayTimeField, end: crate::DayTimeField) { /* ... */ }
```

#### Function `calendar_string`

`CalendarInterval.toString`: the non-zero units, `0 seconds` for none,
e.g. `1 years 2 months 3 days 4.5 seconds`.

```rust
pub fn calendar_string(months: i32, days: i32, micros: i64) -> String { /* ... */ }
```

## Module `interval_parse`

Spark's `IntervalUtils` string parsers that run at both plan and run time:
`stringToInterval` ([`parse_string`], a calendar interval, also the
`INTERVAL 'text'` literal) and the strings a cast reads as an ANSI interval
([`cast_to_year_month`], [`cast_to_day_time`]), which are not the literal
grammar.

```rust
pub mod interval_parse { /* ... */ }
```

### Types

#### Struct `Calendar`

Spark's `CalendarInterval`.

```rust
pub struct Calendar {
    pub months: i32,
    pub days: i32,
    pub micros: i64,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `months` | `i32` | Months. |
| `days` | `i32` | Days. |
| `micros` | `i64` | Microseconds. |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> Calendar { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Default**
  - ```rust
    fn default() -> Calendar { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &Calendar) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `Named`

The fields an interval literal names; Spark types the literal by them,
whatever its values (`INTERVAL 0 MONTH 1 DAY` mixes fields).

```rust
pub struct Named {
    pub year_month: Option<(crate::YearMonthField, crate::YearMonthField)>,
    pub day_time: Option<(crate::DayTimeField, crate::DayTimeField)>,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `year_month` | `Option<(crate::YearMonthField, crate::YearMonthField)>` | The lowest and the highest year-month field. |
| `day_time` | `Option<(crate::DayTimeField, crate::DayTimeField)>` | The lowest and the highest day-time field. |

##### Implementations

###### Methods

- ```rust
  pub fn of_range(from: &str, to: &str) -> Self { /* ... */ }
  ```
  The fields of the range `from TO to`, in Spark's unit names.

- ```rust
  pub const fn mixed(self: Self) -> bool { /* ... */ }
  ```
  Whether it names fields of both families.

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> Named { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Default**
  - ```rust
    fn default() -> Named { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &Named) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
### Functions

#### Function `cast_to_year_month`

`CAST(string AS <year-month type>)`, in months.

# Errors
`INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING` for another form, and
`.INTERVAL_PARSING` for a field out of range or a value past the `int` range.

```rust
pub fn cast_to_year_month(input: &str, start: crate::YearMonthField, end: crate::YearMonthField) -> Result<i32, krishiv_common::error::KrishivError> { /* ... */ }
```

#### Function `cast_to_day_time`

`CAST(string AS <day-time type>)`, in microseconds. The first field takes
at most 9 digits for a day, 10 for an hour, 12 for a minute and 13 for a
second, leading zeros included, and the others stay in their range. One
field other than seconds wraps, as Spark's `Long` arithmetic does
(`CAST('106751992' AS INTERVAL DAY)` is negative); seconds and a range of
fields fail past the `long` range instead.

# Errors
`INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING_WITH_NOTICE` for another
form, and `.INTERVAL_PARSING` for a field or a sum out of range. For most of
those Spark raises a bare `IllegalArgumentException` or `ArithmeticException`;
the class is Krishiv's.

```rust
pub fn cast_to_day_time(input: &str, start: crate::DayTimeField, end: crate::DayTimeField) -> Result<i64, krishiv_common::error::KrishivError> { /* ... */ }
```

#### Function `trim_all`

Spark's `UTF8String.trimAll`: whitespace and control characters.

```rust
pub fn trim_all(s: &str) -> &str { /* ... */ }
```

#### Function `parse_string`

Spark's `IntervalUtils.stringToInterval`, with the units the string names:
`[interval] [+|-]value unit ...`, units `year`, `month`, `week`, `day`,
`hour`, `minute`, `second`, `millisecond`, `microsecond` (each optionally
plural); only seconds take a fraction (up to nanoseconds).

# Errors
Spark's `INVALID_INTERVAL_FORMAT.*`.

```rust
pub fn parse_string(input: &str) -> Result<(Calendar, Named), krishiv_common::error::KrishivError> { /* ... */ }
```

## Module `stream`

Identifiers and plain data types shared by the streaming runtime (0.4 S0 §1, §2).

They live here (L1) so that krishiv-exec (exchange frames), krishiv-stream (epochs, sources, sinks)
and krishiv-state (state backends) share them without depending on each other: the `EpochStart`
exchange frame carries an [`EpochContext`], and krishiv-stream depends on krishiv-exec.

These types are internal to the engine: no stability promise. File formats that
hold them (epoch records, manifests) are defined and versioned by krishiv-stream.

```rust
pub mod stream { /* ... */ }
```

### Types

#### Struct `EpochId`

An epoch of a streaming query. Starts at 0, increases by one per epoch and never resets on
restart. Spark-facing surfaces use it as the batchId (`foreachBatch`, progress, Delta `txnVersion`).

```rust
pub struct EpochId(pub u64);
```

##### Fields

| Index | Type | Documentation |
|-------|------|---------------|
| 0 | `u64` |  |

##### Implementations

###### Methods

- ```rust
  pub const fn next(self: Self) -> Option<Self> { /* ... */ }
  ```
  The epoch after this one, or `None` at `u64::MAX`.

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> EpochId { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Default**
  - ```rust
    fn default() -> EpochId { /* ... */ }
    ```

- **Display**
  - ```rust
    fn fmt(self: &Self, f: &mut fmt::Formatter<'_>) -> fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &EpochId) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &EpochId) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &EpochId) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **ToString**
  - ```rust
    fn to_string(self: &Self) -> String { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `SourceId`

A source of a streaming query. The checkpoint gives each source its id once and never again to
another one; the ids of a new query are its sources' positions in the plan. The source's log is
`sources/<id>`, as in Spark's checkpoint.

```rust
pub struct SourceId(pub u32);
```

##### Fields

| Index | Type | Documentation |
|-------|------|---------------|
| 0 | `u32` |  |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> SourceId { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Display**
  - ```rust
    fn fmt(self: &Self, f: &mut fmt::Formatter<'_>) -> fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &SourceId) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &SourceId) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &SourceId) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **ToString**
  - ```rust
    fn to_string(self: &Self) -> String { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `SplitId`

A split of one source, as the source names it (a Kafka `topic-partition`, a lake table's single
logical split, ...). Ordered so offset maps are deterministic.

```rust
pub struct SplitId(pub std::sync::Arc<str>);
```

##### Fields

| Index | Type | Documentation |
|-------|------|---------------|
| 0 | `std::sync::Arc<str>` |  |

##### Implementations

###### Methods

- ```rust
  pub fn new(name: &str) -> Self { /* ... */ }
  ```
  A split id from its name.

- ```rust
  pub fn as_str(self: &Self) -> &str { /* ... */ }
  ```
  The split's name.

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> SplitId { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Display**
  - ```rust
    fn fmt(self: &Self, f: &mut fmt::Formatter<'_>) -> fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &SplitId) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &SplitId) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &SplitId) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **ToString**
  - ```rust
    fn to_string(self: &Self) -> String { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `SourceSplit`

A split of a given source: offsets in epoch records and manifests are keyed by it, so the
splits of two sources of one query never collide.

```rust
pub struct SourceSplit {
    pub source: SourceId,
    pub split: SplitId,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `source` | `SourceId` | The source. |
| `split` | `SplitId` | The split within that source. |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> SourceSplit { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &SourceSplit) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &SourceSplit) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &SourceSplit) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `QueryId`

A streaming query's id: a UUID, stable across restarts of the same checkpoint (Spark's `id`).

```rust
pub struct QueryId(pub u128);
```

##### Fields

| Index | Type | Documentation |
|-------|------|---------------|
| 0 | `u128` |  |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> QueryId { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Display**
  - ```rust
    fn fmt(self: &Self, f: &mut fmt::Formatter<'_>) -> fmt::Result { /* ... */ }
    ```
    The hyphenated lower-case UUID form, as Spark prints a query id.

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &QueryId) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &QueryId) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &QueryId) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **ToString**
  - ```rust
    fn to_string(self: &Self) -> String { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `RecordId`

The random 128-bit id of one epoch record. A transactional sink's progress mark names it, so a
restart can tell its own epoch `e` from another run's epoch `e` over the same checkpoint
(`P4-kafka-transactions` §3).

```rust
pub struct RecordId(pub u128);
```

##### Fields

| Index | Type | Documentation |
|-------|------|---------------|
| 0 | `u128` |  |

##### Implementations

###### Methods

- ```rust
  pub fn parse(s: &str) -> Option<Self> { /* ... */ }
  ```
  An id from its text form: exactly 32 lower-case hex digits.

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> RecordId { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Display**
  - ```rust
    fn fmt(self: &Self, f: &mut fmt::Formatter<'_>) -> fmt::Result { /* ... */ }
    ```
    32 lower-case hex digits.

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &RecordId) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &RecordId) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &RecordId) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **ToString**
  - ```rust
    fn to_string(self: &Self) -> String { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `SinkId`

A sink of a streaming query. Part of a Delta appId and of table paths, so it is stable across
restarts and plan edits and holds only `[A-Za-z0-9_-]`, 1 to 64 characters (S0 §1.1).

```rust
pub struct SinkId(/* private field */);
```

##### Fields

| Index | Type | Documentation |
|-------|------|---------------|
| 0 | `private` | *Private field* |

##### Implementations

###### Methods

- ```rust
  pub fn default_single() -> Self { /* ... */ }
  ```
  The id of a query's only sink when the `sinkId` write option is not set.

- ```rust
  pub fn parse(s: &str) -> Option<Self> { /* ... */ }
  ```
  A sink id from the `sinkId` write option; `None` when it is empty, longer than
  [`Self::MAX_LEN`] or holds a character outside `[A-Za-z0-9_-]` (the caller fails the start).

- ```rust
  pub fn as_str(self: &Self) -> &str { /* ... */ }
  ```
  The sink id's text.

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> SinkId { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Display**
  - ```rust
    fn fmt(self: &Self, f: &mut fmt::Formatter<'_>) -> fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &SinkId) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &SinkId) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &SinkId) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **ToString**
  - ```rust
    fn to_string(self: &Self) -> String { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `EdgeId`

An exchange edge of a streaming plan (one producer stage to one consumer stage).

```rust
pub struct EdgeId(pub u32);
```

##### Fields

| Index | Type | Documentation |
|-------|------|---------------|
| 0 | `u32` |  |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> EdgeId { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &EdgeId) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &EdgeId) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &EdgeId) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `TaskId`

A task of a streaming query: one partition of one plan fragment.

```rust
pub struct TaskId {
    pub fragment: u32,
    pub partition: u32,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `fragment` | `u32` | The plan fragment (stage). |
| `partition` | `u32` | The partition within the fragment. |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> TaskId { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &TaskId) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &TaskId) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &TaskId) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `WatermarkId`

A watermark of a streaming query: one per `withWatermark` (event-time column) in the plan.

```rust
pub struct WatermarkId(pub u32);
```

##### Fields

| Index | Type | Documentation |
|-------|------|---------------|
| 0 | `u32` |  |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> WatermarkId { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &WatermarkId) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &WatermarkId) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &WatermarkId) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `WatermarkView`

The two watermark values a stateful operator uses in an epoch (S0 §2.6), in microseconds since
the epoch: late rows are filtered with the previous epoch's value, eviction and emission use the
current one (Spark's `eventTimeWatermarkForLateEvents` / `ForEviction`).

```rust
pub struct WatermarkView {
    pub for_late_events_us: i64,
    pub for_eviction_us: i64,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `for_late_events_us` | `i64` | Rows with an event time at or below this value are late. |
| `for_eviction_us` | `i64` | State with an event time at or below this value is evicted and emitted. |

##### Implementations

###### Methods

- ```rust
  pub const fn both(us: i64) -> Self { /* ... */ }
  ```
  Both values equal (the continuous profile's global min, S0 §1.1).

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> WatermarkView { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Default**
  - ```rust
    fn default() -> WatermarkView { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &WatermarkView) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `SourceOffset`

A position in one source split: opaque bytes the source wrote, with the source's format version
(S0 §6.1). The JSON rendering for `StreamingQueryProgress` belongs to the source.

```rust
pub struct SourceOffset {
    pub version: u16,
    pub bytes: std::sync::Arc<[u8]>,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `version` | `u16` | The source's offset format version. |
| `bytes` | `std::sync::Arc<[u8]>` | The encoded offset. |

##### Implementations

###### Methods

- ```rust
  pub fn new(version: u16, bytes: &[u8]) -> Self { /* ... */ }
  ```
  An offset from its version and bytes.

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> SourceOffset { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &SourceOffset) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `SourceIdentity`

Which object a source reads, apart from its name: opaque bytes the source wrote, with the
source's format version (Kafka: the id of each topic). A topic deleted and created again under
its name has another identity.

```rust
pub struct SourceIdentity {
    pub version: u16,
    pub bytes: std::sync::Arc<[u8]>,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `version` | `u16` | The source's identity format version. |
| `bytes` | `std::sync::Arc<[u8]>` | The encoded identity. |

##### Implementations

###### Methods

- ```rust
  pub fn new(version: u16, bytes: &[u8]) -> Self { /* ... */ }
  ```
  An identity from its version and bytes.

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> SourceIdentity { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &SourceIdentity) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `EpochContext`

What the tasks need per epoch, sent in band by the `EpochStart` frame; offsets, flags and confs
stay off the data path (S0 §2.1).

```rust
pub struct EpochContext {
    pub epoch: EpochId,
    pub batch_timestamp_us: i64,
    pub watermark: WatermarkView,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `epoch` | `EpochId` | The epoch. |
| `batch_timestamp_us` | `i64` | `current_timestamp()` / `now()` for every row of the epoch, in microseconds. |
| `watermark` | `WatermarkView` | Epoch-batched / triggered: the epoch's two values (S0 §2.6); continuous: the global min known<br>when the record was written, in both fields. |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> EpochContext { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &EpochContext) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Enum `ProfileKind`

Which profile created an epoch's record (S4 §1): informational for replay and `system.*`,
never used to decide a cut (a record is replayed as recorded whatever the run's profile, S4 §5).

```rust
pub enum ProfileKind {
    Continuous,
    EpochBatched,
    Triggered,
}
```

##### Variants

###### `Continuous`

Records flow at once; the record holds no cut (S0 §2.5).

###### `EpochBatched`

A processing-time trigger: epochs cut on a wall-clock grid.

###### `Triggered`

`Once` or `AvailableNow`: epochs up to a target, then the query ends.

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> ProfileKind { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &ProfileKind) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &ProfileKind) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &ProfileKind) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `SourceEntry`

A source of a query as its checkpoint lists it: in plan order, all of them named or none.

```rust
pub struct SourceEntry {
    pub id: SourceId,
    pub name: Option<String>,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `id` | `SourceId` | The id the source got when the checkpoint first saw it. |
| `name` | `Option<String>` | The source's name; `None` when the query runs without source names. |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> SourceEntry { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &SourceEntry) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `EpochRecord`

The record of one epoch, written before the epoch runs (the analogue of Spark's offset log
entry, S0 §2.1). Its `context` reaches the tasks in the `EpochStart` frame.

```rust
pub struct EpochRecord {
    pub context: EpochContext,
    pub sources: Vec<SourceEntry>,
    pub end_offsets: Option<std::collections::BTreeMap<SourceSplit, SourceOffset>>,
    pub start_offsets: std::collections::BTreeMap<SourceSplit, SourceOffset>,
    pub static_versions: std::collections::BTreeMap<SourceId, StaticVersion>,
    pub checkpoint: bool,
    pub conf: std::collections::BTreeMap<String, String>,
    pub profile: ProfileKind,
    pub replay: Option<RecordReplay>,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `context` | `EpochContext` | The per-epoch context the tasks see. |
| `sources` | `Vec<SourceEntry>` | The run's sources in plan order, the same in every record of a run: the next start matches<br>its plan's sources with the newest record's. |
| `end_offsets` | `Option<std::collections::BTreeMap<SourceSplit, SourceOffset>>` | Epoch-batched / triggered: the cut; continuous: `None` (the cut file is written at `Injected`). |
| `start_offsets` | `std::collections::BTreeMap<SourceSplit, SourceOffset>` | Every split first assigned in this epoch, with its start from the source's<br>`initial_offset`, asked once: replay, retry and restart read it here, never the source (S2 R2). |
| `static_versions` | `std::collections::BTreeMap<SourceId, StaticVersion>` | Optional per static source (S13 part B): the version a stream-static join reads in this epoch. |
| `checkpoint` | `bool` | Whether the epoch is checkpointed; every generation obeys it. Always true in<br>epoch-batched / triggered. |
| `conf` | `std::collections::BTreeMap<String, String>` | The confs that must not change on replay; fixed for a run. |
| `profile` | `ProfileKind` | The profile of the run that created the record (S4 §1). |
| `replay` | `Option<RecordReplay>` | The record's identity and what its replay depends on; `None` in a record written before<br>format version 2. |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> EpochRecord { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &EpochRecord) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `RecordReplay`

An epoch record's own id, and the facts of the run that created it.

```rust
pub struct RecordReplay {
    pub id: RecordId,
    pub facts: ReplayFacts,
    pub owners: std::collections::BTreeMap<SourceSplit, TaskId>,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `id` | `RecordId` | The record's id, new for every record created. |
| `facts` | `ReplayFacts` | What a replay of the record depends on. |
| `owners` | `std::collections::BTreeMap<SourceSplit, TaskId>` | The source task that reads each split of the epoch. A replay gives every split to the same<br>task: which task a split goes to also depends on when it was found, and a sink task that<br>committed the epoch skips its rows. |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> RecordReplay { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &RecordReplay) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `ReplayFacts`

What the replay of an epoch depends on beside its offsets: a restart that cannot rebuild it
writes other rows, or the same rows from other tasks (`P4-kafka-transactions` §3).

```rust
pub struct ReplayFacts {
    pub fingerprint: std::sync::Arc<str>,
    pub stages: Vec<u32>,
    pub sinks: std::collections::BTreeMap<SinkId, SinkFacts>,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `fingerprint` | `std::sync::Arc<str>` | The hash of everything in the plan that decides which rows a task writes, and in which order. |
| `stages` | `Vec<u32>` | The number of tasks of each stage, in stage order; the sinks' stage is the last. |
| `sinks` | `std::collections::BTreeMap<SinkId, SinkFacts>` | Every sink of the plan that created the record. |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> ReplayFacts { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &ReplayFacts) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `SinkFacts`

How a run wrote one sink.

```rust
pub struct SinkFacts {
    pub parallelism: u32,
    pub marks: Option<MarkTarget>,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `parallelism` | `u32` | The sink's tasks. |
| `marks` | `Option<MarkTarget>` | Where the sink keeps its marks when it writes exactly once by committing in the task;<br>`None` for every other sink and delivery. |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> SinkFacts { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &SinkFacts) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `MarkTarget`

Where a transactional sink keeps its progress marks.

```rust
pub struct MarkTarget {
    pub cluster: std::sync::Arc<str>,
    pub topic: std::sync::Arc<str>,
}
```

##### Fields

| Name | Type | Documentation |
|------|------|---------------|
| `cluster` | `std::sync::Arc<str>` | The cluster's own id, never its address. |
| `topic` | `std::sync::Arc<str>` | The progress topic. |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> MarkTarget { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &MarkTarget) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &MarkTarget) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &MarkTarget) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Enum `StaticVersion`

The version of a static (batch) source an epoch reads (S0 §2.1, S2 §5).

```rust
pub enum StaticVersion {
    TableVersion(i64),
    Files(DurableRef),
}
```

##### Variants

###### `TableVersion`

A table format's version (Delta version, Iceberg snapshot id).

Fields:

| Index | Type | Documentation |
|-------|------|---------------|
| 0 | `i64` |  |

###### `Files`

A durable reference to the file list the epoch reads.

Fields:

| Index | Type | Documentation |
|-------|------|---------------|
| 0 | `DurableRef` |  |

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> StaticVersion { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &StaticVersion) -> bool { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Struct `DurableRef`

A durable reference to a checkpoint file, relative to the checkpoint's root.

```rust
pub struct DurableRef(pub std::sync::Arc<str>);
```

##### Fields

| Index | Type | Documentation |
|-------|------|---------------|
| 0 | `std::sync::Arc<str>` |  |

##### Implementations

###### Methods

- ```rust
  pub fn new(path: &str) -> Self { /* ... */ }
  ```
  A reference from its path under the checkpoint root.

- ```rust
  pub fn as_str(self: &Self) -> &str { /* ... */ }
  ```
  The path under the checkpoint root.

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> DurableRef { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &DurableRef) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &DurableRef) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &DurableRef) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
#### Enum `NoDataEpoch`

When a stateful operator asks for an epoch with no new data (S2 R8; Spark's
`shouldRunAnotherBatch`).

```rust
pub enum NoDataEpoch {
    Never,
    OnWatermarkAdvance,
    Always,
}
```

##### Variants

###### `Never`

Never (stateless operators, a stream-stream join without a state-cleanup predicate).

###### `OnWatermarkAdvance`

When its input watermark of the new record exceeds the eviction value of the last one
(append/update aggregates, dedup, a join with a state-cleanup predicate, an event-time timeout).

###### `Always`

After every epoch with no new data (a processing-time timeout).

##### Implementations

###### Trait Implementations

- **Allocation**
- **Any**
  - ```rust
    fn type_id(self: &Self) -> TypeId { /* ... */ }
    ```

- **Borrow**
  - ```rust
    fn borrow(self: &Self) -> &T { /* ... */ }
    ```

- **BorrowMut**
  - ```rust
    fn borrow_mut(self: &mut Self) -> &mut T { /* ... */ }
    ```

- **CastableFrom**
- **Clone**
  - ```rust
    fn clone(self: &Self) -> NoDataEpoch { /* ... */ }
    ```

- **CloneToUninit**
  - ```rust
    unsafe fn clone_to_uninit(self: &Self, dest: *mut u8) { /* ... */ }
    ```

- **Copy**
- **Debug**
  - ```rust
    fn fmt(self: &Self, f: &mut $crate::fmt::Formatter<'_>) -> $crate::fmt::Result { /* ... */ }
    ```

- **Default**
  - ```rust
    fn default() -> NoDataEpoch { /* ... */ }
    ```

- **Eq**
- **Equivalent**
  - ```rust
    fn equivalent(self: &Self, key: &K) -> bool { /* ... */ }
    ```

- **Freeze**
- **From**
  - ```rust
    fn from(t: T) -> T { /* ... */ }
    ```
    Returns the argument unchanged.

- **Hash**
  - ```rust
    fn hash<__H: $crate::hash::Hasher>(self: &Self, state: &mut __H) { /* ... */ }
    ```

- **Instrument**
- **Into**
  - ```rust
    fn into(self: Self) -> U { /* ... */ }
    ```
    Calls `U::from(self)`.

- **Ord**
  - ```rust
    fn cmp(self: &Self, other: &NoDataEpoch) -> $crate::cmp::Ordering { /* ... */ }
    ```

- **PartialEq**
  - ```rust
    fn eq(self: &Self, other: &NoDataEpoch) -> bool { /* ... */ }
    ```

- **PartialOrd**
  - ```rust
    fn partial_cmp(self: &Self, other: &NoDataEpoch) -> $crate::option::Option<$crate::cmp::Ordering> { /* ... */ }
    ```

- **Read**
- **RefUnwindSafe**
- **Send**
- **StructuralPartialEq**
- **Sync**
- **ToOwned**
  - ```rust
    fn to_owned(self: &Self) -> T { /* ... */ }
    ```

  - ```rust
    fn clone_into(self: &Self, target: &mut T) { /* ... */ }
    ```

- **TryFrom**
  - ```rust
    fn try_from(value: U) -> Result<T, <T as TryFrom<U>>::Error> { /* ... */ }
    ```

- **TryInto**
  - ```rust
    fn try_into(self: Self) -> Result<U, <U as TryFrom<T>>::Error> { /* ... */ }
    ```

- **Unpin**
- **UnsafeUnpin**
- **UnwindSafe**
- **WithSubscriber**
## Module `variant`

Parquet Variant binary codec, version 1 (Parquet `VariantEncoding.md`).

[`VariantRef`] is a validated borrow over a `(metadata, value)` pair:
construction checks every reachable header, count, id and offset, and
each child access re-validates its own bounds, so malformed bytes surface
as `MALFORMED_VARIANT` instead of panicking. [`VariantBuilder`] turns a
JSON document into exactly the bytes Spark 4.2.0's `parse_json` produces
(same dictionary order, widths, number rules and error classes).

[`VariantWriter`] builds values from typed parts (casts to `VARIANT`,
`variant_get` re-encoding) with Spark's `VariantBuilder` byte choices.
`DataType::Variant` stores these bytes; the kernels print and cast them.

# Verified behaviour (live Spark 4.2.0 probes, 2026)

* Metadata header `0x01 | (sorted_strings << 4) | ((offset_width - 1) << 6)`
  (bit 5 reserved); object headers carry
  the offset width, field-id width and `is_large` bit; arrays likewise
  without field ids. Sorted-flagged dictionaries hold strictly increasing
  keys.
* Object field ids are ordered by key (Java `String` order) with values in input order;
  offsets are per-field starts plus the total, and are *not* monotonic.
* Integers prefer the smallest int8/16/32/64 that fits; larger integers
  become decimals (scale 0) up to 38 digits, then doubles.
* Fractions become decimals when `precision <= 38` and `scale <= 38`
  (width by `max(precision, scale)`), doubles otherwise; any exponent
  means double, with overflow to infinity.
* The value buffer is capped at [`VARIANT_SIZE_LIMIT`] bytes with
  `VARIANT_SIZE_LIMIT` (size limit rendered as `128.0 MiB`).
* Deliberate divergences from Spark are documented on the items involved:
  the reader rejects trailing bytes and out-of-range ids that Spark's lax
  validator accepts; the builder shares Spark's 1000-level nesting cap;
  non-ASCII literal terminators approximate Java's
  identifier rule (ASCII, `$` included, is exact).

# Unverified

Primitive ids 17-19 (time, nanosecond timestamps) follow the encoding
text; Spark 4.2.0 reserves them and never emits them, so they are covered
only by hand-built byte strings here.

```rust
pub mod variant { /* ... */ }
```

### Functions

#### Function `key_order`

**Attributes:**

- `MustUse { reason: None }`

Java's `String.compareTo` of two UTF-8 keys: UTF-16 code-unit order, the
order Spark sorts object fields in and searches them by. It differs from
byte order only between supplementary characters and `U+E000..=U+FFFF`;
keys that are not UTF-8 compare by bytes.

```rust
pub fn key_order(a: &[u8], b: &[u8]) -> core::cmp::Ordering { /* ... */ }
```

### Constants and Statics

#### Constant `VARIANT_SIZE_LIMIT`

Maximum Variant value-buffer size in bytes (128 MiB).

Verified against Spark 4.2.0's `VariantUtil.SIZE_LIMIT`; exceeding it in
[`VariantBuilder::from_json`] raises `VARIANT_SIZE_LIMIT`.

```rust
pub const VARIANT_SIZE_LIMIT: usize = 134_217_728;
```

### Re-exports

#### Re-export `VariantBuilder`

```rust
pub use builder::VariantBuilder;
```

#### Re-export `VariantKind`

```rust
pub use reader::VariantKind;
```

#### Re-export `VariantRef`

```rust
pub use reader::VariantRef;
```

#### Re-export `FieldEntry`

```rust
pub use writer::FieldEntry;
```

#### Re-export `VariantWriter`

```rust
pub use writer::VariantWriter;
```

#### Re-export `digits`

```rust
pub use writer::digits;
```

#### Re-export `strip_trailing_zeros`

```rust
pub use writer::strip_trailing_zeros;
```

## Re-exports

### Re-export `CatalogEntry`

```rust
pub use collation::CatalogEntry;
```

### Re-export `Collation`

```rust
pub use collation::Collation;
```

### Re-export `CollationFamily`

```rust
pub use collation::CollationFamily;
```

### Re-export `DataType`

```rust
pub use data_type::DataType;
```

### Re-export `DayTimeField`

```rust
pub use data_type::DayTimeField;
```

### Re-export `DecimalStorage`

```rust
pub use data_type::DecimalStorage;
```

### Re-export `DecimalType`

```rust
pub use data_type::DecimalType;
```

### Re-export `Srid`

```rust
pub use data_type::Srid;
```

### Re-export `TypeGrammar`

```rust
pub use data_type::TypeGrammar;
```

### Re-export `YearMonthField`

```rust
pub use data_type::YearMonthField;
```

### Re-export `parse_data_type`

```rust
pub use ddl::parse_data_type;
```

### Re-export `parse_data_type_in`

```rust
pub use ddl::parse_data_type_in;
```

### Re-export `parse_data_type_with`

```rust
pub use ddl::parse_data_type_with;
```

### Re-export `parse_metadata`

```rust
pub use json::parse_metadata;
```

### Re-export `NAME_FOLD_VERSION`

```rust
pub use name_fold::NAME_FOLD_VERSION;
```

### Re-export `fold_name`

```rust
pub use name_fold::fold_name;
```

### Re-export `ArrayType`

```rust
pub use nested::ArrayType;
```

### Re-export `MapType`

```rust
pub use nested::MapType;
```

### Re-export `Metadata`

```rust
pub use nested::Metadata;
```

### Re-export `StructField`

```rust
pub use nested::StructField;
```

### Re-export `StructType`

```rust
pub use nested::StructType;
```

### Re-export `UdtType`

```rust
pub use nested::UdtType;
```

### Re-export `equals_ignore_case`

```rust
pub use nested::equals_ignore_case;
```
