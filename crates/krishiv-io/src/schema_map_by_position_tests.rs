// SPDX-License-Identifier: Apache-2.0
//! Reading a file whose columns have no names by position.

use super::*;
use arrow_array::Int32Array;

/// The values of the table's columns `a` and `b` (NULL: `None`) read from one row of a file whose
/// k-th column holds `k`, marked as nameless.
fn read(file: &[&str], project: &[&str]) -> Result<Vec<Option<i32>>> {
    let ints = |names: &[&str]| -> Vec<Field> {
        let int = |n: &&str| Field::new(*n, DataType::Int32, true);
        names.iter().map(int).collect()
    };
    let table = Arc::new(Schema::new(ints(&["a", "b"])));
    let mut req = ScanRequest::new(table, project.iter().map(|n| ColumnPath::new(*n)).collect());
    req.mapping = FieldMapping::ByName {
        case_sensitive: false,
    };
    let marked = Schema::new(ints(file)).with_metadata(std::collections::HashMap::from([(
        BY_POSITION_KEY.to_owned(),
        "true".to_owned(),
    )]));
    let mapper = SchemaMapper::new(&req, Arc::new(marked), "memory://x/f")?;
    let wanted = mapper.file_output_schema();
    let column = |f: &Arc<Field>| -> ArrayRef {
        let k = file.iter().position(|n| n == f.name()).unwrap();
        Arc::new(Int32Array::from(vec![i32::try_from(k).unwrap()]))
    };
    let columns = wanted.fields().iter().map(column).collect();
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(1));
    let batch = RecordBatch::try_new_with_options(Arc::clone(wanted), columns, &options)
        .map_err(arrow_internal)?;
    let out = mapper.map_batch(&batch)?;
    let value = |c: &ArrayRef| c.as_primitive::<Int32Type>().iter().next().unwrap();
    Ok(out.columns().iter().map(value).collect())
}

#[test]
fn a_nameless_file_is_read_by_position() {
    let two = ["_col0", "_col1"];
    assert_eq!(read(&two, &["a", "b"]).unwrap(), [Some(0), Some(1)]);
    // The position is the one in the table, not in the projection.
    assert_eq!(read(&two, &["b"]).unwrap(), [Some(1)]);
    assert_eq!(read(&["_col0"], &["a", "b"]).unwrap(), [Some(0), None]);
}

/// Spark 4.2.0 `OrcUtils.requestedColumnIds` asserts the same.
#[test]
fn a_nameless_file_wider_than_the_table_fails() {
    let e = read(&["_col0", "_col1", "_col2"], &["a"]).unwrap_err();
    assert!(e.to_string().contains("FAILED_READ_FILE"), "{e}");
}
