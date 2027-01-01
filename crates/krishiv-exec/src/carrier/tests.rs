// SPDX-License-Identifier: Apache-2.0
//! Tests of conversion between Arrow carriers.

use std::sync::Arc;

use arrow_array::builder::{Int32Builder, LargeListBuilder, ListBuilder};
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, Decimal32Array, Decimal64Array, Decimal128Array,
    Decimal256Array, FixedSizeListArray, LargeBinaryArray, LargeListArray, LargeStringArray,
    NullArray, StringArray, StringViewArray, StructArray,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer, i256};
use arrow_schema::{DataType, Field, Fields};

use super::recarried_array;

/// Each array converts to each other's type, whole and sliced.
fn each_pair(arrays: &[ArrayRef]) {
    for from in arrays {
        for to in arrays {
            let out = recarried_array(from, to.data_type()).unwrap();
            assert_eq!(&out, to, "{} to {}", from.data_type(), to.data_type());
            let out = recarried_array(&from.slice(1, 2), to.data_type()).unwrap();
            assert_eq!(&out, &to.slice(1, 2), "sliced {}", from.data_type());
        }
    }
}

/// A value longer than a view's inline 12 bytes, a null and an empty one.
const TEXT: [Option<&str>; 4] = [
    Some("a"),
    None,
    Some("a string past twelve bytes"),
    Some(""),
];

#[test]
fn strings_and_binaries_move_between_their_carriers() {
    each_pair(&[
        Arc::new(StringArray::from(TEXT.to_vec())),
        Arc::new(LargeStringArray::from(TEXT.to_vec())),
        Arc::new(StringViewArray::from(TEXT.to_vec())),
    ]);
    let bytes: Vec<Option<&[u8]>> = TEXT.iter().map(|v| v.map(str::as_bytes)).collect();
    each_pair(&[
        Arc::new(BinaryArray::from(bytes.clone())),
        Arc::new(LargeBinaryArray::from(bytes.clone())),
        Arc::new(BinaryViewArray::from(bytes)),
    ]);
}

#[test]
fn decimals_move_between_every_width() {
    let small = [Some(1_i32), None, Some(-999_999_999), Some(0)];
    let narrow = Decimal32Array::from(small.to_vec());
    let medium = Decimal64Array::from(small.map(|v| v.map(i64::from)).to_vec());
    let wide = Decimal128Array::from(small.map(|v| v.map(i128::from)).to_vec());
    let widest = Decimal256Array::from(
        small
            .map(|v| v.map(|v| i256::from_i128(i128::from(v))))
            .to_vec(),
    );
    each_pair(&[
        Arc::new(narrow.with_precision_and_scale(9, 2).unwrap()),
        Arc::new(medium.with_precision_and_scale(9, 2).unwrap()),
        Arc::new(wide.with_precision_and_scale(9, 2).unwrap()),
        Arc::new(widest.with_precision_and_scale(9, 2).unwrap()),
    ]);
}

#[test]
fn a_decimal_that_does_not_fit_is_an_error() {
    let value = i128::from(i64::MAX) + 1;
    let from: ArrayRef = Arc::new(
        Decimal128Array::from(vec![value])
            .with_precision_and_scale(20, 0)
            .unwrap(),
    );
    for to in [DataType::Decimal32(9, 0), DataType::Decimal64(18, 0)] {
        let error = recarried_array(&from, &to).unwrap_err().to_string();
        assert!(error.contains("INTERNAL_ERROR"), "{error}");
    }
}

#[test]
fn lists_move_between_offset_widths() {
    let rows = [
        Some(vec![Some(1), None]),
        None,
        Some(vec![Some(3)]),
        Some(vec![]),
    ];
    let mut list = ListBuilder::new(Int32Builder::new());
    let mut large = LargeListBuilder::new(Int32Builder::new());
    for row in rows {
        list.append_option(row.clone());
        large.append_option(row);
    }
    each_pair(&[Arc::new(list.finish()), Arc::new(large.finish())]);
}

#[test]
fn nested_carriers_change_at_every_depth() {
    let item = |t: DataType| Arc::new(Field::new("item", t, true));
    let fields = |t: DataType| Fields::from(vec![Field::new("s", t, true)]);
    let nested = |text: ArrayRef| -> ArrayRef {
        let t = text.data_type().clone();
        let inner = StructArray::new(fields(t.clone()), vec![text], None);
        let pair = item(DataType::Struct(fields(t)));
        Arc::new(FixedSizeListArray::new(pair, 2, Arc::new(inner), None))
    };
    each_pair(&[
        nested(Arc::new(StringArray::from([TEXT, TEXT].concat()))),
        nested(Arc::new(StringViewArray::from([TEXT, TEXT].concat()))),
    ]);
}

#[test]
fn values_past_32_bit_offsets_are_an_error() {
    // 2,100 views of one megabyte: 2.2 GB of values held in one.
    let megabyte = "x".repeat(1 << 20);
    let views = StringViewArray::from(vec![megabyte.as_str()]);
    let (view, buffers, _) = views.into_parts();
    let repeated = ScalarBuffer::from(vec![view[0]; 2_100]);
    let text: ArrayRef = Arc::new(StringViewArray::new(repeated, buffers, None));
    let bytes: ArrayRef = Arc::new(text.as_string_view().clone().to_binary_view());
    for (from, to) in [(text, DataType::Utf8), (bytes, DataType::Binary)] {
        let error = recarried_array(&from, &to).unwrap_err().to_string();
        assert!(error.contains("32-bit offsets"), "{error}");
    }

    let item = Arc::new(Field::new("item", DataType::Null, true));
    let length = 3_000_000_000_usize;
    let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0_i64, 3_000_000_000]));
    let list: ArrayRef = Arc::new(LargeListArray::new(
        Arc::clone(&item),
        offsets,
        Arc::new(NullArray::new(length)),
        None,
    ));
    let error = recarried_array(&list, &DataType::List(item))
        .unwrap_err()
        .to_string();
    assert!(error.contains("32-bit offsets"), "{error}");
}
