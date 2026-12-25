// SPDX-License-Identifier: Apache-2.0
//! `slug(title STRING) RETURNS STRING`: lower case, runs of other characters as one `-`.
use std::sync::Arc;

use krishiv_ext_guest::arrow_array::builder::StringBuilder;
use krishiv_ext_guest::arrow_array::{Array, ArrayRef, RecordBatch, StringArray};

fn slug(args: &RecordBatch) -> Result<ArrayRef, String> {
    let titles = args.column(0).as_any().downcast_ref::<StringArray>();
    let titles = titles.ok_or("slug takes a STRING")?;
    let mut out = StringBuilder::with_capacity(titles.len(), titles.value_data().len());
    let mut row = String::new();
    for title in titles {
        let Some(title) = title else {
            out.append_null();
            continue;
        };
        row.clear();
        for word in title.split(|c: char| !c.is_alphanumeric()) {
            if !word.is_empty() {
                if !row.is_empty() {
                    row.push('-');
                }
                row.extend(word.chars().flat_map(char::to_lowercase));
            }
        }
        if row.is_empty() {
            return Err(format!("no letters or digits in {title:?}"));
        }
        out.append_value(&row);
    }
    Ok(Arc::new(out.finish()))
}

krishiv_ext_guest::export!(slug);
