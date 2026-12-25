// SPDX-License-Identifier: Apache-2.0
//! `dynamicPartitionBy`: the partition fields of the tables that the sink creates.
//!
//! The text is what `PARTITIONED BY (…)` takes: columns and transforms, with commas between them,
//! such as ``days(ts), bucket(16, `user id`)``. It is read before the query starts, so a spelling
//! error does not wait for the first new table. Whether a table has the columns is known only when
//! it is created.

use krishiv_plan::analyzer::{FieldTransform, TransformArg};

use super::super::maintenance::alter::is_partition_term;
use super::route::name_parts;

/// The partition fields that `text` lists.
///
/// # Errors
/// The reason, for the option's error, when a part of `text` is not a partition field.
pub(crate) fn parse(text: &str) -> Result<Vec<FieldTransform>, String> {
    split(text)?.into_iter().map(field).collect()
}

fn field(text: &str) -> Result<FieldTransform, String> {
    if text.is_empty() {
        return Err("a partition field is empty".to_owned());
    }
    // A name in backquotes may hold a parenthesis, and a transform's name is never quoted.
    let field = match text.split_once('(') {
        Some((name, rest)) if !name.contains('`') => {
            let args = rest
                .strip_suffix(')')
                .ok_or_else(|| format!("{text} does not end with a parenthesis"))?;
            let args = split(args)?.into_iter().map(argument);
            FieldTransform::new(name.trim(), args.collect::<Result<Vec<_>, _>>()?)
        }
        _ => FieldTransform::new("identity", vec![TransformArg::Column(column(text)?)]),
    };
    if is_partition_term(&field) {
        Ok(field)
    } else {
        Err(format!("{text} is not a column or an Iceberg transform"))
    }
}

fn argument(text: &str) -> Result<TransformArg, String> {
    match text.parse() {
        Ok(number) => Ok(TransformArg::Integer(number)),
        Err(_) => column(text).map(TransformArg::Column),
    }
}

fn column(text: &str) -> Result<Vec<String>, String> {
    name_parts(text).map_err(|_| format!("{text} is not a column name"))
}

/// The parts of `text` between the commas that are outside backquotes and parentheses.
fn split(text: &str) -> Result<Vec<&str>, String> {
    let mut parts = Vec::new();
    let (mut start, mut depth, mut quoted) = (0, 0_usize, false);
    for (at, c) in text.char_indices() {
        match c {
            // Two backquotes stand for one inside a name: they close it and open it again.
            '`' => quoted = !quoted,
            _ if quoted => {}
            '(' => depth += 1,
            ')' => {
                depth = depth
                    .checked_sub(1)
                    .ok_or_else(|| "a parenthesis is closed but not opened".to_owned())?;
            }
            ',' if depth == 0 => {
                parts.push(text[start..at].trim());
                start = at + 1;
            }
            _ => {}
        }
    }
    if quoted {
        return Err("a backquote is not closed".to_owned());
    }
    if depth > 0 {
        return Err("a parenthesis is not closed".to_owned());
    }
    parts.push(text[start..].trim());
    Ok(parts)
}

#[cfg(test)]
mod tests;
