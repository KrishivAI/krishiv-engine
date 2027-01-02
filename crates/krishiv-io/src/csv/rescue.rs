// SPDX-License-Identifier: Apache-2.0
//! The rescued data of CSV records ([`crate::RescuedData`]).
//!
//! Rescued values are the text of the file, as JSON strings. As for JSON, a
//! record is compared with the whole table schema, so the column's text does
//! not depend on the projection. With a header the columns of a file are found
//! by their names, as a column without a place needs one; without a header a
//! value after the last column is named as schema inference names it (`_c3`).
//! A record with more values than columns is therefore not malformed; one with
//! fewer still is, as nothing of it could be rescued.

use super::convert::{Conv, Converter, Kind, Val};
use super::tokenizer::Token;
use crate::error::{FormatError, FormatResult};
use crate::json::push_json_string;
use crate::rescued::{RescuedData, RescuedObject};

/// What a record's value at one position is for.
enum Place {
    /// The data column of this index.
    Column(usize),
    /// A column that is known but not read from the file.
    Other,
    /// No column: the value is rescued under this name.
    Unknown(String),
}

/// A data column of the table schema.
pub(super) struct DataColumn {
    pub(super) name: String,
    /// Its type, or `None` for one that the reader does not have: a scan that
    /// reads such a column fails on its own.
    pub(super) kind: Option<Kind>,
    /// The scan reads it, so its values are converted already.
    pub(super) read: bool,
}

/// What finds the rescued data of one scan's records.
pub(super) struct Rescue {
    columns: Vec<DataColumn>,
    /// The file's columns, with a header.
    places: Option<Vec<Place>>,
    settings: RescuedData,
}

impl Rescue {
    pub(super) fn new(columns: Vec<DataColumn>, settings: &RescuedData) -> Self {
        Self {
            columns,
            places: None,
            settings: settings.clone(),
        }
    }

    /// The columns of a file with the header names `names`: `found` has each
    /// data column's position, and `other` tells of a name that is known.
    pub(super) fn set_header(
        &mut self,
        names: Vec<String>,
        found: &[Option<usize>],
        other: impl Fn(&str) -> bool,
    ) {
        let place = |(at, name): (usize, String)| match found.iter().position(|p| *p == Some(at)) {
            Some(index) => Place::Column(index),
            None if other(&name) => Place::Other,
            None => Place::Unknown(name),
        };
        self.places = Some(names.into_iter().enumerate().map(place).collect());
    }

    /// The rescued data of the record `tokens`: `None` when every value has
    /// its place. `lost` has the data columns among those the scan reads whose
    /// value did not convert.
    pub(super) fn record(
        &self,
        conv: &Converter<'_>,
        tokens: &[Token],
        lost: &[usize],
    ) -> FormatResult<Option<String>> {
        let mut out = RescuedObject::default();
        for (at, token) in tokens.iter().enumerate() {
            let Some(text) = token.as_deref() else {
                continue;
            };
            // A null has nothing to rescue.
            if matches!(conv.convert(&Kind::Str, token.as_deref()), Ok(Val::Null)) {
                continue;
            }
            let column = match &self.places {
                Some(places) => match places.get(at) {
                    Some(Place::Column(index)) => Some(*index),
                    Some(Place::Other) => continue,
                    Some(Place::Unknown(name)) => {
                        add(&mut out, name, text);
                        continue;
                    }
                    None => None,
                },
                None => (at < self.columns.len()).then_some(at),
            };
            let Some(index) = column else {
                add(&mut out, &format!("_c{at}"), text);
                continue;
            };
            let Some(column) = self.columns.get(index) else {
                continue;
            };
            let is_lost = match &column.kind {
                _ if column.read => lost.contains(&index),
                None => false,
                Some(kind) => match conv.convert(kind, Some(text)) {
                    Ok(_) => false,
                    Err(Conv::Malformed) => true,
                    Err(Conv::Fatal(e)) => return Err(FormatError::Other(e)),
                },
            };
            if is_lost {
                add(&mut out, &column.name, text);
            }
        }
        Ok(out.finish_record(self.settings.path()))
    }
}

fn add(out: &mut RescuedObject, name: &str, text: &str) {
    let mut value = String::with_capacity(text.len() + 2);
    push_json_string(text, &mut value);
    out.add(name, value);
}
