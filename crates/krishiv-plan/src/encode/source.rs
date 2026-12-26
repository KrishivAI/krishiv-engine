// SPDX-License-Identifier: Apache-2.0
//! The canonical encoding of what a read names, batch or streaming (`readStream`).

use super::Encoder;
use crate::{ReadSource, StreamScan};

impl<'a> Encoder<'_, 'a> {
    /// The source, then its columns.
    pub(super) fn stream_scan(&mut self, s: &'a StreamScan) {
        self.source(&s.source);
        self.len(s.output.len());
        s.output.iter().for_each(|c| self.bound(c));
    }

    /// A tag for the kind of source, then its fields.
    pub(super) fn source(&mut self, s: &'a ReadSource) {
        match s {
            ReadSource::Table {
                name,
                options,
                time_travel,
            } => {
                // Tag 1 stays byte-identical for a read of the current
                // version; one with a time-travel clause is tag 5 (tag-1
                // fields, then the clause).
                self.u8(if time_travel.is_some() { 5 } else { 1 });
                self.strs(name);
                self.options(options);
                if let Some(t) = time_travel {
                    self.time_travel(t);
                }
            }
            ReadSource::Local(l) => {
                self.u8(3);
                self.put(l.relation().hash.as_bytes());
                self.arrow_schema(l.schema());
                self.len(l.batches());
                self.put(&l.rows().to_le_bytes());
            }
            ReadSource::Files {
                format,
                paths,
                options,
                schema,
                time_travel,
            } => {
                // Tag 2 stays byte-identical for a read that infers; a
                // declared schema is tag 4 (tag-2 fields, then the schema).
                // With a time-travel clause they are 6 and 7 (their fields,
                // then the clause).
                self.u8(match (schema.is_some(), time_travel.is_some()) {
                    (false, false) => 2,
                    (true, false) => 4,
                    (false, true) => 6,
                    (true, true) => 7,
                });
                self.str(format);
                self.len(paths.len());
                paths.iter().for_each(|p| self.option_value(p));
                self.options(options);
                if let Some(schema) = schema {
                    self.lossless_type(&krishiv_types::DataType::Struct(schema.clone()));
                }
                if let Some(t) = time_travel {
                    self.time_travel(t);
                }
            }
            ReadSource::Connector { .. } => self.connector(s),
        }
    }
}
