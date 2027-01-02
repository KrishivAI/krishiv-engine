// SPDX-License-Identifier: Apache-2.0
//! The canonical encoding of a read's time-travel clause (`VERSION AS OF`, `TIMESTAMP AS OF`) and of its pin.

use super::Encoder;
use crate::{Canonical, Pin, ReadSource, TableVersionSpec, TimeTravel, VersionClause};

impl<'a> Encoder<'_, 'a> {
    /// Tag 1 a version string, 2 a timestamp in micros, 3 an unfolded `TIMESTAMP AS OF`
    /// expression, 4 a clause not yet lowered, 5 what a catalog resolved it to (then 0 the current
    /// version, 1 a branch, 2 a snapshot, 3 a table derived from one of these: its name, then the
    /// version), 6 a spec with reference options.
    pub(super) fn time_travel(&mut self, t: &'a TimeTravel) {
        match t {
            TimeTravel::Spec(spec) => self.version_spec(spec),
            TimeTravel::Timestamp(e) => {
                self.u8(3);
                self.expr(e);
            }
            TimeTravel::Unlowered => self.u8(4),
            TimeTravel::Resolved(c) => {
                self.u8(5);
                self.canonical(c);
            }
        }
    }

    fn canonical(&mut self, c: &'a Canonical) {
        match c {
            Canonical::Current => self.u8(0),
            Canonical::Branch(name) => {
                self.u8(1);
                self.str(name);
            }
            Canonical::Snapshot(id) => {
                self.u8(2);
                self.i64(*id);
            }
            Canonical::Metadata { table, of } => {
                self.u8(3);
                self.str(table);
                self.canonical(of);
            }
        }
    }

    /// Tag 0 no pin, 1 a version, 2 a version and a schema id; 2 only with a schema id, so every
    /// other scan keeps its bytes.
    pub(super) fn pin(&mut self, pin: Option<&Pin>) {
        let Some(pin) = pin else { return self.u8(0) };
        self.u8(if pin.schema_id.is_some() { 2 } else { 1 });
        self.i64(pin.version.0);
        if let Some(id) = pin.schema_id {
            self.i64(i64::from(id));
        }
    }

    fn version_spec(&mut self, spec: &'a TableVersionSpec) {
        match spec {
            TableVersionSpec::Version(v) => {
                self.u8(1);
                self.str(v);
            }
            TableVersionSpec::TimestampMicros(m) => {
                self.u8(2);
                self.put(&m.to_le_bytes());
            }
            TableVersionSpec::ReaderOptions { clause, options } => {
                self.u8(6);
                match clause {
                    None => self.u8(0),
                    Some(VersionClause::Version(v)) => {
                        self.u8(1);
                        self.str(v);
                    }
                    Some(VersionClause::TimestampMicros(m)) => {
                        self.u8(2);
                        self.put(&m.to_le_bytes());
                    }
                }
                self.len(options.len());
                for (k, v) in options {
                    self.str(k);
                    self.str(v);
                }
            }
        }
    }

    /// Tag 8 of a read source: a connector read (name, options, optional declared schema,
    /// version and snapshot, both absent in a plan as written). Its own
    /// tag: 5 is a table read with a time-travel clause, whose first fields have the same shape.
    pub(super) fn connector(&mut self, s: &'a ReadSource) {
        let ReadSource::Connector {
            name,
            options,
            user_schema,
            version,
            snapshot,
        } = s
        else {
            return;
        };
        self.u8(8);
        self.str(name);
        self.options(options);
        // Bit 0 a schema, bit 1 a version, bit 2 a snapshot: a read without the last two keeps the
        // bytes it had before they existed.
        self.u8(u8::from(user_schema.is_some())
            | (u8::from(version.is_some()) << 1)
            | (u8::from(snapshot.is_some()) << 2));
        if let Some(schema) = user_schema {
            self.lossless_type(&krishiv_types::DataType::Struct(schema.clone()));
        }
        if let Some(v) = version {
            self.put(&v.major.to_le_bytes());
            self.put(&v.minor.to_le_bytes());
        }
        if let Some(s) = snapshot {
            self.put(&s.to_le_bytes());
        }
    }
}
