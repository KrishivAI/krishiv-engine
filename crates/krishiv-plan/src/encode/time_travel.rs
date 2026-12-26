// SPDX-License-Identifier: Apache-2.0
//! The canonical encoding of a read's time-travel clause (`VERSION AS OF`, `TIMESTAMP AS OF`).

use super::Encoder;
use crate::{ReadSource, TableVersionSpec, TimeTravel};

impl<'a> Encoder<'_, 'a> {
    /// Tag 1 a version string, 2 a timestamp in micros, 3 an unfolded `TIMESTAMP AS OF`
    /// expression, 4 a clause not yet lowered.
    pub(super) fn time_travel(&mut self, t: &'a TimeTravel) {
        match t {
            TimeTravel::Spec(TableVersionSpec::Version(v)) => {
                self.u8(1);
                self.str(v);
            }
            TimeTravel::Spec(TableVersionSpec::TimestampMicros(m)) => {
                self.u8(2);
                self.put(&m.to_le_bytes());
            }
            TimeTravel::Timestamp(e) => {
                self.u8(3);
                self.expr(e);
            }
            TimeTravel::Unlowered => self.u8(4),
        }
    }

    /// Tag 8 of a read source: a connector read (name, options, optional declared schema). Its own
    /// tag: 5 is a table read with a time-travel clause, whose first fields have the same shape.
    pub(super) fn connector(&mut self, s: &'a ReadSource) {
        let ReadSource::Connector {
            name,
            options,
            user_schema,
        } = s
        else {
            return;
        };
        self.u8(8);
        self.str(name);
        self.options(options);
        self.bool(user_schema.is_some());
        if let Some(schema) = user_schema {
            self.lossless_type(&krishiv_types::DataType::Struct(schema.clone()));
        }
    }
}
