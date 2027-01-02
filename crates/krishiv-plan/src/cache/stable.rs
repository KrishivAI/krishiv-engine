// SPDX-License-Identifier: Apache-2.0
//! The spelled tags and structural writers of the plan walk.
//!
//! [`plan_fingerprint`](crate::plan_fingerprint) is stored in catalogs and compared by later
//! releases, so nothing it hashes may come from a type's `Debug` text: renaming a variant or a
//! field would then change every stored value. Each closed enum has a function here with its tags
//! written out, matched without a wildcard arm, and types and literals are written field by field.
//!
//! The strings and numbers here are a format. A variant may be renamed freely; its tag may not
//! change, and neither may the layout, without a new
//! [`FINGERPRINT_VERSION`](crate::fingerprint::FINGERPRINT_VERSION).

use krishiv_common::secret::SecretUrl;
use krishiv_types::{
    ArrayType, DataType, DayTimeField, DecimalType, MapType, Srid, StructType, YearMonthField,
};

use super::Encoder;
use crate::analyzer::CtePrecedencePolicy;
use crate::{
    AsOfDirection, Canonical, CastMode, FrameBound, FrameUnits, JoinKind, JoinStrategy, Literal,
    NullOrdering, PipeClause, SetOperation, SortDirection, TableVersionSpec, TypedLiteralKind,
    VersionClause,
};

pub(crate) const fn cte_precedence(v: CtePrecedencePolicy) -> &'static str {
    match v {
        CtePrecedencePolicy::Corrected => "corrected",
        CtePrecedencePolicy::Legacy => "legacy",
        CtePrecedencePolicy::Exception => "exception",
    }
}

pub(super) const fn typed_literal(v: TypedLiteralKind) -> &'static str {
    match v {
        TypedLiteralKind::Date => "date",
        TypedLiteralKind::Timestamp => "timestamp",
        TypedLiteralKind::TimestampNtz => "timestamp_ntz",
        TypedLiteralKind::TimestampLtz => "timestamp_ltz",
        TypedLiteralKind::Time => "time",
    }
}

pub(super) const fn cast_mode(v: CastMode) -> &'static str {
    match v {
        CastMode::Default => "default",
        CastMode::Legacy => "legacy",
        CastMode::Ansi => "ansi",
        CastMode::Try => "try",
    }
}

pub(super) const fn pipe_clause(v: PipeClause) -> &'static str {
    match v {
        PipeClause::Extend => "extend",
        PipeClause::Set => "set",
        PipeClause::Aggregate => "aggregate",
    }
}

pub(super) const fn frame_units(v: FrameUnits) -> &'static str {
    match v {
        FrameUnits::Rows => "rows",
        FrameUnits::Range => "range",
    }
}

pub(super) const fn direction(v: SortDirection) -> &'static str {
    match v {
        SortDirection::Ascending => "asc",
        SortDirection::Descending => "desc",
    }
}

pub(super) const fn nulls(v: NullOrdering) -> &'static str {
    match v {
        NullOrdering::NullsFirst => "nulls_first",
        NullOrdering::NullsLast => "nulls_last",
    }
}

pub(super) const fn as_of_direction(v: AsOfDirection) -> &'static str {
    match v {
        AsOfDirection::Backward => "backward",
        AsOfDirection::Forward => "forward",
        AsOfDirection::Nearest => "nearest",
    }
}

pub(super) const fn join_strategy(v: JoinStrategy) -> &'static str {
    match v {
        JoinStrategy::Broadcast => "broadcast",
        JoinStrategy::ShuffleMerge => "shuffle_merge",
        JoinStrategy::ShuffleHash => "shuffle_hash",
        JoinStrategy::ShuffleReplicateNl => "shuffle_replicate_nl",
    }
}

pub(super) const fn set_operation(v: SetOperation) -> &'static str {
    match v {
        SetOperation::Intersect => "intersect",
        SetOperation::Except => "except",
    }
}

const fn year_month(v: YearMonthField) -> &'static str {
    match v {
        YearMonthField::Year => "year",
        YearMonthField::Month => "month",
    }
}

const fn day_time(v: DayTimeField) -> &'static str {
    match v {
        DayTimeField::Day => "day",
        DayTimeField::Hour => "hour",
        DayTimeField::Minute => "minute",
        DayTimeField::Second => "second",
    }
}

impl Encoder {
    /// A join's kind; an existence join's column by its remapped id.
    pub(super) fn join_kind(&mut self, kind: &JoinKind, bias: u64) {
        let tag = match kind {
            JoinKind::Existence(id) => {
                self.tag("existence");
                self.attr(*id, bias);
                return;
            }
            JoinKind::Inner => "inner",
            JoinKind::LeftOuter => "left_outer",
            JoinKind::RightOuter => "right_outer",
            JoinKind::FullOuter => "full_outer",
            JoinKind::LeftSemi => "left_semi",
            JoinKind::LeftAnti => "left_anti",
            JoinKind::Cross => "cross",
            JoinKind::Single => "single",
            JoinKind::LateralInner => "lateral_inner",
            JoinKind::LateralLeft => "lateral_left",
        };
        self.tag(tag);
    }

    pub(super) fn frame_bound(&mut self, bound: &FrameBound, bias: u64) {
        match bound {
            FrameBound::UnboundedPreceding => self.tag("unbounded_preceding"),
            FrameBound::CurrentRow => self.tag("current_row"),
            FrameBound::UnboundedFollowing => self.tag("unbounded_following"),
            FrameBound::Offset(e) => {
                self.tag("offset");
                self.expr(e, bias);
            }
        }
    }

    pub(super) fn version_spec(&mut self, spec: &TableVersionSpec) {
        match spec {
            TableVersionSpec::Version(v) => {
                self.tag("version");
                self.text(v);
            }
            TableVersionSpec::TimestampMicros(us) => {
                self.tag("timestamp");
                self.inum(*us);
            }
            TableVersionSpec::ReaderOptions { clause, options } => {
                self.tag("reader_options");
                self.flag(clause.is_some());
                match clause {
                    Some(VersionClause::Version(v)) => {
                        self.tag("version");
                        self.text(v);
                    }
                    Some(VersionClause::TimestampMicros(us)) => {
                        self.tag("timestamp");
                        self.inum(*us);
                    }
                    None => {}
                }
                self.num(options.len() as u64);
                for (key, value) in options {
                    self.text(key);
                    self.text(value);
                }
            }
        }
    }

    /// What a resolved time-travel clause reads.
    pub(super) fn canonical(&mut self, v: &Canonical) {
        match v {
            Canonical::Current => self.tag("current"),
            Canonical::Branch(name) => {
                self.tag("branch");
                self.text(name);
            }
            Canonical::Snapshot(id) => {
                self.tag("snapshot");
                self.inum(*id);
            }
            Canonical::Metadata { table, of } => {
                self.tag("metadata");
                self.text(table);
                self.canonical(of);
            }
        }
    }

    pub(super) fn opt_text(&mut self, v: Option<&str>) {
        self.flag(v.is_some());
        if let Some(s) = v {
            self.text(s);
        }
    }

    pub(super) fn opt_index(&mut self, v: Option<usize>) {
        self.flag(v.is_some());
        if let Some(i) = v {
            self.num(i as u64);
        }
    }

    /// A Spark type, with nullability and field metadata.
    pub(super) fn data_type(&mut self, t: &DataType) {
        match t {
            DataType::Null => self.tag("null"),
            DataType::Boolean => self.tag("boolean"),
            DataType::Byte => self.tag("byte"),
            DataType::Short => self.tag("short"),
            DataType::Integer => self.tag("integer"),
            DataType::Long => self.tag("long"),
            DataType::Float => self.tag("float"),
            DataType::Double => self.tag("double"),
            DataType::String => self.tag("string"),
            DataType::CollatedString(c) => {
                self.tag("collated_string");
                self.num(u64::from(c.id()));
            }
            DataType::Binary => self.tag("binary"),
            DataType::Decimal(d) => {
                self.tag("decimal");
                self.decimal(*d);
            }
            DataType::Date => self.tag("date"),
            DataType::Timestamp => self.tag("timestamp"),
            DataType::TimestampNtz => self.tag("timestamp_ntz"),
            DataType::TimestampNanos { precision } => {
                self.tag("timestamp_nanos");
                self.num(u64::from(*precision));
            }
            DataType::TimestampNtzNanos { precision } => {
                self.tag("timestamp_ntz_nanos");
                self.num(u64::from(*precision));
            }
            DataType::Time { precision } => {
                self.tag("time");
                self.num(u64::from(*precision));
            }
            DataType::Geometry { srid } => {
                self.tag("geometry");
                self.srid(*srid);
            }
            DataType::Geography { srid } => {
                self.tag("geography");
                self.srid(*srid);
            }
            DataType::YearMonthInterval { start, end } => {
                self.tag("year_month_interval");
                self.tag(year_month(*start));
                self.tag(year_month(*end));
            }
            DataType::DayTimeInterval { start, end } => {
                self.tag("day_time_interval");
                self.tag(day_time(*start));
                self.tag(day_time(*end));
            }
            DataType::CalendarInterval => self.tag("calendar_interval"),
            DataType::Array(a) => {
                self.tag("array");
                self.array_type(a);
            }
            DataType::Map(m) => {
                self.tag("map");
                self.map_type(m);
            }
            DataType::Struct(s) => {
                self.tag("struct");
                self.struct_type(s);
            }
            DataType::Variant => self.tag("variant"),
            DataType::Udt(u) => {
                self.tag("udt");
                self.data_type(u.sql_type());
                self.opt_text(u.python_class());
                self.opt_text(u.jvm_class());
                self.opt_text(u.serialized_python_class());
            }
            // `DataType` is non-exhaustive: a type added there needs an arm here.
            other => {
                self.tag("other");
                self.text(&other.simple_string());
            }
        }
    }

    fn decimal(&mut self, d: DecimalType) {
        self.num(u64::from(d.precision()));
        self.inum(i64::from(d.scale()));
    }

    fn srid(&mut self, srid: Srid) {
        match srid {
            Srid::Fixed(id) => {
                self.tag("fixed");
                self.inum(i64::from(id));
            }
            Srid::Any => self.tag("any"),
        }
    }

    fn array_type(&mut self, a: &ArrayType) {
        self.nullability(a.contains_null());
        self.data_type(a.element_type());
    }

    fn map_type(&mut self, m: &MapType) {
        self.nullability(m.value_contains_null());
        self.data_type(m.key_type());
        self.data_type(m.value_type());
    }

    pub(super) fn struct_type(&mut self, s: &StructType) {
        self.num(s.fields().len() as u64);
        for f in s.fields() {
            self.text(f.name());
            self.nullability(f.nullable());
            let metadata = f.metadata().as_map();
            self.num(metadata.len() as u64);
            for (key, value) in metadata {
                self.text(key);
                self.text(&value.to_string());
            }
            self.data_type(f.data_type());
        }
    }

    /// A literal: floats by their bits, a string that is a URL without its credentials (as its
    /// `Debug` text, ADR 0038).
    pub(super) fn literal(&mut self, l: &Literal) {
        match l {
            Literal::Null(t) => {
                self.tag("null");
                self.flag(t.is_some());
                if let Some(t) = t {
                    self.data_type(t);
                }
            }
            Literal::Boolean(v) => {
                self.tag("boolean");
                self.flag(*v);
            }
            Literal::Byte(v) => self.int_literal("byte", i64::from(*v)),
            Literal::Short(v) => self.int_literal("short", i64::from(*v)),
            Literal::Integer(v) => self.int_literal("integer", i64::from(*v)),
            Literal::Long(v) => self.int_literal("long", *v),
            Literal::Float(v) => {
                self.tag("float");
                self.num(u64::from(v.to_bits()));
            }
            Literal::Double(v) => {
                self.tag("double");
                self.num(v.to_bits());
            }
            Literal::Decimal {
                unscaled,
                data_type,
            } => {
                self.tag("decimal");
                self.out.extend_from_slice(&unscaled.to_le_bytes());
                self.decimal(*data_type);
            }
            Literal::String(s) => match SecretUrl::parse(s) {
                Some(url) => {
                    self.tag("url");
                    self.text(&url.to_string());
                }
                None => {
                    self.tag("string");
                    self.text(s);
                }
            },
            Literal::Map(pairs) => {
                self.tag("string_map");
                self.num(pairs.len() as u64);
                for (key, value) in pairs {
                    self.text(key);
                    self.text(value);
                }
            }
            Literal::Binary(v) => {
                self.tag("binary");
                self.num(v.len() as u64);
                self.out.extend_from_slice(v);
            }
            Literal::Date(v) => self.int_literal("date", i64::from(*v)),
            Literal::Timestamp(v) => self.int_literal("timestamp", *v),
            Literal::TimestampNtz(v) => self.int_literal("timestamp_ntz", *v),
            Literal::YearMonthInterval { months, start, end } => {
                self.int_literal("year_month_interval", i64::from(*months));
                self.tag(year_month(*start));
                self.tag(year_month(*end));
            }
            Literal::DayTimeInterval { micros, start, end } => {
                self.int_literal("day_time_interval", *micros);
                self.tag(day_time(*start));
                self.tag(day_time(*end));
            }
            Literal::CalendarInterval {
                months,
                days,
                micros,
            } => {
                self.int_literal("calendar_interval", i64::from(*months));
                self.inum(i64::from(*days));
                self.inum(*micros);
            }
            Literal::Array {
                data_type,
                elements,
            } => {
                self.tag("array");
                self.array_type(data_type);
                self.literals(elements);
            }
            Literal::KeyValueMap { data_type, entries } => {
                self.tag("map");
                self.map_type(data_type);
                self.num(entries.len() as u64);
                for (key, value) in entries {
                    self.literal(key);
                    self.literal(value);
                }
            }
            Literal::Struct { data_type, fields } => {
                self.tag("struct");
                self.struct_type(data_type);
                self.literals(fields);
            }
        }
    }

    fn int_literal(&mut self, tag: &str, v: i64) {
        self.tag(tag);
        self.inum(v);
    }

    fn literals(&mut self, items: &[Literal]) {
        self.num(items.len() as u64);
        for item in items {
            self.literal(item);
        }
    }
}
