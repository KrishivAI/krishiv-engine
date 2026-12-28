// SPDX-License-Identifier: Apache-2.0
//! A `FileDescriptorSet` for a Spark struct: the reverse of `schema.rs`, for a writer that has rows and no descriptor.
//!
//! The file is proto3 and every singular field is `optional`, so a zero is written and only a NULL is left out.
//! Booleans, 32-bit and 64-bit integers, floats, strings and binary take the proto kind of the same width (`date` is
//! its `int32` day number); a timestamp is `google.protobuf.Timestamp`; a struct is a nested message, an array a
//! repeated field and a map a map field.

use krishiv_types::{DataType, StructType};

const TIMESTAMP_FILE: &str = "google/protobuf/timestamp.proto";

// `FieldDescriptorProto.Type` and `.Label`.
const DOUBLE: u64 = 1;
const FLOAT: u64 = 2;
const INT64: u64 = 3;
const INT32: u64 = 5;
const BOOL: u64 = 8;
const STRING: u64 = 9;
const MESSAGE: u64 = 11;
const BYTES: u64 = 12;
const OPTIONAL: u64 = 1;
const REPEATED: u64 = 3;

fn varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn int(out: &mut Vec<u8>, number: u32, v: u64) {
    varint(out, u64::from(number) << 3);
    varint(out, v);
}

fn bytes(out: &mut Vec<u8>, number: u32, v: &[u8]) {
    varint(out, (u64::from(number) << 3) | 2);
    varint(out, v.len() as u64);
    out.extend_from_slice(v);
}

/// A name `protoc` accepts.
fn is_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn folded(name: &str) -> String {
    name.chars()
        .filter(|c| *c != '_')
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

/// `protoc`'s name of the entry message of the map field `name`.
fn entry_name(name: &str) -> String {
    let mut out = String::new();
    let mut upper = true;
    for c in name.chars() {
        if c == '_' {
            upper = true;
        } else if upper {
            out.push(c.to_ascii_uppercase());
            upper = false;
        } else {
            out.push(c);
        }
    }
    out + "Entry"
}

/// `base`, with `X` before it until no name of `taken` equals it (`protoc`'s rule for a synthetic oneof).
fn free_name(mut base: String, taken: &mut Vec<String>) -> String {
    while taken.contains(&base) {
        base.insert(0, 'X');
    }
    taken.push(base.clone());
    base
}

/// One `DescriptorProto` under construction.
struct Message<'a> {
    /// The full name, with the leading dot.
    full: String,
    fields: Vec<u8>,
    nested: Vec<u8>,
    oneofs: Vec<u8>,
    oneof_count: u64,
    /// The names of fields, nested messages and oneofs, which share one scope.
    taken: &'a mut Vec<String>,
}

/// The descriptor set being built.
#[derive(Default)]
struct Build {
    timestamp: bool,
}

impl Build {
    /// The `DescriptorProto` of `fields` named `name` inside `scope`. `Err` names the column that has no proto type
    /// and says why.
    fn message(
        &mut self,
        scope: &str,
        name: &str,
        fields: &StructType,
        path: &str,
    ) -> Result<Vec<u8>, String> {
        let mut taken: Vec<String> = Vec::new();
        // Looked up in a set: a schema can have thousands of fields.
        let mut folds = std::collections::HashSet::new();
        for f in fields.fields() {
            let column = format!("{path}.{}", f.name());
            if !is_identifier(f.name()) {
                return Err(format!(
                    "`{column}`: a field name is ASCII letters, digits and `_`, not starting with a digit"
                ));
            }
            // proto3 refuses two fields with one camel-case (JSON) name.
            if !folds.insert(folded(f.name())) {
                return Err(format!(
                    "`{column}`: another field has this name, ignoring case and `_`"
                ));
            }
            taken.push(f.name().to_owned());
        }
        let mut m = Message {
            full: format!("{scope}.{name}"),
            fields: Vec::new(),
            nested: Vec::new(),
            oneofs: Vec::new(),
            oneof_count: 0,
            taken: &mut taken,
        };
        // protobuf keeps 19000 to 19999 to itself: `protoc` refuses a field with one of them.
        let numbers = (1u32..).filter(|n| !(19_000..20_000).contains(n));
        for (number, f) in numbers.zip(fields.fields()) {
            let column = format!("{path}.{}", f.name());
            self.field(&mut m, number, f.name(), f.data_type(), &column)?;
        }
        let mut out = Vec::new();
        bytes(&mut out, 1, name.as_bytes());
        out.extend(m.fields);
        out.extend(m.nested);
        out.extend(m.oneofs);
        Ok(out)
    }

    fn field(
        &mut self,
        m: &mut Message<'_>,
        number: u32,
        name: &str,
        ty: &DataType,
        column: &str,
    ) -> Result<(), String> {
        if let DataType::Map(map) = ty {
            if !matches!(
                map.key_type(),
                DataType::Boolean
                    | DataType::Byte
                    | DataType::Short
                    | DataType::Integer
                    | DataType::Long
                    | DataType::String
            ) {
                return Err(format!(
                    "`{column}`: a map key is a boolean, an integer or a string"
                ));
            }
            // `protoc` makes this name from the field's, so it cannot be moved out of another field's way.
            let entry = entry_name(name);
            if m.taken.contains(&entry) {
                return Err(format!(
                    "`{column}`: a map's entry message takes the name `{entry}`, which another field has"
                ));
            }
            m.taken.push(entry.clone());
            let mut taken = vec!["key".to_owned(), "value".to_owned()];
            let mut e = Message {
                full: format!("{}.{entry}", m.full),
                fields: Vec::new(),
                nested: Vec::new(),
                oneofs: Vec::new(),
                oneof_count: 0,
                taken: &mut taken,
            };
            for (n, part, t) in [(1, "key", map.key_type()), (2, "value", map.value_type())] {
                if matches!(t, DataType::Array(_) | DataType::Map(_)) {
                    return Err(format!("`{column}`: a map of arrays or maps"));
                }
                let column = format!("{column}.{part}");
                // A map entry declares no message: a struct value's is the field's, beside the entry.
                let (kind, type_name) = if matches!(t, DataType::Struct(_)) {
                    self.kind(m, name, t, &column)?
                } else {
                    self.kind(&mut e, part, t, &column)?
                };
                push_field(&mut e.fields, part, n, OPTIONAL, kind, &type_name, None);
            }
            let mut proto = Vec::new();
            bytes(&mut proto, 1, entry.as_bytes());
            proto.extend(e.fields);
            let mut options = Vec::new();
            int(&mut options, 7, 1);
            bytes(&mut proto, 7, &options);
            bytes(&mut m.nested, 3, &proto);
            let type_name = format!("{}.{entry}", m.full);
            push_field(
                &mut m.fields,
                name,
                number,
                REPEATED,
                MESSAGE,
                &type_name,
                None,
            );
            return Ok(());
        }
        if let DataType::Array(a) = ty {
            let element = a.element_type();
            if matches!(element, DataType::Array(_) | DataType::Map(_)) {
                return Err(format!("`{column}`: an array of arrays or maps"));
            }
            let (kind, type_name) = self.kind(m, name, element, column)?;
            push_field(
                &mut m.fields,
                name,
                number,
                REPEATED,
                kind,
                &type_name,
                None,
            );
            return Ok(());
        }
        let (kind, type_name) = self.kind(m, name, ty, column)?;
        // A message has presence by itself; a scalar needs a oneof of its own.
        let oneof = (kind != MESSAGE).then(|| {
            let mut decl = Vec::new();
            let oneof = free_name(format!("_{name}"), m.taken);
            bytes(&mut decl, 1, oneof.as_bytes());
            bytes(&mut m.oneofs, 8, &decl);
            m.oneof_count += 1;
            m.oneof_count - 1
        });
        push_field(
            &mut m.fields,
            name,
            number,
            OPTIONAL,
            kind,
            &type_name,
            oneof,
        );
        Ok(())
    }

    /// The proto type of one value of `ty`, and its type name for a message; a struct is declared in `m`.
    fn kind(
        &mut self,
        m: &mut Message<'_>,
        name: &str,
        ty: &DataType,
        column: &str,
    ) -> Result<(u64, String), String> {
        let kind = match ty {
            DataType::Boolean => BOOL,
            DataType::Byte | DataType::Short | DataType::Integer | DataType::Date => INT32,
            DataType::Long => INT64,
            DataType::Float => FLOAT,
            DataType::Double => DOUBLE,
            DataType::String | DataType::CollatedString(_) => STRING,
            DataType::Binary => BYTES,
            DataType::Timestamp => {
                self.timestamp = true;
                return Ok((MESSAGE, ".google.protobuf.Timestamp".to_owned()));
            }
            DataType::Struct(st) => {
                let nested = free_name(
                    format!("{}Type", entry_name(name).trim_end_matches("Entry")),
                    m.taken,
                );
                let proto = self.message(&m.full, &nested, st, column)?;
                bytes(&mut m.nested, 3, &proto);
                return Ok((MESSAGE, format!("{}.{nested}", m.full)));
            }
            other => {
                return Err(format!("`{column}` of type {}", other.sql()));
            }
        };
        Ok((kind, String::new()))
    }
}

fn push_field(
    out: &mut Vec<u8>,
    name: &str,
    number: u32,
    label: u64,
    kind: u64,
    type_name: &str,
    oneof: Option<u64>,
) {
    let mut f = Vec::new();
    bytes(&mut f, 1, name.as_bytes());
    int(&mut f, 3, u64::from(number));
    int(&mut f, 4, label);
    int(&mut f, 5, kind);
    if !type_name.is_empty() {
        bytes(&mut f, 6, type_name.as_bytes());
    }
    if let Some(index) = oneof {
        int(&mut f, 9, index);
        int(&mut f, 17, 1);
    }
    bytes(out, 2, &f);
}

/// The bytes of a `FileDescriptorSet` with the message `<package>.<message>` for rows of `fields`, after the file of
/// `google.protobuf.Timestamp` when a field needs it. `path` is the column the struct came from.
///
/// # Errors
/// The first column, by path, that has no proto type or no valid proto name.
pub(crate) fn descriptor_set(
    package: &str,
    message: &str,
    fields: &StructType,
    path: &str,
) -> Result<Vec<u8>, String> {
    let mut build = Build::default();
    let root = build.message(&format!(".{package}"), message, fields, path)?;
    let mut set = Vec::new();
    let mut file = Vec::new();
    bytes(
        &mut file,
        1,
        format!("{package}/{message}.proto").as_bytes(),
    );
    bytes(&mut file, 2, package.as_bytes());
    if build.timestamp {
        bytes(&mut file, 3, TIMESTAMP_FILE.as_bytes());
        let mut ts = Vec::new();
        bytes(&mut ts, 1, TIMESTAMP_FILE.as_bytes());
        bytes(&mut ts, 2, b"google.protobuf");
        let mut m = Vec::new();
        bytes(&mut m, 1, b"Timestamp");
        push_field(&mut m, "seconds", 1, OPTIONAL, INT64, "", None);
        push_field(&mut m, "nanos", 2, OPTIONAL, INT32, "", None);
        bytes(&mut ts, 4, &m);
        bytes(&mut ts, 12, b"proto3");
        bytes(&mut set, 1, &ts);
    }
    bytes(&mut file, 4, &root);
    bytes(&mut file, 12, b"proto3");
    bytes(&mut set, 1, &file);
    Ok(set)
}
