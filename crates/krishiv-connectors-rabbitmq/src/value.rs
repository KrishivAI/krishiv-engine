// SPDX-License-Identifier: Apache-2.0
//! A header's value, of AMQP 0.9.1 and of AMQP 1.0.

use bytes::Bytes;

/// A value of a header or a property.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Unsigned(u64),
    Double(f64),
    /// Text or bytes: the two protocols do not tell them apart in the same way.
    Bytes(Bytes),
    List(Vec<Value>),
    /// In the order of the message.
    Map(Vec<(Value, Value)>),
}

impl Value {
    pub(crate) fn text(text: &str) -> Self {
        Self::Bytes(Bytes::copy_from_slice(text.as_bytes()))
    }

    /// About how many bytes the value takes in memory.
    pub(crate) fn held(&self) -> usize {
        size_of::<Self>()
            + match self {
                Self::Null | Self::Bool(_) | Self::Int(_) | Self::Unsigned(_) | Self::Double(_) => {
                    0
                }
                Self::Bytes(v) => v.len(),
                Self::List(items) => items.iter().map(Self::held).sum(),
                Self::Map(entries) => entries.iter().map(|(k, v)| k.held() + v.held()).sum(),
            }
    }

    /// The bytes of the value in a row: text and bytes as they are, a number or a truth value as text, a list or a table
    /// as JSON. None for no value.
    pub(crate) fn into_bytes(self) -> Option<Bytes> {
        match self {
            Self::Null => None,
            Self::Bytes(bytes) => Some(bytes),
            other => Some(Bytes::from(other.json().to_string())),
        }
    }

    fn json(&self) -> serde_json::Value {
        match self {
            Self::Null => serde_json::Value::Null,
            Self::Bool(v) => (*v).into(),
            Self::Int(v) => (*v).into(),
            Self::Unsigned(v) => (*v).into(),
            Self::Double(v) => (*v).into(),
            Self::Bytes(v) => String::from_utf8_lossy(v).into(),
            Self::List(items) => items.iter().map(Self::json).collect(),
            Self::Map(entries) => {
                let entry = |(key, value): &(Self, Self)| (key.key(), value.json());
                serde_json::Value::Object(entries.iter().map(entry).collect())
            }
        }
    }

    /// The value as the name of a header.
    pub(crate) fn key(&self) -> String {
        match self {
            Self::Bytes(v) => String::from_utf8_lossy(v).into_owned(),
            other => other.json().to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_in_a_row() {
        let bytes = |value: Value| value.into_bytes().map(|b| b.to_vec());
        assert_eq!(bytes(Value::Null), None);
        assert_eq!(bytes(Value::text("ä")), Some("ä".as_bytes().to_vec()));
        assert_eq!(
            bytes(Value::Bytes(Bytes::from_static(&[0xff, 0]))),
            Some(vec![0xff, 0])
        );
        assert_eq!(bytes(Value::Int(-7)), Some(b"-7".to_vec()));
        assert_eq!(bytes(Value::Bool(true)), Some(b"true".to_vec()));
        let death = Value::List(vec![Value::Map(vec![
            (Value::text("count"), Value::Int(2)),
            (Value::text("queue"), Value::text("q")),
        ])]);
        assert_eq!(bytes(death), Some(br#"[{"count":2,"queue":"q"}]"#.to_vec()));
    }
}
