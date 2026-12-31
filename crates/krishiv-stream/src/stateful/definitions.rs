// SPDX-License-Identifier: Apache-2.0
//! The state variables a stateful processor defined, kept in its own state: a restart checks the definitions of
//! `init` against them, and knows the variables that `init` no longer names.
//!
//! They are in the first key group of the task that wrote them. A task that takes over the groups of several finds
//! them all; one that takes over a later part of a task's groups does not, so a rescale to more tasks (which no
//! query with state does yet) has to bring them along. A definition is `[version 0x01][kind][length of the value schema, u32 BE][value schema][key schema]`, each schema as the
//! Arrow IPC stream of no batches; only a map has a key schema.

use std::ops::Range;

use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use krishiv_exec::Result;
use krishiv_state::KeyGroup;

use super::layout::{corrupt, internal, prefix_end};
use super::overlay::PAGE_ROWS;
use super::server::{KeyedStateServer, VariableDefinition, VariableKind};

/// The version of a stored definition.
const DEFINITION_V1: u8 = 0x01;

fn schema_bytes(schema: &SchemaRef) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    StreamWriter::try_new(&mut out, schema)
        .and_then(|mut writer| writer.finish())
        .map_err(|e| internal(format!("a state schema cannot be written: {e}")))?;
    Ok(out)
}

fn read_schema(bytes: &[u8]) -> Result<SchemaRef> {
    StreamReader::try_new(bytes, None)
        .map(|reader| reader.schema())
        .map_err(|e| corrupt(format!("the stored schema of a state variable: {e}")))
}

/// The stored form of `definition`, without its name.
pub(super) fn encode(definition: &VariableDefinition) -> Result<Bytes> {
    let value = schema_bytes(&definition.value_schema)?;
    let len = u32::try_from(value.len())
        .map_err(|_| internal("the schema of a state variable is too large"))?;
    let kind = match definition.kind {
        VariableKind::Value => 1,
        VariableKind::List => 2,
        VariableKind::Map => 3,
    };
    let mut out = vec![DEFINITION_V1, kind];
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&value);
    if let Some(key) = &definition.key_schema {
        out.extend_from_slice(&schema_bytes(key)?);
    }
    Ok(out.into())
}

/// The definition of `name` from its stored form.
pub(super) fn decode(name: String, stored: &[u8]) -> Result<VariableDefinition> {
    let wrong = || corrupt("the stored definition of a state variable is damaged");
    let (head, rest) = stored.split_first_chunk::<6>().ok_or_else(wrong)?;
    let [version, kind, len @ ..] = *head;
    if version != DEFINITION_V1 {
        return Err(corrupt(format!(
            "version {version} of a state variable's definition is not known"
        )));
    }
    let len = usize::try_from(u32::from_be_bytes(len)).map_err(|_| wrong())?;
    let (value, key) = rest.split_at_checked(len).ok_or_else(wrong)?;
    let kind = match kind {
        1 => VariableKind::Value,
        2 => VariableKind::List,
        3 => VariableKind::Map,
        _ => return Err(wrong()),
    };
    if key.is_empty() == (kind == VariableKind::Map) {
        return Err(wrong());
    }
    Ok(VariableDefinition {
        name,
        kind,
        key_schema: (!key.is_empty()).then(|| read_schema(key)).transpose()?,
        value_schema: read_schema(value)?,
    })
}

impl KeyedStateServer {
    /// Reads the definitions of the restored state, which the tasks of the key group ranges `written` left.
    pub(super) async fn load_definitions(
        &mut self,
        written: impl Iterator<Item = &Range<u32>>,
    ) -> Result<()> {
        for group in written.map(|groups| groups.start) {
            if !self.groups.contains(&group) {
                continue;
            }
            let group = KeyGroup::new(group).ok_or_else(|| internal("no such key group"))?;
            let prefix = self.layout.definitions(group)?;
            let to = prefix_end(&prefix)?;
            let names_at = prefix.len();
            let mut from = Some(prefix);
            while let Some(start) = from {
                let page = self.store.scan(&start, &to, PAGE_ROWS).await?;
                for (key, stored) in page.entries {
                    let name = key
                        .get(names_at..)
                        .and_then(|n| std::str::from_utf8(n).ok());
                    let name = name.ok_or_else(|| corrupt("the name of a state variable"))?;
                    let stored = decode(name.to_owned(), &stored)?;
                    match self.restored.iter().find(|known| known.name == stored.name) {
                        None => self.restored.push(stored),
                        Some(known) if *known == stored => {}
                        Some(_) => {
                            return Err(corrupt(format!(
                                "two tasks defined the state variable {} differently",
                                stored.name
                            )));
                        }
                    }
                }
                from = page.next;
            }
        }
        Ok(())
    }

    /// Stores the definition of a new variable, or with `None` forgets the one of `name`.
    pub(super) fn store_definition(
        &mut self,
        name: &str,
        definition: Option<&VariableDefinition>,
    ) -> Result<()> {
        let stored = definition.map(encode).transpose()?;
        let group =
            KeyGroup::new(self.groups.start).ok_or_else(|| internal("no such key group"))?;
        let key = self.layout.definition(group, name)?;
        match stored {
            Some(stored) => self.store.put(key, stored),
            None => self.store.delete(key),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    fn definition(kind: VariableKind) -> VariableDefinition {
        let schema = |name: &str, nullable| {
            let item = Field::new("item", DataType::Utf8, true);
            Arc::new(Schema::new(vec![
                Field::new(name, DataType::List(Arc::new(item)), nullable),
                Field::new("d", DataType::Decimal128(20, 2), true),
            ]))
        };
        VariableDefinition {
            name: "v".to_owned(),
            kind,
            key_schema: (kind == VariableKind::Map).then(|| schema("k", false)),
            value_schema: schema("value", true),
        }
    }

    #[test]
    fn a_definition_reads_back_as_it_was() {
        for kind in [VariableKind::Value, VariableKind::List, VariableKind::Map] {
            let own = definition(kind);
            let stored = encode(&own).unwrap();
            assert_eq!(stored[0], DEFINITION_V1);
            assert_eq!(decode("v".to_owned(), &stored).unwrap(), own);
        }
    }

    #[test]
    fn a_damaged_or_newer_definition_is_refused() {
        let stored = encode(&definition(VariableKind::Map)).unwrap();
        for len in 0..stored.len().min(40) {
            assert!(decode("v".to_owned(), &stored[..len]).is_err(), "{len}");
        }
        for (at, byte) in [(0, 2), (1, 1), (1, 9)] {
            let mut other = stored.to_vec();
            other[at] = byte;
            assert!(decode("v".to_owned(), &other).is_err(), "byte {at}");
        }
    }
}
