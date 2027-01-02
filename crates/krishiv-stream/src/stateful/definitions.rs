// SPDX-License-Identifier: Apache-2.0
//! The state variables a stateful processor defined, kept in its own state: a restart checks the definitions of
//! `init` against them, and knows the variables that `init` no longer names.
//!
//! They are in the first key group of the task that wrote them. A task that takes over the groups of several finds
//! them all; one that takes over a later part of a task's groups does not, so a rescale to more tasks (which no
//! query with state does yet) has to bring them along. A definition is
//! `[version 0x01][kind][TTL in milliseconds, i64 BE][length of the value schema, u32 BE][value schema][key schema]`,
//! each schema as the Arrow IPC stream of no batches; only a map has a key schema. The TTL is the one
//! the variable was first written with, 0 for none: a restart may change its length, but not add or remove it.
//!
//! Next to them are the modes of `transformWithState`, `[version 0x01][time mode][output mode]`, which a restart may
//! not change. Every checkpoint of `transformWithState` has them where its tasks' groups begin. One without them is of
//! a build before the release of 0.4.0, whose timers are in another order, so it is refused.

use std::ops::Range;

use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Fields, SchemaRef};
use bytes::Bytes;
use krishiv_common::error::{
    StateStoreInvalidConfigAfterRestart, StateStoreInvalidVariableTypeChange,
    StateStoreKeySchemaNotCompatible, StateStoreValueSchemaNotCompatible,
};
use krishiv_exec::Result;
use krishiv_plan::analyzer::OutputMode;
use krishiv_state::KeyGroup;

use super::layout::{corrupt, internal, prefix_end};
use super::overlay::PAGE_ROWS;
use super::server::{KeyedStateServer, VariableDefinition, VariableKind};
use super::{ProcessorKind, TimeMode};

/// The version of a stored definition.
const DEFINITION_V1: u8 = 0x01;
/// The TTL of a variable whose values do not expire.
const NO_TTL: i64 = 0;
/// The version of the stored modes.
const MODES_V1: u8 = 0x01;

/// The modes of a `transformWithState` that its state depends on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Modes {
    time: TimeMode,
    output: OutputMode,
}

impl Modes {
    fn encode(self) -> Bytes {
        let time = match self.time {
            TimeMode::None => 1,
            TimeMode::ProcessingTime => 2,
            TimeMode::EventTime => 3,
        };
        let output = match self.output {
            OutputMode::Append => 1,
            OutputMode::Update => 2,
            OutputMode::Complete => 3,
        };
        Bytes::copy_from_slice(&[MODES_V1, time, output])
    }

    fn decode(stored: &[u8]) -> Result<Self> {
        let time = match stored {
            [MODES_V1, 1, _] => TimeMode::None,
            [MODES_V1, 2, _] => TimeMode::ProcessingTime,
            [MODES_V1, 3, _] => TimeMode::EventTime,
            _ => {
                return Err(corrupt(
                    "the stored modes are damaged or of a later version",
                ));
            }
        };
        let output = match stored {
            [_, _, 1] => OutputMode::Append,
            [_, _, 2] => OutputMode::Update,
            [_, _, 3] => OutputMode::Complete,
            _ => return Err(corrupt("the stored output mode is not known")),
        };
        Ok(Self { time, output })
    }

    /// Spark's `TransformWithStateOperatorProperties.validateOperatorProperties`: the time mode first.
    fn check_restart(self, new: Self) -> Result<()> {
        let (config, old, new) = if self.time != new.time {
            ("timeMode", self.time.spark_name(), new.time.spark_name())
        } else if self.output != new.output {
            let name = |mode| match mode {
                OutputMode::Append => "Append",
                OutputMode::Update => "Update",
                OutputMode::Complete => "Complete",
            };
            ("outputMode", name(self.output), name(new.output))
        } else {
            return Ok(());
        };
        Err(StateStoreInvalidConfigAfterRestart {
            config_name: config.to_owned(),
            old_config: old.to_owned(),
            new_config: new.to_owned(),
        }
        .into())
    }
}

/// Whether values written as `stored` can be read as `new`: Spark's `equalsIgnoreNameAndCompatibleNullability`. Names
/// do not count at any level; what may have been stored as null must still be nullable.
fn fields_fit(stored: &Fields, new: &Fields) -> bool {
    stored.len() == new.len()
        && stored
            .iter()
            .zip(new)
            .all(|(old, new)| field_fits(old, new))
}

fn field_fits(stored: &Field, new: &Field) -> bool {
    (stored.is_nullable() || !new.is_nullable()) && type_fits(stored.data_type(), new.data_type())
}

fn type_fits(stored: &DataType, new: &DataType) -> bool {
    match (stored, new) {
        (DataType::Struct(old), DataType::Struct(new)) => fields_fit(old, new),
        (DataType::List(old), DataType::List(new))
        | (DataType::LargeList(old), DataType::LargeList(new))
        | (DataType::Map(old, _), DataType::Map(new, _)) => field_fits(old, new),
        (old, new) => old == new,
    }
}

/// The schema of the values of `variable`. An expiry time is part of it, as in Spark's state schema.
fn describe_value(variable: &VariableDefinition) -> String {
    let value = describe(Some(&variable.value_schema));
    if variable.ttl_ms.is_some() {
        format!("value: Struct({value}), ttlExpirationMs: Int64")
    } else {
        value
    }
}

fn describe(schema: Option<&SchemaRef>) -> String {
    let fields = schema.iter().flat_map(|schema| schema.fields());
    let fields = fields.map(|field| {
        let null = if field.is_nullable() { "" } else { " NOT NULL" };
        format!("{}: {}{null}", field.name(), field.data_type())
    });
    fields.collect::<Vec<_>>().join(", ")
}

/// Refuses the state variable `new` when the state of the same name was written as `stored`, in the order of Spark's
/// checks: the key, the value, the kind. A map and a value or list differ in their keys.
///
/// # Errors
/// `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`, `STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE` or
/// `STATE_STORE_INVALID_VARIABLE_TYPE_CHANGE`.
pub(super) fn check_restart(stored: &VariableDefinition, new: &VariableDefinition) -> Result<()> {
    let keys_fit = match (&stored.key_schema, &new.key_schema) {
        (Some(old), Some(new)) => fields_fit(old.fields(), new.fields()),
        (None, None) => true,
        _ => false,
    };
    if !keys_fit {
        return Err(StateStoreKeySchemaNotCompatible {
            stored_key_schema: describe(stored.key_schema.as_ref()),
            new_key_schema: describe(new.key_schema.as_ref()),
        }
        .into());
    }
    // Another length of the TTL is no other schema: values keep the expiry time they were written with.
    if stored.ttl_ms.is_some() != new.ttl_ms.is_some()
        || !fields_fit(stored.value_schema.fields(), new.value_schema.fields())
    {
        return Err(StateStoreValueSchemaNotCompatible {
            stored_value_schema: describe_value(stored),
            new_value_schema: describe_value(new),
        }
        .into());
    }
    if stored.kind != new.kind {
        let name = |kind| match kind {
            VariableKind::Value => "ValueState",
            VariableKind::List => "ListState",
            VariableKind::Map => "MapState",
        };
        return Err(StateStoreInvalidVariableTypeChange {
            state_var_name: new.name.clone(),
            new_type: name(new.kind).to_owned(),
            old_type: name(stored.kind).to_owned(),
        }
        .into());
    }
    Ok(())
}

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
    out.extend_from_slice(&definition.ttl_ms.unwrap_or(NO_TTL).to_be_bytes());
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
    let (&[version, kind], rest) = stored.split_first_chunk().ok_or_else(wrong)?;
    if version != DEFINITION_V1 {
        return Err(corrupt(format!(
            "version {version} of a state variable's definition is not known"
        )));
    }
    let (&ttl, rest) = rest.split_first_chunk().ok_or_else(wrong)?;
    let ttl_ms = match i64::from_be_bytes(ttl) {
        NO_TTL => None,
        ms if ms > 0 => Some(ms),
        _ => return Err(wrong()),
    };
    let (&len, rest) = rest.split_first_chunk().ok_or_else(wrong)?;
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
        ttl_ms,
    })
}

impl KeyedStateServer {
    /// Reads the definitions and modes of the restored state, which the tasks of the key group ranges `written` left.
    pub(super) async fn load_definitions(
        &mut self,
        written: impl Iterator<Item = &Range<u32>>,
    ) -> Result<()> {
        for group in written.map(|groups| groups.start) {
            if !self.groups.contains(&group) {
                continue;
            }
            let group = KeyGroup::new(group).ok_or_else(|| internal("no such key group"))?;
            if let Some(stored) = self.store.get(&self.layout.modes(group)?).await? {
                let modes = Modes::decode(&stored)?;
                if self.restored_modes.is_some_and(|known| known != modes) {
                    return Err(corrupt("two tasks stored different modes"));
                }
                self.restored_modes = Some(modes);
            } else if matches!(self.kind, ProcessorKind::TransformWithState(_)) {
                return Err(corrupt(
                    "the checkpoint was written by a development build before 0.4.0, which kept the timers of \
                     transformWithState in another order; start the query with a new checkpoint location",
                ));
            }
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

    /// Refuses other modes than the restored state's, and stores those of a new state.
    ///
    /// # Errors
    /// `STATE_STORE_INVALID_CONFIG_AFTER_RESTART`.
    pub(super) fn check_modes(&mut self, output: OutputMode) -> Result<()> {
        let ProcessorKind::TransformWithState(time) = self.kind else {
            return Ok(());
        };
        let modes = Modes { time, output };
        if let Some(stored) = self.restored_modes {
            return stored.check_restart(modes);
        }
        let group =
            KeyGroup::new(self.groups.start).ok_or_else(|| internal("no such key group"))?;
        self.store.put(self.layout.modes(group)?, modes.encode())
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
            ttl_ms: None,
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
    fn modes_read_back_and_damaged_ones_are_refused() {
        for time in [
            TimeMode::None,
            TimeMode::ProcessingTime,
            TimeMode::EventTime,
        ] {
            for output in [OutputMode::Append, OutputMode::Update, OutputMode::Complete] {
                let modes = Modes { time, output };
                assert_eq!(Modes::decode(&modes.encode()).unwrap(), modes);
            }
        }
        for stored in [
            &[][..],
            &[1, 1],
            &[2, 1, 1],
            &[1, 4, 1],
            &[1, 1, 0],
            &[1, 1, 1, 1],
        ] {
            assert!(Modes::decode(stored).is_err(), "{stored:?}");
        }
    }

    #[test]
    fn names_do_not_count_and_nulls_must_stay_readable_at_every_level() {
        let nested = |name: &str, inner_nullable| {
            let item = Arc::new(Field::new(name, DataType::Int64, inner_nullable));
            let list = Field::new(name, DataType::List(item), true);
            Fields::from(vec![Field::new(
                name,
                DataType::Struct(vec![list].into()),
                true,
            )])
        };
        assert!(fields_fit(&nested("a", true), &nested("b", true)));
        assert!(fields_fit(&nested("a", true), &nested("a", false)));
        assert!(!fields_fit(&nested("a", false), &nested("a", true)));
    }

    #[test]
    fn a_time_to_live_is_stored_and_may_change_only_its_length() {
        let plain = definition(VariableKind::Value);
        let with = |ttl_ms| VariableDefinition {
            ttl_ms: Some(ttl_ms),
            ..plain.clone()
        };
        let stored = encode(&with(1_500)).unwrap();
        assert_eq!(decode("v".to_owned(), &stored).unwrap(), with(1_500));
        assert!(check_restart(&with(1_500), &with(9)).is_ok());
        for (old, new) in [(plain.clone(), with(9)), (with(9), plain.clone())] {
            let error = check_restart(&old, &new).unwrap_err().to_string();
            assert!(
                error.contains("STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE")
                    && error.contains("ttlExpirationMs: Int64"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_damaged_or_newer_definition_is_refused() {
        let stored = encode(&definition(VariableKind::Map)).unwrap();
        for len in 0..stored.len().min(40) {
            assert!(decode("v".to_owned(), &stored[..len]).is_err(), "{len}");
        }
        for (at, byte) in [(0, 2), (1, 1), (1, 9), (2, 0x80)] {
            let mut other = stored.to_vec();
            other[at] = byte;
            assert!(decode("v".to_owned(), &other).is_err(), "byte {at}");
        }
    }
}
