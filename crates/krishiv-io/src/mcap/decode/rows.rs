// SPDX-License-Identifier: Apache-2.0
//! The builders of a batch's rows: messages, attachments and metadata.

use super::*;

/// The message rows of a batch.
pub(super) struct MessageRows {
    pub(super) topic: StringBuilder,
    pub(super) channel_id: Int32Builder,
    pub(super) sequence: Int64Builder,
    pub(super) log_time: Int64Builder,
    pub(super) publish_time: Int64Builder,
    pub(super) message_encoding: StringBuilder,
    pub(super) schema_name: StringBuilder,
    pub(super) payload: BinaryBuilder,
    /// Whether `payload` is read at all.
    pub(super) with_payload: bool,
    /// The memory decoding the rows' typed `message` column takes
    /// ([`Typed::message_bytes`]); 0 for an envelope read.
    pub(super) typed: usize,
    /// The most any one row's decoding holds while it reads it
    /// ([`Typed::scratch_bytes`]): the rows are read one at a time.
    pub(super) scratch: usize,
    pub(super) schema_encoding: StringBuilder,
    pub(super) schema_data: BinaryBuilder,
    /// Whether the rows have `schema_encoding` and `schema_data`
    /// (`includeSchema`), and whether the latter is read at all.
    pub(super) include_schema: bool,
    pub(super) with_schema_data: bool,
}

impl MessageRows {
    pub(super) fn new(with_payload: bool, include_schema: bool, with_schema_data: bool) -> Self {
        Self {
            topic: StringBuilder::new(),
            channel_id: Int32Builder::new(),
            sequence: Int64Builder::new(),
            log_time: Int64Builder::new(),
            publish_time: Int64Builder::new(),
            message_encoding: StringBuilder::new(),
            schema_name: StringBuilder::new(),
            payload: BinaryBuilder::new(),
            with_payload,
            typed: 0,
            scratch: 0,
            schema_encoding: StringBuilder::new(),
            schema_data: BinaryBuilder::new(),
            include_schema,
            with_schema_data,
        }
    }

    /// Appends one message (already filtered), whose typed `message` value
    /// takes `typed` bytes to decode ([`typed_bytes`]).
    pub(super) fn push(
        &mut self,
        catalog: &Catalog,
        h: &MessageHeader,
        data: &[u8],
        (typed, scratch): (usize, usize),
    ) -> FormatResult<()> {
        let ch = catalog
            .channels
            .get(&h.channel_id)
            .ok_or_else(|| corrupt(format!("a message on the unknown channel {}", h.channel_id)))?;
        let time = |t: u64, what: &str| i64::try_from(t).map_err(|_| past_2262("message", what, t));
        self.log_time.append_value(time(h.log_time, "log_time")?);
        self.publish_time
            .append_value(time(h.publish_time, "publish_time")?);
        self.topic.append_value(&ch.topic);
        self.channel_id.append_value(i32::from(h.channel_id));
        self.sequence.append_value(i64::from(h.sequence));
        self.message_encoding.append_value(&ch.message_encoding);
        self.schema_name
            .append_option(catalog.schema_of(ch).map(|s| &*s.name));
        if self.include_schema {
            let schema = catalog.schema_of(ch);
            self.schema_encoding
                .append_option(schema.map(|s| &*s.encoding));
            self.schema_data.append_option(
                schema
                    .filter(|_| self.with_schema_data)
                    .map(|s| &s.data[..]),
            );
        }
        if self.with_payload {
            self.payload.append_value(data);
        } else {
            self.payload.append_null();
        }
        self.typed = self.typed.saturating_add(typed);
        self.scratch = self.scratch.max(scratch);
        Ok(())
    }

    /// The memory decoding the rows' typed `message` column takes at most:
    /// the column, and the most one row holds while it is read.
    pub(super) fn typed_need(&self) -> usize {
        self.typed.saturating_add(self.scratch)
    }

    pub(super) fn len(&self) -> usize {
        self.topic.len()
    }

    /// The value bytes held: payloads and the three string columns, so a
    /// batch of small messages on long topics still flushes in time.
    pub(super) fn bytes(&self) -> usize {
        self.payload.values_slice().len()
            + self.topic.values_slice().len()
            + self.message_encoding.values_slice().len()
            + self.schema_name.values_slice().len()
            + self.schema_encoding.values_slice().len()
            + self.schema_data.values_slice().len()
    }

    pub(super) fn finish(&mut self) -> FormatResult<Vec<(&'static str, ArrayRef)>> {
        self.typed = 0;
        self.scratch = 0;
        let mut columns: Vec<(&'static str, ArrayRef)> = vec![
            ("topic", Arc::new(self.topic.finish())),
            ("channel_id", Arc::new(self.channel_id.finish())),
            ("sequence", Arc::new(self.sequence.finish())),
            ("log_time", Arc::new(self.log_time.finish())),
            ("publish_time", Arc::new(self.publish_time.finish())),
            ("message_encoding", Arc::new(self.message_encoding.finish())),
            ("schema_name", Arc::new(self.schema_name.finish())),
            ("payload", Arc::new(self.payload.finish())),
        ];
        if self.include_schema {
            columns.push(("schema_encoding", Arc::new(self.schema_encoding.finish())));
            columns.push(("schema_data", Arc::new(self.schema_data.finish())));
        }
        Ok(columns)
    }
}

/// A map<string, string> builder named as Spark names map fields.
pub(super) fn map_builder() -> MapBuilder<StringBuilder, StringBuilder> {
    map_builder_of(StringBuilder::new(), StringBuilder::new())
}

pub(super) fn map_builder_of(
    keys: StringBuilder,
    values: StringBuilder,
) -> MapBuilder<StringBuilder, StringBuilder> {
    MapBuilder::with_capacity(
        Some(MapFieldNames {
            entry: "entries".to_owned(),
            key: "key".to_owned(),
            value: "value".to_owned(),
        }),
        keys,
        values,
        0,
    )
}

pub(super) fn append_map(
    b: &mut MapBuilder<StringBuilder, StringBuilder>,
    m: &BTreeMap<String, String>,
) -> FormatResult<()> {
    for (k, v) in m {
        b.keys().append_value(k);
        b.values().append_value(v);
    }
    b.append(true)
        .map_err(|e| FormatError::Other(internal(format!("a map column: {e}"))))
}

/// The attachments or metadata rows of a batch.
pub(super) struct RecordRows {
    pub(super) name: StringBuilder,
    pub(super) media_type: StringBuilder,
    pub(super) log_time: Int64Builder,
    pub(super) create_time: Int64Builder,
    pub(super) data: BinaryBuilder,
    pub(super) metadata: MapBuilder<StringBuilder, StringBuilder>,
    /// The key and value bytes appended to `metadata` since the last batch.
    pub(super) meta_bytes: usize,
}

impl RecordRows {
    pub(super) fn new() -> Self {
        Self {
            name: StringBuilder::new(),
            media_type: StringBuilder::new(),
            log_time: Int64Builder::new(),
            create_time: Int64Builder::new(),
            data: BinaryBuilder::new(),
            metadata: map_builder(),
            meta_bytes: 0,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.name.len()
    }

    /// Before an attachment of up to `bytes` bytes of data is pushed into
    /// an empty batch: sizes its data buffer to hold exactly that, so the
    /// copy allocates what was reserved for it ([`McapDecoder::copy`]) and
    /// no more (a growing buffer would double).
    pub(super) fn presize(&mut self, bytes: usize) {
        if self.len() == 0 {
            self.data = BinaryBuilder::with_capacity(1, bytes);
        }
    }

    /// Whether an attachment of `bytes` bytes is pushed into a batch of its
    /// own (the rows so far emitted first): one that does not fit in what
    /// is left of the batch.
    pub(super) fn starts_batch(&self, bytes: usize) -> bool {
        self.len() > 0 && self.bytes().saturating_add(bytes) > BATCH_BYTES
    }

    /// The value bytes held: names, media types, attachment data and
    /// metadata keys and values.
    pub(super) fn bytes(&self) -> usize {
        self.name.values_slice().len()
            + self.media_type.values_slice().len()
            + self.data.values_slice().len()
            + self.meta_bytes
    }

    pub(super) fn push(&mut self, table: Table, record: Record<'_>) -> FormatResult<()> {
        match (table, record) {
            (Table::Attachments, Record::Attachment { header, data, .. }) => {
                let time = |t: u64, what: &str| {
                    i64::try_from(t).map_err(|_| past_2262("attachment", what, t))
                };
                self.name.append_value(&header.name);
                self.media_type.append_value(&header.media_type);
                self.log_time
                    .append_value(time(header.log_time, "log_time")?);
                self.create_time
                    .append_value(time(header.create_time, "create_time")?);
                self.data.append_value(&data);
                Ok(())
            }
            (Table::Metadata, Record::Metadata(m)) => {
                self.name.append_value(&m.name);
                self.meta_bytes += m
                    .metadata
                    .iter()
                    .map(|(k, v)| k.len() + v.len())
                    .sum::<usize>();
                append_map(&mut self.metadata, &m.metadata)
            }
            (_, other) => Err(corrupt(format!(
                "an index that points at a record of opcode {:#04x}",
                other.opcode()
            ))),
        }
    }

    pub(super) fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
        self.meta_bytes = 0;
        vec![
            ("name", Arc::new(self.name.finish())),
            ("media_type", Arc::new(self.media_type.finish())),
            ("log_time", Arc::new(self.log_time.finish())),
            ("create_time", Arc::new(self.create_time.finish())),
            ("data", Arc::new(self.data.finish())),
            ("metadata", Arc::new(self.metadata.finish())),
        ]
    }
}
