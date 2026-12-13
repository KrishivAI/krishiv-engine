// SPDX-License-Identifier: Apache-2.0
//! The XML encoder: a declaration, the root element and each row as one
//! indented `rowTag` element.

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::{RecordBatch, StructArray};
use bytes::Bytes;

use super::env::env;
use super::options::XmlOptions;
use crate::error::{FormatError, FormatResult};
use crate::format::{Encoder, WrittenFile};
use crate::options::FormatOptions;
use crate::stats::{FileStatistics, Precision};
use crate::xml::XmlWriter;

const DECLARATION: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>";

pub(crate) struct XmlEncoder {
    writer: XmlWriter,
    root: String,
    declaration: Option<String>,
    out: Vec<u8>,
    taken: u64,
    started: bool,
}

impl XmlEncoder {
    pub(crate) fn new(o: &FormatOptions) -> FormatResult<Self> {
        let opts = XmlOptions::new(o)?;
        let writer = XmlWriter::new("to_xml", &opts.pairs, &env(o)?).map_err(FormatError::Other)?;
        let declaration = match o.str("declaration") {
            None => Some(DECLARATION.to_owned()),
            Some("") => None,
            Some(d) => Some(format!("<?xml {d}?>")),
        };
        Ok(Self {
            writer,
            root: opts.root_tag,
            declaration,
            out: Vec::new(),
            taken: 0,
            started: false,
        })
    }

    fn start(&mut self) {
        if self.started {
            return;
        }
        self.started = true;
        if let Some(d) = &self.declaration {
            self.out.extend_from_slice(d.as_bytes());
            self.out.push(b'\n');
        }
        self.out
            .extend_from_slice(format!("<{}>", self.root).as_bytes());
    }
}

impl Encoder for XmlEncoder {
    fn write(&mut self, batch: &RecordBatch) -> FormatResult<()> {
        self.start();
        let rows = StructArray::from(batch.clone());
        let docs = self.writer.write(&rows).map_err(FormatError::Other)?;
        let docs = docs.as_string::<i32>();
        for i in 0..docs.len() {
            if docs.is_null(i) {
                continue;
            }
            for line in docs.value(i).trim_end_matches('\n').split('\n') {
                self.out.extend_from_slice(b"\n    ");
                self.out.extend_from_slice(line.as_bytes());
            }
        }
        Ok(())
    }

    fn take_bytes(&mut self) -> Option<Bytes> {
        let out = std::mem::take(&mut self.out);
        self.taken += out.len() as u64;
        (!out.is_empty()).then(|| Bytes::from(out))
    }

    fn finish(mut self: Box<Self>) -> FormatResult<WrittenFile> {
        self.start();
        self.out
            .extend_from_slice(format!("\n</{}>", self.root).as_bytes());
        let size = self.taken + self.out.len() as u64;
        Ok(WrittenFile::new(
            Bytes::from(self.out),
            FileStatistics {
                bytes: Precision::Exact(size),
                ..FileStatistics::default()
            },
        ))
    }

    fn buffered_bytes(&self) -> usize {
        self.out.capacity()
    }

    fn written_bytes(&self) -> u64 {
        self.taken + self.out.len() as u64
    }
}
