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
use crate::text::Charset;
use crate::xml::{XmlWriter, escape};

pub(crate) struct XmlEncoder {
    writer: XmlWriter,
    /// The root element's start and end tags.
    root_start: String,
    root_end: String,
    declaration: Option<String>,
    charset: Charset,
    /// Whether rows are separated by a line break of their own (no indent).
    flat: bool,
    out: Vec<u8>,
    taken: u64,
    started: bool,
}

impl XmlEncoder {
    pub(crate) fn new(o: &FormatOptions) -> FormatResult<Self> {
        let opts = XmlOptions::new(o, true)?;
        let charset = crate::text::file_charset(o, "XML").map_err(FormatError::Other)?;
        if !charset.ascii_compatible() {
            return Err(FormatError::Other(crate::error::unsupported(
                "writing an XML file in a UTF-16 or UTF-32 charset",
            )));
        }
        let max = match charset {
            Charset::Latin1 => '\u{FF}',
            Charset::Ascii => '\u{7F}',
            _ => char::MAX,
        };
        let writer = XmlWriter::new("to_xml", &opts.write_pairs(), &env(o)?)
            .map_err(FormatError::Other)?
            .up_to(max);
        // Spark's declaration names UTF-8 whatever the file's charset is.
        let declaration = match o.str("declaration") {
            None => Some(r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>"#.to_owned()),
            Some("") => None,
            Some(d) => Some(format!("<?xml {d}?>")),
        };
        let mut root_start = format!("<{}", opts.root_tag);
        // Spark meets these in the write task, so they are its write failure.
        let failed =
            |e: krishiv_common::error::KrishivError| FormatError::WriteFailed(e.to_string());
        writer.check_name(&opts.root_tag).map_err(failed)?;
        for (k, v) in &opts.root_attributes {
            writer.check_name(k).map_err(failed)?;
            let v = escape(v, true, max).map_err(failed)?;
            root_start.push_str(&format!(" {k}=\"{v}\""));
        }
        root_start.push('>');
        Ok(Self {
            flat: !writer.indented(),
            writer,
            root_start,
            root_end: format!("</{}>", opts.root_tag),
            declaration,
            charset,
            out: Vec::new(),
            taken: 0,
            started: false,
        })
    }

    fn put(&mut self, text: &str) {
        self.charset.encode(text, &mut self.out);
    }

    /// The declaration and the root element's start, once, before the first row.
    fn start(&mut self) {
        if self.started {
            return;
        }
        self.started = true;
        if let Some(d) = self.declaration.clone() {
            self.put(&d);
            self.put("\n");
        }
        let start = self.root_start.clone();
        self.put(&start);
    }
}

impl Encoder for XmlEncoder {
    fn write(&mut self, batch: &RecordBatch) -> FormatResult<()> {
        let rows = StructArray::from(batch.clone());
        // Each row is written one level down, with its own line break and
        // indent, so a value that holds a line break is left as it is.
        let docs = self
            .writer
            .write_at(&rows, 1)
            .map_err(|e| FormatError::WriteFailed(e.to_string()))?;
        let docs = docs.as_string::<i32>();
        for i in 0..docs.len() {
            if docs.is_null(i) {
                continue;
            }
            self.start();
            if self.flat {
                self.put("\n");
            }
            self.put(docs.value(i));
        }
        Ok(())
    }

    fn take_bytes(&mut self) -> Option<Bytes> {
        let out = std::mem::take(&mut self.out);
        self.taken += out.len() as u64;
        (!out.is_empty()).then(|| Bytes::from(out))
    }

    fn finish(mut self: Box<Self>) -> FormatResult<WrittenFile> {
        // A file with no row is empty, as Spark's part file is.
        if self.started {
            let end = format!("\n{}", self.root_end);
            self.put(&end);
        }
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
