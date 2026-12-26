// SPDX-License-Identifier: Apache-2.0
//! The setup payload of the JavaScript module (`guest/javascript/src/lib.rs` reads it).

use std::collections::HashMap;

use arrow_ipc::writer::StreamWriter;
use arrow_schema::{ArrowError, Field, Schema};
use krishiv_common::error::KrishivError;
use krishiv_functions::scalar::failed_execute;
use krishiv_types::DataType;

use crate::types::carrier;

/// Schema metadata key of the source.
const SOURCE_KEY: &str = "krishiv.js.source";
/// Schema metadata key of the line table.
const LINES_KEY: &str = "krishiv.js.lines";

/// A function in plain JavaScript, ready for the module.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Script {
    source: String,
    lines: Option<String>,
}

impl Script {
    /// A function that was written in JavaScript: the result of [`wrap`](crate::wrap).
    #[must_use]
    pub const fn from_javascript(source: String) -> Self {
        Self {
            source,
            lines: None,
        }
    }

    /// The answer of the TypeScript module: a line with the user's line for each line of the JavaScript, then the
    /// JavaScript.
    ///
    /// # Errors
    /// `FAILED_EXECUTE_UDF` for an answer without a line table.
    pub fn from_stripped(name: &str, answer: &str) -> Result<Self, KrishivError> {
        let (lines, source) = answer
            .split_once('\n')
            .ok_or_else(|| failed(name, "the TypeScript module gave no line table"))?;
        Ok(Self {
            source: source.to_owned(),
            lines: Some(lines.to_owned()),
        })
    }

    /// The payload for a function `name` that returns `result`: an Arrow IPC stream without batches, whose schema is
    /// the result column and carries the source.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a result type without a JavaScript form.
    pub fn payload(&self, name: &str, result: &DataType) -> Result<Vec<u8>, KrishivError> {
        let mut metadata = HashMap::from([(SOURCE_KEY.to_owned(), self.source.clone())]);
        if let Some(lines) = &self.lines {
            metadata.insert(LINES_KEY.to_owned(), lines.clone());
        }
        let field = Field::new("result", carrier(result)?, true);
        let schema = Schema::new_with_metadata(vec![field], metadata);
        stream(&schema).map_err(|e| failed(name, &e.to_string()))
    }
}

fn stream(schema: &Schema) -> Result<Vec<u8>, ArrowError> {
    StreamWriter::try_new(Vec::new(), schema)?.into_inner()
}

fn failed(name: &str, reason: &str) -> KrishivError {
    failed_execute(name, "", "", reason)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use arrow_ipc::reader::StreamReader;
    use arrow_schema::DataType as ArrowType;

    use super::*;

    fn schema(payload: Vec<u8>) -> Schema {
        let reader = StreamReader::try_new(Cursor::new(payload), None).unwrap();
        reader.schema().as_ref().clone()
    }

    #[test]
    fn a_javascript_payload_has_the_source_and_the_result_type() {
        let source = crate::wrap(&["s"], "return s").unwrap();
        let script = Script::from_javascript(source.clone());
        let schema = schema(script.payload("f", &DataType::String).unwrap());
        assert_eq!(schema.field(0).data_type(), &ArrowType::Utf8);
        assert_eq!(schema.metadata().get(SOURCE_KEY), Some(&source));
        assert_eq!(schema.metadata().get(LINES_KEY), None);
    }

    #[test]
    fn a_typescript_payload_has_the_line_table_too() {
        let script = Script::from_stripped("f", "1,1,3\n(function(){\nreturn 1;\n})").unwrap();
        let schema = schema(script.payload("f", &DataType::Long).unwrap());
        assert_eq!(schema.metadata()[LINES_KEY], "1,1,3");
        assert_eq!(schema.metadata()[SOURCE_KEY], "(function(){\nreturn 1;\n})");
    }

    #[test]
    fn an_answer_without_lines_is_an_error() {
        let e = Script::from_stripped("f", "x").unwrap_err();
        assert!(e.message().contains("line table"), "{e}");
    }
}
