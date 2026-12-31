// SPDX-License-Identifier: Apache-2.0
//! The TypeScript guest: removes the types of one function (no type checking) and keeps the user's line numbers.
//!
//! Text in, text out. The input is the wrapped source of `crates/krishiv-ext-js/src/source.rs`: a header line, the
//! user's body, a last line. The output's first line is the line table (for each line of the JavaScript, the line of
//! the body, separated by commas); the JavaScript follows.

use std::{path::Path, sync::Arc};

use arrow_array::{StringArray, cast::AsArray};
use arrow_buffer::Buffer;
use krishiv_guest_abi::{Guest, Result, read, write};
use oxc_allocator::Allocator;
use oxc_codegen::{Codegen, CodegenOptions};
use oxc_diagnostics::Diagnostics;
use oxc_parser::Parser;
use oxc_semantic::SemanticBuilder;
use oxc_span::SourceType;
use oxc_transformer::{HelperLoaderMode, TransformOptions, Transformer};

/// The module: `call` strips each row of one text column.
#[derive(Debug, Default)]
pub struct TypeScript;

impl Guest for TypeScript {
    fn init(&mut self, _: &[u8]) -> Result<()> {
        Ok(())
    }

    fn call(&mut self, input: Buffer) -> Result<Vec<u8>> {
        let batch = read(input)?;
        let [column] = batch.columns() else {
            return Err("the input needs one column".to_owned());
        };
        let sources = column
            .as_string_opt::<i32>()
            .ok_or("the input is not text")?;
        let out = sources
            .iter()
            .map(|s| s.map(strip).transpose())
            .collect::<Result<StringArray>>()?;
        let field = arrow_array::RecordBatch::try_from_iter([("result", Arc::new(out) as _)])
            .map_err(krishiv_guest_abi::arrow)?;
        write(&field.schema().fields()[0], Arc::clone(field.column(0)))
    }
}

#[cfg(target_arch = "wasm32")]
krishiv_guest_abi::export!(TypeScript);

/// Removes the types from a wrapped function: the line table, a newline, the JavaScript.
///
/// # Errors
/// For a syntax error, with the line and column in the body.
pub fn strip(source: &str) -> Result<String> {
    let path = Path::new("function.ts");
    let allocator = Allocator::default();
    let parsed = Parser::new(&allocator, source, SourceType::ts().with_script(true)).parse();
    check(source, &parsed.diagnostics)?;
    let mut program = parsed.program;
    let semantic = SemanticBuilder::new_compiler()
        .with_enum_eval(true)
        .build(&program);
    check(source, &semantic.diagnostics)?;
    let mut options = TransformOptions::default();
    options.helper_loader.mode = HelperLoaderMode::External;
    let transformed = Transformer::new(&allocator, path, &options)
        .build_with_scoping(semantic.semantic.into_scoping(), &mut program);
    check(source, &transformed.diagnostics)?;
    let printed = Codegen::new()
        .with_options(CodegenOptions {
            source_map_path: Some(path.to_path_buf()),
            ..CodegenOptions::default()
        })
        .build(&program);
    let map = printed.map.ok_or("no source map was made")?;

    let last = body_lines(source);
    // 0 = no token on this line: it belongs to the line before it.
    let mut lines = vec![0; printed.code.lines().count()];
    for token in map.get_tokens() {
        if let Some(line @ 0) = lines.get_mut(token.get_dst_line() as usize) {
            // The header is line 0, so the 0-based line of the source is the 1-based line of the body.
            *line = token.get_src_line().clamp(1, last);
        }
    }
    let mut before = 1;
    let table: Vec<String> = lines
        .into_iter()
        .map(|line| {
            before = if line == 0 { before } else { line };
            before.to_string()
        })
        .collect();
    Ok(format!("{}\n{}", table.join(","), printed.code))
}

fn body_lines(source: &str) -> u32 {
    let newlines = source.bytes().filter(|b| *b == b'\n').count();
    u32::try_from(newlines).unwrap_or(u32::MAX).max(2) - 1
}

/// The first error, as `SyntaxError: ... (line 3, column 5)`.
fn check(source: &str, diagnostics: &Diagnostics) -> Result<()> {
    let Some(error) = diagnostics.errors().next() else {
        return Ok(());
    };
    let mut text = format!("SyntaxError: {}", error.message);
    if let Some(before) = error
        .labels
        .first()
        .and_then(|l| source.get(..l.offset() as usize))
    {
        let line = before.bytes().filter(|b| *b == b'\n').count();
        let last = body_lines(source) as usize;
        if (1..=last).contains(&line) {
            let start = before.rfind('\n').map_or(0, |i| i + 1);
            let column = before[start..].chars().count() + 1;
            text.push_str(&format!(" (line {line}, column {column})"));
        } else {
            text.push_str(&format!(" (line {})", line.clamp(1, last)));
        }
    }
    Err(text)
}
