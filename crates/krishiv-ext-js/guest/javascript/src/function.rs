// SPDX-License-Identifier: Apache-2.0
//! Compiles one function and calls it for each row; turns JavaScript failures into text with the user's line.

use std::{io::Cursor, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamReader;
use arrow_schema::FieldRef;
use krishiv_guest_abi::{Result, arrow, read, write};
use rquickjs::{
    CatchResultExt, CaughtError, Context, Ctx, Function, Object, Persistent, Runtime, Value,
    context::EvalOptions, function::Args,
};

use crate::{
    FILE, LINES_KEY, SOURCE_KEY,
    from_js::{self, Failure},
    to_js,
};

/// Memory for JavaScript values. The rest of the instance's 128 MiB holds the batch, the result and QuickJS itself.
const MEMORY: usize = 80 << 20;
/// Stack for JavaScript calls: a quarter of the 1 MiB that the host gives the instance.
const STACK: usize = 256 << 10;

/// How a line of the source becomes a line of the user's text.
enum Lines {
    /// One line less (the wrapper's first line), at most the last line of the text.
    Same { last: usize },
    /// The line for each line of the source; columns are not known.
    Table(Vec<usize>),
}

impl Lines {
    /// ` (line 3, column 5)`.
    fn place(&self, line: usize, column: usize) -> String {
        match self {
            Self::Same { last } if (2..=last + 1).contains(&line) => {
                format!(" (line {}, column {column})", line - 1)
            }
            Self::Same { last } => format!(" (line {})", line.saturating_sub(1).clamp(1, *last)),
            Self::Table(lines) => line
                .checked_sub(1)
                .and_then(|i| lines.get(i))
                .map_or_else(String::new, |line| format!(" (line {line})")),
        }
    }
}

/// A compiled user function with its result type.
pub struct JsFunction {
    // Declared first: the function must go before its runtime.
    function: Persistent<Function<'static>>,
    context: Context,
    result: FieldRef,
    lines: Lines,
    _runtime: Runtime,
}

fn engine(e: rquickjs::Error) -> String {
    format!("QuickJS: {e}")
}

impl JsFunction {
    /// Compiles the function that a setup payload describes.
    ///
    /// # Errors
    /// For a bad payload, a syntax error, or a source that is not a function.
    pub fn try_new(payload: &[u8]) -> Result<Self> {
        let schema = StreamReader::try_new(Cursor::new(payload), None)
            .map_err(arrow)?
            .schema();
        let [result] = schema.fields().as_ref() else {
            return Err("the setup payload needs one field".to_owned());
        };
        let source = schema
            .metadata()
            .get(SOURCE_KEY)
            .ok_or("the setup payload has no source")?;
        let lines = match schema.metadata().get(LINES_KEY) {
            Some(t) => Lines::Table(
                t.split(',')
                    .map(str::parse)
                    .collect::<std::result::Result<_, _>>()
                    .map_err(|_| "the setup payload has a bad line table")?,
            ),
            None => Lines::Same {
                last: source.matches('\n').count().max(2) - 1,
            },
        };

        let runtime = Runtime::new().map_err(engine)?;
        runtime.set_memory_limit(MEMORY);
        runtime.set_max_stack_size(STACK);
        let context = Context::full(&runtime).map_err(engine)?;
        let function = context.with(|cx| {
            let mut options = EvalOptions::default();
            options.filename = Some(FILE.to_owned());
            let value: Value<'_> = cx
                .eval_with_options(source.as_str(), options)
                .catch(&cx)
                .map_err(|e| describe(&e, &lines))?;
            let function = value
                .into_function()
                .ok_or("the source is not a function")?;
            Ok::<_, String>(Persistent::save(&cx, function))
        })?;
        Ok(Self {
            function,
            context,
            result: Arc::clone(result),
            lines,
            _runtime: runtime,
        })
    }

    /// Runs a one-batch Arrow IPC stream and gives the result as one.
    ///
    /// # Errors
    /// As [`Self::call`], and for a stream that is not one batch.
    pub fn call_ipc(&self, input: Buffer) -> Result<Vec<u8>> {
        write(&self.result, self.call(&read(input)?)?)
    }

    /// Calls the function once per row, with the columns as arguments.
    ///
    /// # Errors
    /// When the function throws, or returns a value that the result type cannot hold.
    pub fn call(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        self.context.with(|cx| {
            let function = self.function.clone().restore(&cx).map_err(engine)?;
            let mut values = Vec::with_capacity(batch.num_rows());
            for row in 0..batch.num_rows() {
                let value = call_row(&cx, &function, batch, row)
                    .catch(&cx)
                    .map_err(|e| describe(&e, &self.lines))?;
                // Before the next row: the function may change what it returned.
                let value = from_js::snapshot(&cx, value, self.result.data_type())
                    .map_err(|e| self.failure(&cx, e))?;
                values.push(value);
            }
            from_js::array(&cx, &values, self.result.data_type()).map_err(|e| self.failure(&cx, e))
        })
    }

    fn failure(&self, cx: &Ctx<'_>, error: Failure) -> String {
        match error {
            Failure::Text(t) => t,
            Failure::Js(e) => describe(&CaughtError::from_error(cx, e), &self.lines),
        }
    }
}

fn call_row<'js>(
    cx: &Ctx<'js>,
    function: &Function<'js>,
    batch: &RecordBatch,
    row: usize,
) -> rquickjs::Result<Value<'js>> {
    let mut args = Args::new(cx.clone(), batch.num_columns());
    for column in batch.columns() {
        args.push_arg(to_js::value(cx, column, row)?)?;
    }
    args.apply(function)
}

/// `TypeError: x is null (line 3, column 5)`.
fn describe(error: &CaughtError<'_>, lines: &Lines) -> String {
    match error {
        CaughtError::Exception(e) => {
            let name: Option<String> = e.as_object().get("name").ok();
            let mut text = name.unwrap_or_else(|| "Error".to_owned());
            if let Some(m) = e.message().filter(|m| !m.is_empty()) {
                text.push_str(": ");
                text.push_str(&m);
            }
            let class = e
                .as_object()
                .get::<_, Object<'_>>("constructor")
                .and_then(|c| c.get::<_, String>("name"))
                .unwrap_or_default();
            if let Some((line, column)) = e.stack().and_then(|s| position(&s, &class)) {
                text.push_str(&lines.place(line, column));
            }
            text
        }
        CaughtError::Value(v) => match v.as_string().and_then(|s| s.to_string().ok()) {
            Some(s) => format!("the function threw {s:?}"),
            None => format!("the function threw {}", from_js::kind(v)),
        },
        CaughtError::Error(e) => format!("QuickJS: {e}"),
    }
}

/// The place that threw: the first `function.js:<line>:<column>` of a stack trace, below the constructor of the error's
/// own class when that is on the stack (as in Node.js, `new MyError()` is the place, not the class).
fn position(stack: &str, class: &str) -> Option<(usize, usize)> {
    let constructor = format!("at {class} (");
    let below = stack
        .lines()
        .position(|frame| frame.trim_start().starts_with(&constructor))
        .map_or(0, |i| i + 1);
    stack
        .lines()
        .skip(below)
        .find_map(place_of)
        .or_else(|| stack.lines().find_map(place_of))
}

/// The line and column of one stack frame, when it is in the function's source.
fn place_of(frame: &str) -> Option<(usize, usize)> {
    let mut rest = frame
        .split_once(FILE)?
        .1
        .strip_prefix(':')?
        .split(|c: char| !c.is_ascii_digit());
    Some((rest.next()?.parse().ok()?, rest.next()?.parse().ok()?))
}
