// SPDX-License-Identifier: Apache-2.0
//! The functions of Krishiv's own that Spark does not have, with their documentation in the form of
//! Spark's (`spark-function-docs.jsonl`). `DESCRIBE FUNCTION`, the SQL reference and the module a
//! function goes to in the generated Rust and JavaScript surfaces all read this one table.

/// The documentation of one function of Krishiv's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct KrishivFunctionDoc {
    /// The SQL name, lower case.
    pub name: &'static str,
    /// The documentation group, one of Spark's (`string_funcs`).
    pub group: &'static str,
    /// `signature - description`, as Spark writes its usage text.
    pub usage: &'static str,
    /// The examples: each statement on a `> ` line, its result on the lines after it.
    pub examples: &'static str,
}

/// Every function of Krishiv's own, sorted by name.
const DOCS: &[KrishivFunctionDoc] = &[
    KrishivFunctionDoc {
        name: "ai_complete",
        group: "misc_funcs",
        usage: "ai_complete(input[, model[, response_format[, options]]]) - Sends `input` to a language \
                model and returns its answer. `model` is the name of a model that `krishiv.ai.models.*` \
                declares; without it the model of `krishiv.ai.model.default` answers. `response_format` is \
                a type such as `label STRING, score DOUBLE` or a JSON schema: the answer is then a value of \
                that type. `options` is a map of strings with `max_tokens`, `system` and `temperature`. \
                Everything but `input` is a constant. A NULL `input` gives NULL without a call; a call that \
                fails fails the query.",
        examples: r#"
    Examples:
      > SELECT ai_complete('Name the capital of France in one word.', 'small');
       Paris
  "#,
    },
    KrishivFunctionDoc {
        name: "ai_count_tokens",
        group: "misc_funcs",
        usage: "ai_count_tokens(input[, model]) - Returns how many tokens `model` counts in `input`. \
                `model` is the name of a declared model; without it the default model counts.",
        examples: r#"
    Examples:
      > SELECT ai_count_tokens('One two three.', 'small');
       4
  "#,
    },
    KrishivFunctionDoc {
        name: "ai_embed",
        group: "misc_funcs",
        usage: "ai_embed(input[, model]) - Returns the embedding of the string `input` as an array of floats. \
                `model` is the name of a declared model; without it the default model embeds. A binary `input` is not \
                supported yet.",
        examples: r#"
    Examples:
      > SELECT size(ai_embed('One two three.', 'embedder'));
       384
  "#,
    },
    KrishivFunctionDoc {
        name: "chunk_text",
        group: "string_funcs",
        usage: "chunk_text(text, max_chars[, overlap[, separators]]) - Splits `text` into an array of \
                chunks of at most `max_chars` characters, trimmed of white space. The text is cut at the \
                first of `separators` it contains; a piece that is still too long is cut at the later \
                ones, then between characters. The default separators are a blank line, a line feed and \
                a space. A chunk starts with the last whole pieces of the chunk before it, up to \
                `overlap` characters (default 0, less than `max_chars`). Separators are compared byte \
                by byte.",
        examples: r#"
    Examples:
      > SELECT chunk_text('One. Two. Three.', 10);
       ["One. Two.","Three."]
      > SELECT chunk_text('aa bb cc dd', 5, 2);
       ["aa bb","bb cc","cc dd"]
      > SELECT chunk_text('abcdef', 4, 0, array(''));
       ["abcd","ef"]
  "#,
    },
    KrishivFunctionDoc {
        name: "try_ai_complete",
        group: "misc_funcs",
        usage: "try_ai_complete(input[, model[, response_format[, options]]]) - As `ai_complete`, but \
                returns a struct with `result` and `error`: a call that fails gives a NULL `result` and \
                the class and message of its error instead of failing the query.",
        examples: r#"
    Examples:
      > SELECT try_ai_complete('Name the capital of France in one word.', 'small').result;
       Paris
  "#,
    },
];

/// The documentation of every function of Krishiv's own, sorted by name.
#[must_use]
pub fn krishiv_function_docs() -> &'static [KrishivFunctionDoc] {
    DOCS
}
