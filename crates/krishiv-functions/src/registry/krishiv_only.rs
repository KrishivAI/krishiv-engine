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
        name: "ai_agg",
        group: "misc_funcs",
        usage: "ai_agg(input, instruction[, model[, options]]) - Returns the answer of a language model to \
                `instruction` over all the texts `input` of a group. A group too large for one request is answered in \
                parts, whose answers one more request merges. `model` is the name of a declared model; without it the \
                default model answers. `options` is a map of strings with `max_tokens` and `temperature`. Everything \
                but `input` is a constant. NULL texts are skipped, and a group without a text gives NULL without a \
                call; a call that fails fails the query.",
        examples: r#"
    Examples:
      > SELECT ai_agg(review, 'What do customers complain about?', 'small') FROM VALUES ('Late again.'), ('Two days late.') AS t(review);
       Late deliveries.
  "#,
    },
    KrishivFunctionDoc {
        name: "ai_classify",
        group: "misc_funcs",
        usage: "ai_classify(input, labels[, model[, options]]) - Returns the one of `labels`, an array of \
                strings, that a language model finds to fit the text `input`, or NULL when its answer is none of \
                them. `model` is the name of a declared model; without it the default model answers. `options` \
                is a map of strings with `max_tokens` and `temperature`. Everything but `input` is a constant. A \
                NULL `input` gives NULL without a call; a call that fails fails the query.",
        examples: r#"
    Examples:
      > SELECT ai_classify('The parcel arrived broken.', array('delivery', 'billing'), 'small');
       delivery
  "#,
    },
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
        name: "ai_extract",
        group: "misc_funcs",
        usage: "ai_extract(input, fields[, model[, options]]) - Returns the fields a language model finds in the \
                text `input`, as a struct. `fields` is an array of names, each then a string, or a list of \
                columns such as `name STRING, age INT`. A field the text does not give is NULL. `model` is the \
                name of a declared model; without it the default model answers. `options` is a map of strings \
                with `max_tokens` and `temperature`. Everything but `input` is a constant. A NULL `input` gives \
                NULL without a call; a call that fails fails the query.",
        examples: r#"
    Examples:
      > SELECT ai_extract('Ada Lovelace, born in 1815', 'name STRING, born INT', 'small');
       {"name":"Ada Lovelace","born":1815}
  "#,
    },
    KrishivFunctionDoc {
        name: "ai_filter",
        group: "misc_funcs",
        usage: "ai_filter([predicate, ]input) - Returns whether the statement `predicate`, a constant, holds for \
                the text `input`, as the default language model decides it. With one argument the text is itself \
                the statement or yes-or-no question. A NULL `input` gives NULL without a call; a call that fails \
                fails the query.",
        examples: r#"
    Examples:
      > SELECT ai_filter('The text is a complaint.', 'The parcel arrived broken.');
       true
  "#,
    },
    KrishivFunctionDoc {
        name: "ai_redact",
        group: "misc_funcs",
        usage: "ai_redact(input[, categories[, model[, options]]]) - Returns the text `input` with the personal \
                data a language model finds in it replaced by `[MASKED]`. `categories` is an array of the kinds \
                of data to replace; without it these are names, email and postal addresses, phone numbers, \
                government identifiers and account numbers. A model can miss some: do not rely on it alone to \
                protect data. `model` is the name of a declared model; without it the default model answers. \
                `options` is a map of strings with `max_tokens` and `temperature`. Everything but `input` is a \
                constant. A NULL `input` gives NULL without a call; a call that fails fails the query.",
        examples: r#"
    Examples:
      > SELECT ai_redact('Call Ada on 555 0100.', array('phone number'), 'small');
       Call Ada on [MASKED].
  "#,
    },
    KrishivFunctionDoc {
        name: "ai_sentiment",
        group: "misc_funcs",
        usage: "ai_sentiment(input[, model[, options]]) - Returns the sentiment of the text `input` as a \
                language model reads it: `positive`, `negative`, `neutral` or `mixed`, or NULL when its answer \
                is none of them. `model` is the name of a declared model; without it the default model answers. \
                `options` is a map of strings with `max_tokens` and `temperature`. Everything but `input` is a \
                constant. A NULL `input` gives NULL without a call; a call that fails fails the query.",
        examples: r#"
    Examples:
      > SELECT ai_sentiment('What a lovely day!', 'small');
       positive
  "#,
    },
    KrishivFunctionDoc {
        name: "ai_similarity",
        group: "misc_funcs",
        usage: "ai_similarity(a, b[, model]) - Returns how similar two texts are in meaning: the cosine \
                similarity of their embeddings, from -1 to 1. `model` is the name of a declared embedding model; \
                without it the default model embeds. A NULL text gives NULL.",
        examples: r#"
    Examples:
      > SELECT ai_similarity('a small dog', 'a small dog', 'embedder') > 0.99;
       true
  "#,
    },
    KrishivFunctionDoc {
        name: "ai_summarize",
        group: "misc_funcs",
        usage: "ai_summarize(input[, max_words[, model[, options]]]) - Returns a summary of the text `input` \
                that a language model writes. `max_words` asks for at most that many words; the answer is not \
                cut to it. `model` is the name of a declared model; without it the default model answers. \
                `options` is a map of strings with `max_tokens` and `temperature`. Everything but `input` is a \
                constant. A NULL `input` gives NULL without a call; a call that fails fails the query.",
        examples: r#"
    Examples:
      > SELECT ai_summarize('The meeting moved from Monday to Tuesday because the room was taken.', 5, 'small');
       Meeting moved to Tuesday.
  "#,
    },
    KrishivFunctionDoc {
        name: "ai_summarize_agg",
        group: "misc_funcs",
        usage: "ai_summarize_agg(input[, model[, options]]) - Returns one summary, which a language model writes, of \
                all the texts `input` of a group. A group too large for one request is summarized in parts, whose \
                summaries one more request merges. `model` is the name of a declared model; without it the default \
                model answers. `options` is a map of strings with `max_tokens` and `temperature`. Everything but \
                `input` is a constant. NULL texts are skipped, and a group without a text gives NULL without a call; \
                a call that fails fails the query.",
        examples: r#"
    Examples:
      > SELECT ai_summarize_agg(note, 'small') FROM VALUES ('The room was taken.'), ('The meeting moved to Tuesday.') AS t(note);
       Meeting moved to Tuesday.
  "#,
    },
    KrishivFunctionDoc {
        name: "ai_translate",
        group: "misc_funcs",
        usage: "ai_translate(input, to_lang[, from_lang[, model[, options]]]) - Returns the text `input` \
                translated by a language model to the language `to_lang`, a name or a code such as `de`. Without \
                `from_lang` the model finds the language of the text itself. `model` is the name of a declared \
                model; without it the default model answers. `options` is a map of strings with `max_tokens` and \
                `temperature`. Everything but `input` is a constant. A NULL `input` gives NULL without a call; a \
                call that fails fails the query.",
        examples: r#"
    Examples:
      > SELECT ai_translate('Good morning', 'de', 'en', 'small');
       Guten Morgen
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
        name: "try_ai_agg",
        group: "misc_funcs",
        usage: "try_ai_agg(input, instruction[, model[, options]]) - As `ai_agg`, but returns a \
                struct with `result` and `error`: a call that fails gives a NULL `result` and the class and message of \
                its error instead of failing the query.",
        examples: r#"
    Examples:
      > SELECT try_ai_agg(review, 'What do customers complain about?', 'small').result FROM VALUES ('Late again.'), ('Two days late.') AS t(review);
       Late deliveries.
  "#,
    },
    KrishivFunctionDoc {
        name: "try_ai_classify",
        group: "misc_funcs",
        usage: "try_ai_classify(input, labels[, model[, options]]) - As `ai_classify`, but returns a struct with \
                `result` and `error`: a call that fails gives a NULL `result` and the class and message of its \
                error instead of failing the query.",
        examples: r#"
    Examples:
      > SELECT try_ai_classify('The parcel arrived broken.', array('delivery', 'billing'), 'small').result;
       delivery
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
    KrishivFunctionDoc {
        name: "try_ai_extract",
        group: "misc_funcs",
        usage: "try_ai_extract(input, fields[, model[, options]]) - As `ai_extract`, but returns a struct with \
                `result` and `error`: a call that fails gives a NULL `result` and the class and message of its \
                error instead of failing the query.",
        examples: r#"
    Examples:
      > SELECT try_ai_extract('Ada Lovelace, born in 1815', 'name STRING, born INT', 'small').result;
       {"name":"Ada Lovelace","born":1815}
  "#,
    },
    KrishivFunctionDoc {
        name: "try_ai_filter",
        group: "misc_funcs",
        usage: "try_ai_filter([predicate, ]input) - As `ai_filter`, but returns a struct with `result` and \
                `error`: a call that fails gives a NULL `result` and the class and message of its error instead \
                of failing the query.",
        examples: r#"
    Examples:
      > SELECT try_ai_filter('The text is a complaint.', 'The parcel arrived broken.').result;
       true
  "#,
    },
    KrishivFunctionDoc {
        name: "try_ai_redact",
        group: "misc_funcs",
        usage: "try_ai_redact(input[, categories[, model[, options]]]) - As `ai_redact`, but returns a struct \
                with `result` and `error`: a call that fails gives a NULL `result` and the class and message of \
                its error instead of failing the query.",
        examples: r#"
    Examples:
      > SELECT try_ai_redact('Call Ada on 555 0100.', array('phone number'), 'small').result;
       Call Ada on [MASKED].
  "#,
    },
    KrishivFunctionDoc {
        name: "try_ai_sentiment",
        group: "misc_funcs",
        usage: "try_ai_sentiment(input[, model[, options]]) - As `ai_sentiment`, but returns a struct with \
                `result` and `error`: a call that fails gives a NULL `result` and the class and message of its \
                error instead of failing the query.",
        examples: r#"
    Examples:
      > SELECT try_ai_sentiment('What a lovely day!', 'small').result;
       positive
  "#,
    },
    KrishivFunctionDoc {
        name: "try_ai_summarize",
        group: "misc_funcs",
        usage: "try_ai_summarize(input[, max_words[, model[, options]]]) - As `ai_summarize`, but returns a \
                struct with `result` and `error`: a call that fails gives a NULL `result` and the class and \
                message of its error instead of failing the query.",
        examples: r#"
    Examples:
      > SELECT try_ai_summarize('The meeting moved from Monday to Tuesday because the room was taken.', 5, 'small').result;
       Meeting moved to Tuesday.
  "#,
    },
    KrishivFunctionDoc {
        name: "try_ai_summarize_agg",
        group: "misc_funcs",
        usage: "try_ai_summarize_agg(input[, model[, options]]) - As `ai_summarize_agg`, but returns a \
                struct with `result` and `error`: a call that fails gives a NULL `result` and the class and message of \
                its error instead of failing the query.",
        examples: r#"
    Examples:
      > SELECT try_ai_summarize_agg(note, 'small').result FROM VALUES ('The room was taken.'), ('The meeting moved to Tuesday.') AS t(note);
       Meeting moved to Tuesday.
  "#,
    },
    KrishivFunctionDoc {
        name: "try_ai_translate",
        group: "misc_funcs",
        usage: "try_ai_translate(input, to_lang[, from_lang[, model[, options]]]) - As `ai_translate`, but \
                returns a struct with `result` and `error`: a call that fails gives a NULL `result` and the \
                class and message of its error instead of failing the query.",
        examples: r#"
    Examples:
      > SELECT try_ai_translate('Good morning', 'de', 'en', 'small').result;
       Guten Morgen
  "#,
    },
];

/// The documentation of every function of Krishiv's own, sorted by name.
#[must_use]
pub fn krishiv_function_docs() -> &'static [KrishivFunctionDoc] {
    DOCS
}
