---
description: "Call a language model from SQL with ai_complete, ai_embed and ai_count_tokens, split text with chunk_text, and control what the calls cost."
---

# Call language models from SQL

The AI functions send the text of a column to a model and give the answer back as a column. `chunk_text` prepares long
text for them and needs no model.

> **No model provider ships with Krishiv yet.** The functions, their settings and their checks are in place, but a call
> to `ai_complete`, `try_ai_complete`, `ai_embed` or `ai_count_tokens` fails until a release adds a provider.
> `chunk_text` works today.

## The functions

| Function | Returns |
|---|---|
| [`ai_complete(input[, model[, response_format[, options]]])`](../reference/sql/functions/ai_complete.md) | the model's answer, as a string or as the type of `response_format` |
| [`try_ai_complete(...)`](../reference/sql/functions/try_ai_complete.md) | a struct of `result` and `error`, so that a failed call does not fail the query |
| [`ai_embed(input[, model])`](../reference/sql/functions/ai_embed.md) | the embedding of a string, as an array of floats |
| [`ai_count_tokens(input[, model])`](../reference/sql/functions/ai_count_tokens.md) | how many tokens the model counts in a string |
| [`chunk_text(text, max_chars[, overlap[, separators]])`](../reference/sql/functions/chunk_text.md) | the text as an array of chunks |

A NULL `input` gives NULL and sends nothing. Every argument of an AI function except `input` must be a constant.

## Split long text

```sql
SELECT chunk_text('One. Two. Three.', 10);    -- ["One. Two.","Three."]
SELECT chunk_text('aa bb cc dd', 5, 2);       -- ["aa bb","bb cc","cc dd"]
```

`max_chars` counts characters, not tokens. The text is cut at blank lines first, then at line feeds, then at spaces, and
between characters only when nothing else fits. `overlap` repeats the end of a chunk at the start of the next one. It
is 0 by default and must be less than `max_chars`.

## Declare a model

A model has a name that queries use, and a provider that serves it:

<!-- no-run: needs a model server -->
```sql
SET krishiv.ai.provider.local.url=http://localhost:11434/v1;
SET krishiv.ai.models.small.provider=local;
SET krishiv.ai.models.small.model=llama3.2;
SET krishiv.ai.model.default=small;
```

| Setting | Meaning |
|---|---|
| `krishiv.ai.model.default` | the model of a call that names none |
| `krishiv.ai.models.<name>.provider` | `local` or `openai-compatible` |
| `krishiv.ai.models.<name>.model` | the provider's own name of the model; `<name>` when left out |
| `krishiv.ai.models.<name>.version` | a pinned version |
| `krishiv.ai.models.<name>.dimension` | the length of the vectors of an embedding model |
| `krishiv.ai.provider.<id>.url` | the address of the provider |
| `krishiv.ai.provider.<id>.credential` | where the key is: `env:NAME` or `file:/path`, never the key itself |

## Ask for a typed answer

`response_format` is a list of columns or a JSON schema. The answer is then a value of that type:

<!-- no-run: needs a model provider and the reader's own table -->
```sql
SELECT id, r.label, r.score
FROM (
  SELECT id, ai_complete(body, 'small', 'label STRING, score DOUBLE', map('temperature', '0')) AS r
  FROM reviews
);
```

An answer that does not fit the type is an error, not NULL. The options are `max_tokens`, `system` and `temperature`,
all written as strings.

## Keep the query when a call fails

`ai_complete` fails the query when a call fails. `try_ai_complete` returns the error with the row:

<!-- no-run: needs a model provider and the reader's own table -->
```sql
SELECT id, r.result, r.error.class, r.error.message
FROM (SELECT id, try_ai_complete(body, 'small') AS r FROM reviews);
```

A failure that can pass, such as a rate limit or a lost connection, is first sent again up to
`krishiv.ai.maxRetries` times.

## Control what the calls cost

- Equal inputs of a batch are sent once, and the session keeps answers: an equal call later in the session sends no
  request. `SET krishiv.ai.cache=query` keeps them only until the query ends.
- A `WHERE` clause checks its other conditions before an AI function, and a `CASE` branch that is not taken sends
  nothing. Put a cheap condition next to the call.
- `krishiv.ai.maxInFlightPerTask` and `krishiv.ai.maxInFlightPerSession` limit the requests that wait at the same time.
- `krishiv.ai.batch.maxInputs` limits the inputs in one `ai_embed` or `ai_count_tokens` request. `ai_complete` sends
  one prompt per request.

The [configuration reference](../reference/config/index.md) has the defaults.

## Limits

- No provider ships yet, as said above.
- `ai_embed` does not accept a `BINARY` value yet.
- An AI function cannot be used inside a lambda, such as the function argument of `transform`. Call it over a column,
  or `explode` the array first.
- The arguments of a call, and a condition around it, cannot hold a subquery.
- The `ON` clause of an outer, semi or anti join cannot hold a call that reads both sides.
- `Dataset.observe` does not accept a call.
- A query that runs as stages, as every distributed query does, does not accept a call.
- The same call can give another answer the next time, so the functions are not deterministic.

## Related

- [Vector search with SQL](vector-search.md) for what to do with the embeddings.
