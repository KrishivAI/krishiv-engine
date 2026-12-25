---
description: "Call a language model from SQL with ai_complete and ai_embed, classify, extract, summarize, translate, redact and filter text, split it with chunk_text, and control what the calls cost."
---

# Call language models from SQL

The AI functions send the text of a column to a model and give the answer back as a column. `chunk_text` prepares long
text for them and needs no model.

> **No model provider ships with Krishiv yet.** The functions, their settings and their checks are in place, but a call
> to any of them except `chunk_text` fails until a release adds a provider. `chunk_text` works today.

## The functions

| Function | Returns |
|---|---|
| [`ai_complete(input[, model[, response_format[, options]]])`](../reference/sql/functions/ai_complete.md) | the model's answer, as a string or as the type of `response_format` |
| [`try_ai_complete(...)`](../reference/sql/functions/try_ai_complete.md) | a struct of `result` and `error`, so that a failed call does not fail the query |
| [`ai_classify(input, labels[, model[, options]])`](../reference/sql/functions/ai_classify.md) | one of `labels`, or NULL |
| [`ai_sentiment(input[, model[, options]])`](../reference/sql/functions/ai_sentiment.md) | `positive`, `negative`, `neutral` or `mixed`, or NULL |
| [`ai_extract(input, fields[, model[, options]])`](../reference/sql/functions/ai_extract.md) | a struct with the fields found in the text |
| [`ai_summarize(input[, max_words[, model[, options]]])`](../reference/sql/functions/ai_summarize.md) | a summary |
| [`ai_translate(input, to_lang[, from_lang[, model[, options]]])`](../reference/sql/functions/ai_translate.md) | the text in another language |
| [`ai_redact(input[, categories[, model[, options]]])`](../reference/sql/functions/ai_redact.md) | the text with personal data replaced by `[MASKED]` |
| [`ai_filter(predicate_prompt[, input])`](../reference/sql/functions/ai_filter.md) | whether the text meets a condition, as a boolean |
| [`ai_agg(input, instruction[, model[, options]])`](../reference/sql/functions/ai_agg.md) | an aggregate: one answer to the instruction over all the texts of a group |
| [`ai_summarize_agg(input[, model[, options]])`](../reference/sql/functions/ai_summarize_agg.md) | an aggregate: one summary of all the texts of a group |
| [`ai_similarity(a, b[, model])`](../reference/sql/functions/ai_similarity.md) | the cosine similarity of the embeddings of two strings |
| [`ai_embed(input[, model])`](../reference/sql/functions/ai_embed.md) | the embedding of a string, as an array of floats |
| [`ai_count_tokens(input[, model])`](../reference/sql/functions/ai_count_tokens.md) | how many tokens the model counts in a string |
| [`chunk_text(text, max_chars[, overlap[, separators]])`](../reference/sql/functions/chunk_text.md) | the text as an array of chunks |

A NULL `input` gives NULL and sends nothing. Every other argument must be a constant. Each
task function except `ai_similarity` also has a `try_` form, such as `try_ai_classify`.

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
| `krishiv.ai.models.<name>.price.input` | the price of a million input tokens; 0 is a price |
| `krishiv.ai.models.<name>.price.output` | the price of a million output tokens; needs `price.input` |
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

## Classify, extract, translate and more

The task functions send a prompt that Krishiv wrote, so that you give only the parts that change:

<!-- no-run: needs a model provider and the reader's own table -->
```sql
SELECT id,
       ai_classify(body, array('billing', 'delivery', 'other')) AS topic,
       ai_sentiment(body) AS feeling,
       ai_extract(body, 'order_id STRING, amount DOUBLE') AS found,
       ai_translate(body, 'English') AS english
FROM reviews
WHERE ai_filter('The writer asks for a refund', body);
```

- `ai_classify` and `ai_sentiment` give NULL when the model answers with something that is not a label.
- `ai_extract` takes an array of names, which gives strings, or a list of columns with their types. An answer that does
  not fit the types is an error.
- `ai_filter` always uses the session's default model. An answer that is neither true nor false is an error.
- `ai_similarity` calls an embedding model, twice for each row.

The text of a row is sent apart from the instructions, as data. A text can still try to change what the model does, so
treat a summary, a translation or a redaction as text that the model wrote, and check it where that matters.

`DESCRIBE FUNCTION EXTENDED ai_classify` shows the prompt and its version. The option `system` belongs to that prompt, so
a task function refuses it. To write the whole prompt yourself, use `ai_complete`.

## Ask about a whole group

`ai_agg` and `ai_summarize_agg` are aggregate functions. They send the texts of a group together and give one answer:

<!-- no-run: needs a model provider and the reader's own table -->
```sql
SELECT product,
       ai_agg(body, 'Name the three most common complaints') AS complaints,
       ai_summarize_agg(body) AS summary
FROM reviews
GROUP BY product;
```

NULL texts are left out. A group longer than `krishiv.ai.agg.maxInputBytes` is sent in parts, and the answers to the
parts are then merged with further requests. The order of the texts in a group is not fixed, so the answer can differ
between runs.

## Keep the query when a call fails

A function fails the query when a call fails. Its `try_` form returns the error with the row:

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
- `krishiv.ai.agg.maxInputBytes` sets how much of a group `ai_agg` and `ai_summarize_agg` send in one request. A lower
  value sends more requests.
- `krishiv.ai.batch.maxInputs` limits the inputs in one `ai_embed` or `ai_count_tokens` request. `ai_complete`
  and the task functions send one prompt per request.

The [configuration reference](../reference/config/index.md) has the defaults.

## Set a limit for a query

There is no limit by default. Set one on the tokens or on the cost of each query:

<!-- no-run: needs a model provider and the reader's own table -->
```sql
SET krishiv.ai.models.small.price.input=0.15;
SET krishiv.ai.models.small.price.output=0.60;
SET krishiv.ai.query.maxTokens=200000;
SET krishiv.ai.query.maxCost=0.50;
SELECT id, ai_complete(body, 'small', NULL, map('max_tokens', '200')) FROM reviews;
```

`krishiv.ai.query.maxTokens` counts input and output tokens together. `krishiv.ai.query.maxCost` is in the currency of
your prices. With a cost limit, a completion needs both prices of its model and an embedding needs the input price; a
call without them fails.

Before each request, Krishiv sets aside the most it can use: its input tokens and its `max_tokens`. If that would pass
a limit, the request is not sent and the query fails with
[`KRISHIV_AI_BUDGET_EXCEEDED`](../reference/errors/krishiv.md#krishiv_ai_budget_exceeded). This means:

- A query can fail before it has used the whole limit. Set `max_tokens` close to the length you expect. While a limit is
  set, a completion without that option is sent with `max_tokens` 4096.
- A `try_` function does not catch this error. The query fails.
- A request that is sent again counts again, and a failed request keeps what it set aside, because the provider may
  charge for it.
- Answers the session kept, and `ai_count_tokens`, use none of the limit.

`EXPLAIN` sends no request. Its `AiEval` line shows `up to about N rows` when the number of input rows can be estimated.

## See what the calls used

`system.ai.calls` has a row for each request, also one that failed or was sent again. Inputs answered without a request
share one row for each batch, with `cached` true.

```sql
SELECT model, count(*) AS requests, sum(tokens_in) AS tokens_in, sum(tokens_out) AS tokens_out, sum(cost) AS cost
FROM system.ai.calls
WHERE NOT cached
GROUP BY model;
```

The cost comes from the prices you declared, so it is an estimate of the provider's bill. It is NULL when the model has
no price or the provider did not report the tokens. The table holds no inputs and no answers. See
[System tables](../reference/system-tables.md#systemaicalls) for the columns and for who can read which rows.

## Limits

- No provider ships yet, as said above.
- `ai_filter` has no `model` and no `options` argument, and `ai_similarity` has no `try_` form.
- `ai_embed` does not accept a `BINARY` value yet.
- An AI function cannot be used inside a lambda, such as the function argument of `transform`. Call it over a column,
  or `explode` the array first.
- The arguments of a call, and a condition around it, cannot hold a subquery.
- The `ON` clause of an outer, semi or anti join cannot hold a call that reads both sides.
- `Dataset.observe` does not accept a call.
- Keywords of a JSON schema that only narrow a value, such as `enum` or `minimum`, are not checked against the answer.
  Check the labels in the query, for example with `WHERE r.label IN ('good', 'bad')`.
- A query that runs as stages, as every distributed query does, does not accept a call.
- `ai_agg` and `ai_summarize_agg` cannot be window functions: a call with `OVER` is an error.
- The same call can give another answer the next time, so the functions are not deterministic.

## Related

- [System tables](../reference/system-tables.md) for the other tables about queries.
- [Vector search with SQL](vector-search.md) for what to do with the embeddings.
