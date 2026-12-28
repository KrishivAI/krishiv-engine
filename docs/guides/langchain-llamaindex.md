# Use LangChain and LlamaIndex with Krishiv

Three packages give an agent framework read access to Krishiv, over [`krishiv.dbapi`](../reference/python/krishiv.dbapi.md). They are Alpha and
not on PyPI yet. They need a `krishiv` package built from the same checkout, and a server with the `flight-sql`
feature ([Arrow Flight SQL](flight-sql.md)) unless the URL is the embedded `krishiv:///`.

| Package | What it has |
| --- | --- |
| [`langchain-krishiv`](../../integrations/langchain-krishiv) | A document loader and three SQL tools |
| [`llama-index-readers-krishiv`](../../integrations/llama-index-readers-krishiv) | A reader |
| [`llama-index-tools-krishiv`](../../integrations/llama-index-tools-krishiv) | A tool spec with the three SQL tools |

```sh
pip install ./integrations/langchain-krishiv   # in an environment that already has the built `krishiv`
```

## LangChain

<!-- no-run: needs langchain-krishiv and a server -->
```python
from langchain_krishiv import KrishivLoader, sql_tools

url = "krishivs://krishiv.example/sales"
documents = KrishivLoader(
    "SELECT id, title, body FROM articles", url, token_from_env=True, content_columns=["body"]
).lazy_load()

tools = sql_tools(url, token_from_env=True)  # krishiv_list_tables, krishiv_describe_table, krishiv_query
```

## LlamaIndex

<!-- no-run: needs the LlamaIndex packages and a server -->
```python
from llama_index.readers.krishiv import KrishivReader
from llama_index.tools.krishiv import KrishivToolSpec

url = "krishivs://krishiv.example/sales"
documents = KrishivReader(url, token_from_env=True).load_data(
    query="SELECT id, title, body FROM articles", content_columns=["body"]
)
tools = KrishivToolSpec(url, token_from_env=True).to_tool_list()  # list_tables, describe_table, run_query
```

## What a model can do with the tools

The query tool accepts one statement that starts with `SELECT`, `WITH`, `VALUES`, `TABLE`, `SHOW` or `DESCRIBE`, and
refuses a `WITH` statement that has `INSERT`, `UPDATE`, `DELETE` or `MERGE` in it (write a column of such a name in
backquotes). This check keeps a model from writing by accident. **It is not the security boundary: give the tools a
token that is granted only what the model may read.**

A call returns at most `max_rows` rows (100) and about `max_chars` characters of them (20,000), and says whether it
left rows out. These bound what the model reads, not what the query costs.

The loader and the reader run the query your code gives them, as written and without limits. Never pass them a model's
text.

## Limits

- Synchronous only.
- No vector store.
- Not built on `langchain-community`'s `SQLDatabase`.
- There is no time limit on a tool's query.

CI loads documents and calls the tools, including refused writes, against a server built from the same commit. The
model is scripted: CI calls no language model.

LangChain is a trademark of LangChain, Inc. LlamaIndex is a trademark of its owner. Apache Spark and Spark are
trademarks of the Apache Software Foundation. Krishiv is not affiliated with or endorsed by any of them.
