# SPDX-License-Identifier: Apache-2.0
"""Loads documents and runs a tool-calling loop against a server (``run.sh``). The model is scripted."""

from __future__ import annotations

import os

from krishiv import dbapi
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolCall

from langchain_krishiv import KrishivLoader, sql_tools

URL = f"krishiv://127.0.0.1:{os.environ['KRISHIV_PORT']}"


def main() -> None:
    with dbapi.connect(URL) as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE notes (id INT, body STRING) USING delta")
        cursor.execute("INSERT INTO notes VALUES (1, 'first'), (2, 'second')")

    documents = KrishivLoader("SELECT id, body FROM notes ORDER BY id", URL, content_columns=["body"]).load()
    assert [(d.page_content, d.metadata) for d in documents] == [("first", {"id": 1}), ("second", {"id": 2})]

    calls = [
        ("krishiv_list_tables", {}),
        ("krishiv_describe_table", {"table": "notes"}),
        ("krishiv_query", {"query": "SELECT count(*) AS n FROM notes"}),
        ("krishiv_query", {"query": "DELETE FROM notes"}),
        ("krishiv_query", {"query": "SELECT count(*) AS n FROM notes"}),
    ]
    model = FakeMessagesListChatModel(
        responses=[
            AIMessage(content="", tool_calls=[ToolCall(name=name, args=args, id=str(i))])
            for i, (name, args) in enumerate(calls)
        ]
        + [AIMessage(content="done")]
    )
    tools = {t.name: t for t in sql_tools(URL)}
    messages = [HumanMessage(content="what is in notes?")]
    results = []
    while reply := model.invoke(messages):
        messages.append(reply)
        if not isinstance(reply, AIMessage) or not reply.tool_calls:
            break
        for call in reply.tool_calls:
            message = tools[call["name"]].invoke(call)
            results.append(str(message.content))
            messages.append(message)

    assert "notes" in results[0]
    assert "body" in results[1]
    assert '"rows": [[2]]' in results[2]
    assert results[3].startswith("Refused")
    assert '"rows": [[2]]' in results[4]
    print("loader and tools: ok")


if __name__ == "__main__":
    main()
