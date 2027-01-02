---
description: "Connect an MCP client such as Claude Code, Codex or Cursor to the Krishiv Data Platform MCP: the address, signing in, sessions and the setup for each client."
---

# Connect an agent

> A person signs in and the client works as that person, or an agent signs in with a credential of its own. Text marked
> *(design)* is not served yet. Release 0.1 serves no MCP endpoint.

The platform MCP is an MCP server for one workspace. A client connects over MCP's streamable HTTP transport and
signs in with OAuth; there is no stdio server, and no step asks you to paste a token.

## The address

| Address | Use |
|---|---|
| `/w/{workspace}/mcp` | The workspace's MCP. Compute tools use the default compute. |
| `/w/{workspace}/mcp/c/{compute}` | The same, with tools running on the named compute. |

`{workspace}` is the workspace's id or name. On a one-machine install the first workspace is `default`, so the
address is:

```text
http://localhost:8470/w/default/mcp
```

Plain HTTP is accepted only on a loopback address (`localhost`, `127.x.x.x`, `::1`); any other host needs HTTPS.
`krishiv status --json` names the address as `mcp`.

A request whose `Host` is not the install's own address, or with an `Origin` of another site, is refused before its
token is read.

Without `/c/{compute}`, a tool that needs a compute runs on the agent's default compute, then on the workspace's
default MCP compute, which an admin sets in the console under **Settings**, in the row **Compute for agents**. If neither
is set, the tool answers `KRISHIV_MCP_NO_COMPUTE`.

## Setup for each client

The server's name in every client is `krishiv`. Replace the address with your workspace's.

**Claude Code**

```sh
claude mcp add --transport http krishiv http://localhost:8470/w/default/mcp
```

**Codex**: adding the server and signing in are two commands.

```sh
codex mcp add krishiv --url http://localhost:8470/w/default/mcp
codex mcp login krishiv
```

**Cursor**: in `.cursor/mcp.json`:

```json
{"mcpServers":{"krishiv":{"url":"http://localhost:8470/w/default/mcp"}}}
```

**Other clients**, ChatGPT among them: a client that connects to MCP servers over streamable HTTP with OAuth
sign-in takes this form:

```json
{"mcpServers":{"krishiv":{"type":"http","url":"http://localhost:8470/w/default/mcp"}}}
```

`krishiv mcp config` prints this setup for a client, with your address filled in *(design: the command and its
flags are not fixed yet)*.

**LangChain and LlamaIndex**: their MCP clients take the sign-in of the MCP Python SDK. You give it a place to keep
the tokens, a function that opens the browser and one that receives the code on your loopback address.

```python
from mcp.client.auth import OAuthClientProvider
from mcp.shared.auth import OAuthClientMetadata

url = "http://localhost:8470/w/default/mcp"
auth = OAuthClientProvider(
    server_url=url,
    client_metadata=OAuthClientMetadata(
        client_name="My agent",
        redirect_uris=["http://127.0.0.1:50123/callback"],
        token_endpoint_auth_method="none",
    ),
    storage=storage,  # get and set the tokens and the client's registration
    redirect_handler=open_browser,  # async (url): open it for the person
    callback_handler=receive_code,  # async (): the (code, state) of the redirect
)
```

With `langchain-mcp-adapters`:

```python
from langchain_mcp_adapters.client import MultiServerMCPClient

client = MultiServerMCPClient({"krishiv": {"transport": "streamable_http", "url": url, "auth": auth}})
tools = await client.get_tools()
```

With `llama-index-tools-mcp`:

```python
from llama_index.tools.mcp import BasicMCPClient, McpToolSpec

tools = await McpToolSpec(BasicMCPClient(url, auth=auth)).to_tool_list_async()
```

An agent that runs with no person [signs in with its own credential](#an-agent-signs-in) instead.

## Signing in

Every request carries `Authorization: Bearer <token>`. A person signs in in the browser with OAuth 2.1 and PKCE;
an [agent](index.md) uses [one of its credentials](#an-agent-signs-in). The token's audience must be exactly
`krishiv:ws:<workspace id>:mcp`, and its workspace must be the one in the address.

A request with no token, or a bad one, gets `401` with a `WWW-Authenticate` header that points at the protected
resource metadata, which a client reads to find where to sign in:

```text
GET /.well-known/oauth-protected-resource/w/{workspace}/mcp
GET /.well-known/oauth-protected-resource/w/{workspace}/mcp/c/{compute}
```

The metadata names the authorization server, `<console address>/auth`. A client reads where to register, where to
send the browser and where to get tokens from its metadata (RFC 8414):

```text
GET /.well-known/oauth-authorization-server/auth
```

A sign-in code works once, for 60 seconds, and the consent lasts 30 days. A refresh token is replaced at each use;
using an old one again ends the consent.

In a workspace whose setting `mcp_enabled` is off, a request with a valid token gets `404`.

A client can register itself only with a loopback redirect address, and the consent page says that the client is
not verified.

### An agent signs in

An agent trades a [credential](index.md) for a token of one workspace's MCP address. The agent must be admitted to that
workspace. Send a form; `resource` is the address the token is for:

```http
POST /api/v1/auth/mcp-token
Content-Type: application/x-www-form-urlencoded

grant_type=client_credentials&client_id=<credential id>&client_secret=<secret>&resource=http://localhost:8470/w/default/mcp
```

The answer has `access_token` and `expires_in`, at most 900 seconds and never past the credential's own end. There is no
refresh token: sign in again when it ends. A wrong secret, an ended credential, a suspended agent and a workspace the
agent is not in all answer `400` with `invalid_grant`, which does not say which it was.

## Sessions and protocol

The server speaks MCP revisions `2025-06-18` and `2025-11-25`; an `MCP-Protocol-Version` header naming another
revision gets `400`. It serves `initialize`, `ping`, `tools/list` and `tools/call`. Each `POST` carries one
JSON-RPC message (batches are refused), at most 1 MiB, and answers with `application/json`.

`initialize` returns an `Mcp-Session-Id`. A session belongs to the principal who opened it; another principal's
or an unknown session id gets `404`, and the client starts a new session. `DELETE` on the address ends a
session. A session is forgotten after an hour without calls. One principal may hold 16 sessions in a workspace on
each replica; opening another ends the one used longest ago.

## When something is refused

A refused tool call is a tool result with `isError: true`, so the model can read why. Its one text block is a
JSON error with `krishiv_error_class` and `support_id`. Only a malformed request, an unknown tool or method, an
unknown session or a failed sign-in is a protocol error.

Agents never handle secrets. A tool argument that looks like one (a URL or connection string with a password, a
provider key, a signed token, a private key) is refused with `KRISHIV_MCP_SECRET_IN_ARGUMENT` and is not logged.
Add the connection in the console instead, then use it by its name.
