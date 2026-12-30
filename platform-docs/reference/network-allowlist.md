---
description: "A workspace's network allowlist: the three routes, its modes, what a save refuses and what is recorded."
---

# Network allowlist

> **Draft.** Nothing enforces the list yet. The API stores it and records each change, but no release starts the
> router, and the router does not check addresses against the list. Do not rely on it to keep anyone out.

A workspace has one network allowlist. It says which public connections to the workspace's computes are let in. Reading,
changing and testing it need `MANAGE` on the workspace.

## Modes

| Mode | A public connection is let in |
|---|---|
| `off` | from every address. This is what a new workspace has. |
| `allowlist` | from an address that one of the entries holds. |
| `private_link_only` | never. Only a private link is let in. |

The entries are kept in every mode and are asked only in `allowlist`.

## Read the list

```bash
curl -H "Authorization: Bearer $TOKEN" "$URL/api/v1/w/$WORKSPACE/network/allowlist"
```

The answer has `mode`, `entries` and `version`; the version is also the `ETag`. Before the first save the mode is `off`,
there are no entries and the version is 0.

## Save the list

`PUT` replaces the whole list:

```bash
curl -X PUT -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -H 'If-Match: "0"' \
  -d '{"mode":"allowlist","entries":[{"cidr":"203.0.113.0/24","label":"office"}]}' \
  "$URL/api/v1/w/$WORKSPACE/network/allowlist"
```

- An entry is an IPv4 or IPv6 network. A bare address means that one host. No bit may be set after the prefix, and an
  IPv4 address is written in its IPv4 form.
- A list has at most 200 entries, each network once. A label has at most 100 characters and no control characters.
- `If-Match` is the version you read. When the list changed since, the answer is `412`
  `KRISHIV_NETWORK_ALLOWLIST_VERSION_CONFLICT`. Without the header, or with `*`, the last write wins.
- Every bad entry is named in one `400` `KRISHIV_NETWORK_ALLOWLIST_INVALID`.
- An empty list in mode `allowlist` refuses every public connection. It is saved only with `"confirm": true`; without it
  the answer is `400` `KRISHIV_NETWORK_ALLOWLIST_EMPTY_REFUSES_ALL`.
- A save that changes nothing writes nothing, and the version stays.

## Test an address

```bash
curl -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"address":"203.0.113.7"}' "$URL/api/v1/w/$WORKSPACE/network/allowlist:test"
```

The answer says whether the saved list lets a public connection from that address in (`allowed`), the narrowest entry
that holds it (`matched`), and the `mode` and `version` it was checked against. It answers for the list alone: not
whether a compute is there, and nothing about a private link.

## In the audit log

A save is recorded as `network.allowlist.update`, with the mode when it changed and each entry added, removed or given
another label. A connection the router reports as refused by the list is recorded as `network.connection.refused`, with
repeats counted.
