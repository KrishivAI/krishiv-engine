# Security Policy

## Supported versions

| Version | Supported |
|---------|-----------|
| 0.3.x   | yes       |
| < 0.3   | no        |

Fixes land on `main` and ship in the next 0.3.x release.

## Reporting a vulnerability

Please do not open a public issue for security problems. Report privately through GitHub Security Advisories:
open <https://github.com/KrishivAI/krishiv-engine/security/advisories/new> (the repository's **Security** tab, then
**Report a vulnerability**).

Include affected commit or version, a description, and reproduction steps if you have them. We aim to acknowledge
a report within 7 days and to share an assessment or fix plan within 30 days. This is a best-effort project, so
these are goals, not guarantees. We will credit reporters in the advisory unless you ask us not to.

## Scope

Python UDFs run in one of two ways, and only one of them is sandboxed:

- **In your own process** (`@udf`, `pandas_udf` and `arrow_udf` in the Python package): the function has all the
  permissions of the process that calls it. There is no sandbox.
- **In a server** (`krishiv server`): the function runs in a separate worker process, inside an operating system sandbox
  (Landlock, seccomp and resource limits). The sandbox is Linux only and is on by default. Where the
  system cannot enforce it, the server refuses Python UDFs instead of running them unprotected. With
  `krishiv.udf.sandbox=off`, workers are separate processes without a sandbox.

The sandbox is a second line of defence, not a reason to accept code from people you do not trust. Do not run untrusted
Python code. Krishiv does not have a UDF type for untrusted code yet (WASM UDFs are not available).

See [Python UDFs in the server: the sandbox](docs/guides/python-udf-sandbox.md) for what it allows and blocks.
