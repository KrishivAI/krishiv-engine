# Krishiv connector for Tableau

The source of a Tableau JDBC connector (a `.taco`, built with Tableau's Connector SDK) that connects to
`krishiv server` over Arrow Flight SQL. Set-up and limits:
[BI and SQL tools, Tableau](../../docs/guides/bi-tools.md#tableau).

**It has not been run in Tableau.** The XML files validate against the SDK's schemas
(`tableau/connector-plugin-sdk` commit `1f9571b`); the JavaScript, the dialect's SQL and a packaged, signed `.taco`
are untested. No signed `.taco` is published.

| File | What it sets |
| --- | --- |
| `manifest.xml` | name, vendor links, capabilities (no temporary tables, no `SELECT INTO`) |
| `connectionFields.xml` | the dialog: server, port, token principal, token, Require SSL |
| `connectionResolver.tdr`, `connectionBuilder.js`, `connectionProperties.js` | the JDBC URL and driver properties |
| `dialect.tdd` | SQL that differs from Tableau's default: backtick identifiers, `LIMIT`, date literals, string escapes |
