---
description: "Install signed extension packages with INSTALL, choose whose packages are accepted, and see what is installed."
---

# Install extensions

An extension is a package file, `<name>.kext`, that carries a WebAssembly component and a manifest. Krishiv checks the
package and its signature before it stores it. This is new in 0.4.0.

**In this version an extension can be installed and listed, but not used.** There is no `LOAD` statement yet, so
installing one adds no functions.

## Install a package

An installation needs two files in the same folder:

- the package, for example `acme_geo-1.2.0.kext`
- its Sigstore signature bundle, `acme_geo-1.2.0.kext.sigstore.json`

First [allow the publisher](#choose-whose-packages-are-accepted). Without that, every signed package is refused. Then:

<!-- no-run: needs a signed package file -->
```sql
INSTALL acme_geo FROM '/opt/krishiv/acme_geo-1.2.0.kext' VERSION '1.2.0';
SHOW EXTENSIONS;
```

`VERSION` is optional. When it is given, the package must have that version. The name must be the one in the package's
manifest; upper and lower case are the same.

`SHOW EXTENSIONS` returns the `name`, `version` and `sha256` of each stored package. It lists what is in the folder. It
does not repeat the checks, so a package that you have since blocked is still listed.

Only a local path or a `file:` address works. `INSTALL` without `FROM`, `FROM CORE`, `FROM COMMUNITY`, and addresses
such as `https://` or `s3://` fail with `KRISHIV_UNSUPPORTED_FEATURE`.

### Install the same version again

Installing the same file again changes nothing. A different file for a version that is already installed is refused.
To replace it, write `FORCE`:

<!-- no-run: needs a signed package file -->
```sql
FORCE INSTALL acme_geo FROM '/opt/krishiv/rebuilt/acme_geo-1.2.0.kext';
```

`FORCE` skips none of the checks.

## Choose whose packages are accepted

`krishiv.extensions.allowed` lists the publishers. It is empty by default, so no signed package is accepted. Each entry
names one workflow of one repository, as the signature proves it:

```bash
krishiv server --conf 'krishiv.extensions.allowed=[{ repository = "acme/geo", repository_id = 42, workflow = ".github/workflows/release.yml", ref = "refs/tags/v*", names = ["acme_*"] }]'
```

| Field | Meaning |
|---|---|
| `repository` | The source repository, `owner/name`. |
| `repository_id` | The repository's number. A new repository that takes over the same name has another number, so it is refused. |
| `workflow` | The path of the workflow file that signed the package. |
| `ref` | The full ref the workflow ran for. A tag may end with `*`; a branch may not. |
| `names` | The extension names this publisher may provide. A name may end with `*`. |
| `issuer` | Optional. Who issued the identity. The default is GitHub Actions. |
| `digests` | Optional. When given, only files with these SHA-256 digests are accepted. |

If one entry is wrong, the engine refuses the whole list with `KRISHIV_INVALID_CONFIG_VALUE`.

To refuse particular files, put their SHA-256 digests in `krishiv.extensions.blocked`, separated by commas. This wins
over the allow list.

The signature is checked without network access, against the Sigstore keys built into Krishiv. To use your own Sigstore
instance, set `krishiv.extensions.trustRoot` to its `trusted_root.json`. If that file cannot be read, the check fails;
the built-in keys are not used instead.

## Settings

All of these are read when the engine starts. A session cannot change them.

| Setting | Default | Meaning |
|---|---|---|
| `krishiv.extensions.allowed` | (none) | The publishers whose packages are accepted. |
| `krishiv.extensions.blocked` | (none) | SHA-256 digests of files that are always refused. |
| `krishiv.extensions.allowUnsigned` | `false` | Accept packages without a signature. Refused on a server. |
| `krishiv.extensions.directory` | see below | The folder installed packages are kept in. An absolute path. |
| `krishiv.extensions.maxPackageBytes` | `256MB` | The largest package accepted. |
| `krishiv.extensions.trustRoot` | (none) | A Sigstore `trusted_root.json` to use instead of the built-in keys. |

The default folder is `$KRISHIV_HOME/extensions`, or `~/.krishiv/extensions` when `KRISHIV_HOME` is not set. Every
engine that uses the same folder sees the same packages.

### Unsigned packages while you write an extension

In an embedded engine you can set `krishiv.extensions.allowUnsigned` to `true` to install a package that has no
signature. The engine writes a warning to its log. A server does not start with this setting.

## Who may install on a server

- `INSTALL` needs `MANAGE` on the cluster. Without it the statement fails with `KRISHIV_INSUFFICIENT_PERMISSIONS`,
  whether or not the file exists.
- The user also needs read access to the package and to its signature bundle. When `krishiv.io.local.allowedRoots` is
  set, both must be inside those folders, after symbolic links are followed. See
  [Securing a single-node server](single-node-server-security.md#path-confinement).
- `SHOW EXTENSIONS` only reads. It needs no administrator rights.

## When an installation fails

Nothing is stored when a check fails.

| Error | Cause |
|---|---|
| `KRISHIV_EXTENSION_NOT_AVAILABLE` | The package file does not exist or cannot be read, or the store cannot be written. |
| `KRISHIV_EXTENSION_INVALID` | A check refused the package: its signature, publisher, name, version, size or manifest. The message says which. |
| `KRISHIV_UNSUPPORTED_FEATURE` | The source is not a local file. |
| `KRISHIV_INVALID_CONFIG_VALUE` | A `krishiv.extensions.*` setting is wrong. |
| `KRISHIV_INSUFFICIENT_PERMISSIONS` | The user may not install extensions on this server. |
