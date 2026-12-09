A server can read a Krishiv platform's catalog. A declared Iceberg REST catalog with `storage = allowed-prefixes` may
name `file://` table locations under `krishiv.io.local.allowedRoots` (others are still refused); a `token = file:` is
read again for every request, so a rotated token is used at once; and `option.actAsUser = true` (with `auth = token`)
names the statement's user in `x-krishiv-act-as-user` on every catalog request.
