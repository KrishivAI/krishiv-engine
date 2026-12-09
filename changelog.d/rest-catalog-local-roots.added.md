In server mode, a declared Iceberg REST catalog with `storage = allowed-prefixes` can name `file://` table locations
under `krishiv.io.local.allowedRoots` (ADR 0046 §3a). A location outside every root, or any `file://` location when no
root is set, is still refused with `KRISHIV_CATALOG_LOCATION_REFUSED`.
