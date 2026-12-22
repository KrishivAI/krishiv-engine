The `krishiv.query.active` gauge drops a finished query only after its count and other metrics are folded, so a reader that sees it no longer active also sees it counted.
