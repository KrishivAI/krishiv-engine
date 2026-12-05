TLS listeners and clients prefer the post-quantum key exchange X25519MLKEM768 (rustls `prefer-post-quantum` on aws-lc-rs); a handshake test pins it, and cargo-deny refuses new `ring` dependents.
