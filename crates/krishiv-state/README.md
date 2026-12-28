# krishiv-state

The state store of [Krishiv](https://github.com/krishiv-ai/krishiv-engine) streaming queries: keyed state by key
group, committed by epoch, with an in-memory backend and a SlateDB backend (feature `slatedb`, on by default).

This crate is part of the engine and is published so that the other Krishiv crates can depend on it. Its API is
internal and may change in any release.
