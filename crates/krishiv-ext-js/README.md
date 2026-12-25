# krishiv-ext-js

JavaScript and TypeScript scalar functions for Krishiv.

A function runs in [QuickJS](https://github.com/quickjs-ng/quickjs), compiled to WebAssembly, inside the engine's
WebAssembly host. It has no files, no network, no environment and no other functions of the process; memory and time are
limited. TypeScript types are removed when the function is created, by a second WebAssembly module, and are not checked.

This crate prepares the source, checks the types and carries the two modules. It links no JavaScript engine.
