# krishiv-ext-guest

Write a user-defined function for [Krishiv](https://krishiv.ai) in Rust, compile it to WebAssembly and register it from SQL.

```rust
use std::sync::Arc;

use krishiv_ext_guest::arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, StringArray};

fn is_blank(args: &RecordBatch) -> Result<ArrayRef, String> {
    let s = args.column(0).as_any().downcast_ref::<StringArray>();
    let s = s.ok_or("is_blank takes a STRING")?;
    let blank: BooleanArray = s.iter().map(|s| s.map(|s| s.trim().is_empty())).collect();
    Ok(Arc::new(blank))
}

krishiv_ext_guest::export!(is_blank);
```

In the crate's `Cargo.toml` set `crate-type = ["cdylib"]`, then:

```sh
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown
base64 -w0 target/wasm32-unknown-unknown/release/is_blank.wasm
```

```sql
CREATE TEMPORARY FUNCTION is_blank(s STRING) RETURNS BOOLEAN LANGUAGE WASM AS $$<the base64 text>$$
```

The function runs in a sandbox with a memory and a time limit, and has no files, network, clock or random numbers.
`examples/slug.rs` is a complete example. The guest interface is not frozen yet and can change in any release.
