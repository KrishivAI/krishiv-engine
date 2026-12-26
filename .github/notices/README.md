# Vendored license texts

License files of projects whose crates are published without one, used by `../scripts/third_party_notices.py`
(`SAME_TEXTS_AS`, `vendored:` entries) when a binary artifact links those crates. Each file is the project's own
license file, copied unchanged; the entry names the repository it must match.

| File | Source | Crates |
|---|---|---|
| `napi-rs.LICENSE` | `LICENSE` of <https://github.com/napi-rs/napi-rs> at fe23eb08a52e4cfc87ca0f3475907bea78f46d7e | napi, napi-sys, napi-derive, napi-derive-backend |
| `oxc.LICENSE` | `LICENSE` of <https://github.com/oxc-project/oxc> at 74e5e665ab8227c3d43abf3ce0e4383830e80c12 | the `oxc_*` crates |
| `oxc-browserslist.LICENSE` | `LICENSE` of <https://github.com/oxc-project/oxc-browserslist> at f38f12f6aa84260428d6e8579054d8d7a7ab51b6 | oxc-browserslist |
| `nugine-simd.LICENSE` | `LICENSE` of <https://github.com/Nugine/simd> at d74c030d9dc4f3cae02146d1f497ff62726ef09a | base64-simd, vsimd |
