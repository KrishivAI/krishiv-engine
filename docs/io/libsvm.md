---
description: "Read and write LibSVM files with Krishiv: label and features columns, as Spark's libsvm source."
---

# LibSVM

**Source (read): yes. Sink (write): yes.** Batch only. Every wheel, binary and image.

The `libsvm` format reads `label index:value ...` text files into a `label` double column and a
`features` vector column, as Spark's `libsvm` source does. Indices in the file start at 1 and must
increase. Writing needs exactly those two columns.

<!-- no-run: needs a LibSVM file -->
```python
df = spark.read.format("libsvm").option("numFeatures", 780).load("data.libsvm")
df.write.format("libsvm").save("out")
```

## Options

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `codec` | string | unset | — | Alias of `compression`. |
| `compression` | string | unset | — | Write codec: none, uncompressed, bzip2, deflate, gzip, lz4 or snappy. |
| `krishiv.io.text.compressionSuffixes` | `exact`, `anyCase`, `extended` | `extended` | `krishiv.io.text.compressionSuffixes` | The session's `krishiv.io.text.compressionSuffixes` (from its Spark profile): which file suffixes name a compression codec. |
| `numFeatures` | integer -2147483648 to 2147483647 | unset | — | Size of the feature vectors; computed from the data when not positive. |
| `vectorType` | string | unset | — | Vector layout of `features`: sparse (default) or dense. |

<!-- docs-io:options:end -->
