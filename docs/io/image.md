---
description: "Read PNG, JPEG, GIF and BMP files as rows of decoded pixels."
---

# Images

**Source (read): yes. Sink (write): no.** Batch only. Every wheel, binary and image.

`image` gives one row per file with a struct column `image` (`origin`, `height`, `width`, `nChannels`, `mode`, `data`), as Spark's image data source does: 8-bit samples in BGR or BGRA order, OpenCV `mode` codes. PNG, JPEG, GIF and BMP are decoded; WebP is not, as in Spark. A file that does not decode, or is larger than the decoder's limits (64 Mi pixels, 512 MiB for the decoder's own buffer), is a row with `-1` sizes and empty `data`. Before a file is decoded the scan reserves 12 bytes per pixel on the query's memory pool, on top of the file itself, and keeps it until the row is consumed; when the pool cannot give it, the query fails with the memory error (`UNABLE_TO_ACQUIRE_MEMORY`), the row is never made invalid by it.

```python
images = spark.read.format("image").option("dropInvalid", "true").load("photos/")
images.select("image.origin", "image.width", "image.height").show()
```

## Known differences

- Progressive and CMYK JPEG files are not golden-checked against Spark (the goldens hold baseline gray and RGB JPEG only). Pixel values for them may differ from Spark's, which decodes through the JDK's ImageIO. A file the decoder rejects is an invalid row, as above.

## Options

Every option is read from `spark.read.option(key, value)`, matched without regard to case. An unknown option is accepted with a warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `dropInvalid` | boolean | `false` | — | Leave out the files that do not decode as an image. Without it they are rows with -1 sizes and empty data. |

<!-- docs-io:options:end -->
