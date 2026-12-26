---
description: "Read PNG, JPEG, GIF and BMP files as rows of decoded pixels."
---

# Images

**Source (read): yes. Sink (write): no.** Batch only. Every wheel, binary and image.

`image` gives one row per file with a struct column `image` (`origin`, `height`, `width`, `nChannels`, `mode`, `data`), as Spark's image data source does: 8-bit samples in BGR or BGRA order, OpenCV `mode` codes. PNG, JPEG, GIF, BMP, TIFF and WBMP are decoded; WebP is not, as in Spark (the JDK's ImageIO has no WebP reader). A file that does not decode, or is larger than the decoder's limits (`krishiv.io.image.maxPixels`, default 64 Mi pixels; 512 MiB for the decoder's own buffers, of which a TIFF holds two), is a row with `-1` sizes and empty `data`. Before a file is decoded the scan reserves what the decoder will hold on the query's memory pool, on top of the file itself (the decoder's own buffer for the image, which a TIFF holds twice, plus the 8-bit output of 1, 3 or 4 bytes a pixel, plus, for a JPEG, the decoder's copy of the file and, when it buffers them (progressive or non-interleaved), its coefficient planes: from about 6 bytes a pixel for an 8-bit image to 36 for a float RGBA TIFF), and keeps it until the row is consumed; when the pool cannot give it, the query fails with the memory error (`UNABLE_TO_ACQUIRE_MEMORY`), the row is never made invalid by it. Every scan stream of a directory holds its file's bytes and one such reservation until the row is consumed, and the streams open at one time add up. A stream that does not fit waits for another to release. It gives its file back meanwhile and reads it again, so such a file is fetched twice and counted twice in the scan's bytes. It waits while another stream is still decoding (5 minutes at most), and at most 5 seconds once every other one is waiting for its row to be consumed; then the query fails with the memory error: a limit that holds one image's decode can still be too small for a folder read by several streams. The same 5 seconds bound a consumer that takes long over one batch while another stream waits. The reservation covers the scan: an operator that carries the `image` column further, such as a join, can hold much more than the limit, so select the fields you need first. Without `dropInvalid`, a query that reads no image column (`SELECT count(*)`) opens no file and reserves nothing; with `dropInvalid=true` every file is decoded to find the invalid ones; one that reads only `image.origin` still reads the whole `image` column, as the planner prunes columns, not struct fields.

Run from a checkout of the repository, this reads the screenshots in `docs/assets/`; give your own folder instead.

```python
images = spark.read.format("image").option("dropInvalid", "true").load("docs/assets/")
images.select("image.origin", "image.width", "image.height").show()
```

## Known differences

- Spark has no pixel limit: an image over `krishiv.io.image.maxPixels` is a valid row there and an invalid row here.
- TIFF and WBMP are golden-checked only for an uncompressed 8-bit RGB and gray TIFF and for type 0 WBMP files. Other TIFF layouts and compressions go through the `image` crate and may differ from the JDK's reader; a TIFF the crate rejects is an invalid row.
- Progressive and CMYK JPEG files are not golden-checked against Spark (the goldens hold baseline gray and RGB JPEG only). Pixel values for them may differ from Spark's, which decodes through the JDK's ImageIO. A file the decoder rejects is an invalid row, as above.

## Options

Every option is read from `spark.read.option(key, value)`, matched without regard to case. An unknown option is accepted with a warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `dropInvalid` | boolean | `false` | — | Leave out the files that do not decode as an image. Without it they are rows with -1 sizes and empty data. |
| `krishiv.io.image.maxPixels` | integer ≥ 1 | `67108864` | `krishiv.io.image.maxPixels` | The session's `krishiv.io.image.maxPixels`: an image of more pixels is a row with -1 sizes and empty data (Spark decodes it). Decoding reserves what the decoder reports for the image (a TIFF twice), plus the 8-bit output. |

<!-- docs-io:options:end -->
