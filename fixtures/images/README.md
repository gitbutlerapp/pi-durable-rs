# Image fixtures

The inputs of the removed differential test `crates/pi-durable/tests/diff/pi_images.rs`, which prepared each with
Node's `createNodePiImages()` at the pin and with the port's `create_node_pi_images` and compared the results byte for
byte. No test reads them now.

`generate.py` wrote every file here: `python3 fixtures/images/generate.py` writes them again, the same bytes with the
same tool versions. All pixels are synthetic (gradients, a dark block, a diagonal line, and for the photo Gaussian
noise), nothing comes from a camera or a person. The script writes PNG, BMP and the EXIF segments itself with
Python's standard library and uses these tools for the rest; the checked-in files were made with ImageMagick 7.1.2-36,
libjpeg-turbo 3.2.1 (`cjpeg`) and libwebp 1.6.0 (`cwebp`, `webpmux`), the versions `flake.nix` puts in the dev shell:
run the script after `. scripts/dev-env.sh`.

Sizes are 96x64 unless the name says otherwise.

| File | What it is | Made by |
| --- | --- | --- |
| `png-rgb.png` | 8-bit RGB | Python |
| `png-rgba.png` | 8-bit RGBA, the right half see-through by degrees | Python |
| `png-palette.png` | 4-bit palette of 16 colors with a `tRNS` chunk | Python |
| `png-rgb16.png` | 16-bit RGB | Python |
| `png-gray.png` | 8-bit grayscale | Python |
| `png-interlaced.png` | Adam7 interlaced | `magick -interlace PNG` |
| `png-1x1.png` | 1x1 RGBA | Python |
| `png-2000x2000.png` | exactly the default 2000x2000 limit, a plain gradient | Python |
| `png-2001x1000.png` | one pixel wider than the limit | Python |
| `png-truncated.png` | the first half of `png-rgb.png` | Python |
| `png-signature-only.png` | the PNG signature and 32 zero bytes | Python |
| `png-past-the-memory-ceiling.png` | a 16000x16000 interlaced RGBA header with 64 bytes of data; decoding it needs 1 GB, past pi-images' 512 MiB, so the library traps | Python |
| `jpeg-baseline.jpg` | baseline JPEG, quality 90, no EXIF | `cjpeg -quality 90` |
| `jpeg-progressive.jpg` | progressive JPEG | `cjpeg -progressive` |
| `jpeg-gray.jpg` | grayscale JPEG | `cjpeg -grayscale` |
| `jpeg-1x1.jpg` | 1x1 JPEG | `cjpeg` |
| `jpeg-exif-1.jpg` to `jpeg-exif-8.jpg` | `jpeg-baseline.jpg` with a big-endian EXIF APP1 before the JFIF APP0, orientation 1 to 8 | Python |
| `jpeg-exif-ii-6.jpg` | the same with a little-endian EXIF, orientation 6 | Python |
| `jpeg-truncated.jpg` | the first half of `jpeg-baseline.jpg` | Python |
| `photo-6000x4000.jpg` | 6000x4000, 3.8 MB: past the default width, height and byte limits (its base64 is 5.0 MB) | `magick gradient: +noise Gaussian -quality 85`, seed 42 |
| `bmp-rgb.bmp` | bottom-up 24-bit BMP | Python |
| `gif.gif` | GIF | `magick` |
| `gif-animated.gif` | two-frame animated GIF, the second frame negated | `magick` |
| `webp-lossy.webp` | lossy WebP, quality 80 | `cwebp -q 80` |
| `webp-lossless.webp` | lossless WebP with alpha | `cwebp -lossless` |
| `webp-exif-6.webp` | `webp-lossy.webp` in the extended format with an EXIF chunk, orientation 6 | `webpmux -set exif` |
| `text.txt` | a line of text, not an image | Python |
