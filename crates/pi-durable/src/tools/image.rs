//! Port of packages/durable/src/tools/image.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `ByteSource` is an `async_trait` trait; its reads fail with an [`AbortReason`], what upstream's `read` throws.
//! - Image sizes are `u32`, the range the headers that declare them can hold.

use async_trait::async_trait;
use pi_js::AbortReason;

use crate::tools::image_processor::ImageSize;

const PNG_SIGNATURE: [u8; 8] = [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a];
/// Bytes every check except the APNG chunk walk needs: BMP reads up to offset 29.
const HEADER_BYTES: u64 = 32;
const BLOCK_BYTES: u64 = 64 * 1024;

/// Positional reads of a file of `size` bytes.
#[async_trait]
pub trait ByteSource: Send + Sync {
    fn size(&self) -> u64;
    async fn read(&self, offset: u64, length: u64) -> Result<Vec<u8>, AbortReason>;
}

/// `detect_supported_image_mime_type` of a whole file, reading only its header and, for PNG, the chunk headers up to
/// the first `acTL` or `IDAT`.
pub async fn detect_supported_image_mime_type_of(
    source: &dyn ByteSource,
) -> Result<Option<&'static str>, AbortReason> {
    let header = source.read(0, HEADER_BYTES).await?;
    if !starts_with(&header, &PNG_SIGNATURE) {
        return Ok(detect_supported_image_mime_type(&header));
    }
    Ok(if is_png(&header) && !is_animated_png_of(source).await? {
        Some("image/png")
    } else {
        None
    })
}

/// `is_animated_png` over a file read in blocks.
async fn is_animated_png_of(source: &dyn ByteSource) -> Result<bool, AbortReason> {
    let mut block: Vec<u8> = Vec::new();
    let mut block_start: u64 = 0;
    let mut offset = PNG_SIGNATURE.len() as u64;
    while offset + 8 <= source.size() {
        if offset < block_start || offset + 8 > block_start + block.len() as u64 {
            block_start = offset;
            block = source.read(offset, BLOCK_BYTES).await?;
        }
        let start = ((offset - block_start) as usize).min(block.len());
        let end = (start + 8).min(block.len());
        let chunk_header = &block[start..end];
        let chunk_length = read_uint32_be(chunk_header, 0);
        if starts_with_ascii(chunk_header, 4, "acTL") {
            return Ok(true);
        }
        if starts_with_ascii(chunk_header, 4, "IDAT") {
            return Ok(false);
        }
        let next_offset = offset + 8 + u64::from(chunk_length) + 4;
        if next_offset <= offset || next_offset > source.size() {
            return Ok(false);
        }
        offset = next_offset;
    }
    Ok(false)
}

pub fn detect_supported_image_mime_type(buffer: &[u8]) -> Option<&'static str> {
    if starts_with(buffer, &[0xff, 0xd8, 0xff]) {
        return if buffer.get(3) == Some(&0xf7) {
            None
        } else {
            Some("image/jpeg")
        };
    }
    if starts_with(buffer, &PNG_SIGNATURE) {
        return if is_png(buffer) && !is_animated_png(buffer) {
            Some("image/png")
        } else {
            None
        };
    }
    if starts_with_ascii(buffer, 0, "GIF87a") || starts_with_ascii(buffer, 0, "GIF89a") {
        return Some("image/gif");
    }
    if starts_with_ascii(buffer, 0, "RIFF") && starts_with_ascii(buffer, 8, "WEBP") {
        return Some("image/webp");
    }
    if starts_with_ascii(buffer, 0, "BM") && is_bmp(buffer) {
        return Some("image/bmp");
    }
    None
}

fn is_png(buffer: &[u8]) -> bool {
    buffer.len() >= 16
        && read_uint32_be(buffer, PNG_SIGNATURE.len()) == 13
        && starts_with_ascii(buffer, 12, "IHDR")
}

fn is_animated_png(buffer: &[u8]) -> bool {
    let mut offset = PNG_SIGNATURE.len();
    while offset + 8 <= buffer.len() {
        let chunk_length = read_uint32_be(buffer, offset) as usize;
        let chunk_type_offset = offset + 4;
        if starts_with_ascii(buffer, chunk_type_offset, "acTL") {
            return true;
        }
        if starts_with_ascii(buffer, chunk_type_offset, "IDAT") {
            return false;
        }
        let next_offset = offset + 8 + chunk_length + 4;
        if next_offset <= offset || next_offset > buffer.len() {
            return false;
        }
        offset = next_offset;
    }
    false
}

/// The width and height an image of `mime_type` declares in its header, without decoding it: PNG's IHDR, GIF's
/// screen, WebP's VP8, VP8L, or VP8X chunk, JPEG's first SOF segment. `None` when the header cannot be read.
pub fn image_dimensions(bytes: &[u8], mime_type: &str) -> Option<ImageSize> {
    match mime_type {
        "image/png" => (bytes.len() >= 24).then(|| ImageSize {
            width: read_uint32_be(bytes, 16),
            height: read_uint32_be(bytes, 20),
        }),
        "image/gif" => (bytes.len() >= 10).then(|| ImageSize {
            width: read_uint16_le(bytes, 6),
            height: read_uint16_le(bytes, 8),
        }),
        "image/webp" => {
            if bytes.len() < 30 {
                return None;
            }
            if starts_with_ascii(bytes, 12, "VP8 ") {
                return Some(ImageSize {
                    width: read_uint16_le(bytes, 26) & 0x3fff,
                    height: read_uint16_le(bytes, 28) & 0x3fff,
                });
            }
            if starts_with_ascii(bytes, 12, "VP8L") {
                let bits = read_uint32_le(bytes, 21);
                return Some(ImageSize {
                    width: (bits & 0x3fff) + 1,
                    height: ((bits >> 14) & 0x3fff) + 1,
                });
            }
            if starts_with_ascii(bytes, 12, "VP8X") {
                let uint24 = |offset: usize| {
                    read_uint16_le(bytes, offset) + (u32::from(byte(bytes, offset + 2)) << 16)
                };
                return Some(ImageSize {
                    width: uint24(24) + 1,
                    height: uint24(27) + 1,
                });
            }
            None
        }
        "image/jpeg" => {
            let mut offset = 2;
            while offset + 9 <= bytes.len() {
                if bytes[offset] != 0xff {
                    return None;
                }
                let marker = bytes[offset + 1];
                if marker == 0xff {
                    offset += 1;
                    continue;
                }
                // SOF0 to SOF15, except DHT (C4), JPG (C8), and DAC (CC), which share the range.
                if (0xc0..=0xcf).contains(&marker)
                    && marker != 0xc4
                    && marker != 0xc8
                    && marker != 0xcc
                {
                    return Some(ImageSize {
                        width: read_uint16_be(bytes, offset + 7),
                        height: read_uint16_be(bytes, offset + 5),
                    });
                }
                offset += 2 + read_uint16_be(bytes, offset + 2) as usize;
            }
            None
        }
        _ => None,
    }
}

fn is_bmp(buffer: &[u8]) -> bool {
    if buffer.len() < 26 {
        return false;
    }
    let declared_file_size = read_uint32_le(buffer, 2);
    let pixel_data_offset = u64::from(read_uint32_le(buffer, 10));
    let dib_header_size = read_uint32_le(buffer, 14);
    if declared_file_size != 0 && declared_file_size < 26 {
        return false;
    }
    if pixel_data_offset < 14 + u64::from(dib_header_size) {
        return false;
    }
    if declared_file_size != 0 && pixel_data_offset >= u64::from(declared_file_size) {
        return false;
    }

    let (color_planes, bits_per_pixel) = if dib_header_size == 12 {
        (read_uint16_le(buffer, 22), read_uint16_le(buffer, 24))
    } else if (40..=124).contains(&dib_header_size) {
        if buffer.len() < 30 {
            return false;
        }
        (read_uint16_le(buffer, 26), read_uint16_le(buffer, 28))
    } else {
        return false;
    };
    color_planes == 1 && [1, 4, 8, 16, 24, 32].contains(&bits_per_pixel)
}

/// `buffer[offset] ?? 0`.
fn byte(buffer: &[u8], offset: usize) -> u8 {
    buffer.get(offset).copied().unwrap_or(0)
}

fn read_uint16_le(buffer: &[u8], offset: usize) -> u32 {
    u32::from(byte(buffer, offset)) + (u32::from(byte(buffer, offset + 1)) << 8)
}

fn read_uint16_be(buffer: &[u8], offset: usize) -> u32 {
    (u32::from(byte(buffer, offset)) << 8) + u32::from(byte(buffer, offset + 1))
}

fn read_uint32_be(buffer: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes([
        byte(buffer, offset),
        byte(buffer, offset + 1),
        byte(buffer, offset + 2),
        byte(buffer, offset + 3),
    ])
}

fn read_uint32_le(buffer: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes([
        byte(buffer, offset),
        byte(buffer, offset + 1),
        byte(buffer, offset + 2),
        byte(buffer, offset + 3),
    ])
}

fn starts_with(buffer: &[u8], bytes: &[u8]) -> bool {
    buffer.starts_with(bytes)
}

fn starts_with_ascii(buffer: &[u8], offset: usize, text: &str) -> bool {
    buffer
        .get(offset..offset + text.len())
        .is_some_and(|slice| slice == text.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_formats_and_reads_dimensions() {
        assert_eq!(
            detect_supported_image_mime_type(b"GIF89a"),
            Some("image/gif")
        );
        assert_eq!(
            detect_supported_image_mime_type(&[0xff, 0xd8, 0xff, 0xf7]),
            None
        );
        assert_eq!(
            detect_supported_image_mime_type(&[0xff, 0xd8, 0xff]),
            Some("image/jpeg")
        );
        let gif = b"GIF89a\x10\x00\x20\x00";
        assert_eq!(
            image_dimensions(gif, "image/gif"),
            Some(ImageSize {
                width: 16,
                height: 32
            })
        );
        assert_eq!(image_dimensions(b"GIF", "image/gif"), None);
    }
}
